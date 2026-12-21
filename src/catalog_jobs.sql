-- Phase 4: the operations engine's durable jobs and the routers' heartbeat.
-- Appended to catalog.sql; idempotent like it.

-- The choices L10 leaves to the user, read by every job unless the job's own arguments say
-- otherwise: max_write_pause_ms (2000), drain_timeout_ms (5000), ack_timeout_ms (2000),
-- copy_mb_per_s (50, the rate a plan estimates copy time with; chosen, not measured).
-- Altered only where the column is missing, here and below: `add column if not exists` takes the
-- table's heaviest lock even when there is nothing to add, and these tables are in use by every
-- router's heartbeat, which locks them in the other order (a deadlock at an upgrade, 2026-12-16).
do $$ begin
	if not exists (select 1 from pg_attribute where attrelid = 'lepis.cluster'::regclass and attname = 'settings' and not attisdropped) then
		alter table lepis.cluster add column settings jsonb not null default '{}';
	end if;
end $$;

-- One management operation (L13). Its steps are written when it is created, so a job is the
-- same plan whichever router runs it and however often it is resumed.
create table if not exists lepis.job (
	id bigint generated always as identity primary key,
	op text not null,
	args jsonb not null,
	plan jsonb not null default '{}',
	state text not null default 'pending'
		check (state in ('pending', 'running', 'done', 'failed', 'cancelling', 'cancelled')),
	error text,
	runner text,
	created_at timestamptz not null default now(),
	updated_at timestamptz not null default now(),
	finished_at timestamptz
);

-- A step is idempotent: running it again after a crash finds what the first run left and
-- carries on. `detail` is its durable progress (the phase a move reached, the exact names of the
-- slots and publications it made, what it measured).
create table if not exists lepis.job_step (
	job_id bigint not null references lepis.job (id) on delete cascade,
	n int not null,
	kind text not null,
	args jsonb not null,
	state text not null default 'pending'
		check (state in ('pending', 'running', 'done', 'failed', 'skipped')),
	detail jsonb not null default '{}',
	started_at timestamptz,
	finished_at timestamptz,
	primary key (job_id, n)
);

-- lepis.router (catalog.sql) is each router's heartbeat and the epoch it has loaded, which is
-- its ack of a cutover. A router that did not ack in time is named here; the fences keep it from
-- writing where it should not (L7) until it catches up.
do $$ begin
	if not exists (select 1 from pg_attribute where attrelid = 'lepis.router'::regclass and attname = 'started_at' and not attisdropped) then
		alter table lepis.router add column started_at timestamptz not null default now();
	end if;
	if not exists (select 1 from pg_attribute where attrelid = 'lepis.router'::regclass and attname = 'fenced_epoch' and not attisdropped) then
		alter table lepis.router add column fenced_epoch bigint;
	end if;
end $$;

-- Every operation Lepis refused, as a plan or a job, and why: a node the others have no room for
-- is not drained, it stays, and this says so. The same refusal as the latest moves that row's
-- last_at and times instead of adding one; rows are kept 30 days.
create table if not exists lepis.refusal (
	id bigint generated always as identity primary key,
	op text not null,
	args jsonb not null,
	kind text not null,
	reason text not null,
	first_at timestamptz not null default now(),
	last_at timestamptz not null default now(),
	times int not null default 1
);

create or replace function lepis.notify_job() returns trigger language plpgsql as $$
begin
	perform pg_notify('lepis_job', new.id::text);
	return null;
end $$;
drop trigger if exists job_created on lepis.job;
create trigger job_created after insert on lepis.job
	for each row execute function lepis.notify_job();

-- Every id and name a node of this cluster has had (`plan::new_node`): a new node's id is above the
-- highest here, never the highest of the nodes left, and a name a node had while active (or
-- draining) is never given to another, since a change stream keys a node's stored log and records
-- by its name. A node that never got that far (an add that failed, run again) keeps its name. Kept
-- by a trigger on lepis.node; a catalog from before is seeded from the nodes it still has, so a name
-- removed before then cannot be known (a removed node there counts as once active).
create table if not exists lepis.node_history (
	id int not null,
	name text not null,
	active_at timestamptz,
	primary key (id, name)
);
create index if not exists node_history_name on lepis.node_history (name);
create or replace function lepis.node_remember() returns trigger
	language plpgsql set search_path = pg_catalog, pg_temp as $$
begin
	insert into lepis.node_history as h (id, name, active_at)
	values (new.id, new.name, case when new.state in ('active', 'draining') then now() end)
	on conflict (id, name) do update set active_at = coalesce(h.active_at, excluded.active_at);
	return null;
end $$;
drop trigger if exists node_remember on lepis.node;
create trigger node_remember after insert or update of name, state on lepis.node
	for each row execute function lepis.node_remember();
insert into lepis.node_history (id, name, active_at)
	select id, name, case when state <> 'joining' then now() end from lepis.node
	on conflict (id, name) do nothing;

-- Holds on moves (a change stream's reader asks a move to wait): while any row here has not
-- expired, no transfer starts (a chunk move, split, rechunk, distribute or range move); its step
-- waits, its detail saying who holds it and why. One already started finishes. A change stream's
-- first copy holds moves this way: it upserts `pheme:<pipeline>:<connector>` with expires_at a
-- few minutes ahead while it copies, and deletes the row after.
create table if not exists lepis.hold (
	holder text primary key,
	reason text not null,
	since timestamptz not null default now(),
	expires_at timestamptz not null
);

-- A hold lasts at most an hour from its last write: a holder renews it while it needs it, and one
-- that stopped (or wrote a time far ahead) holds nothing for longer.
create or replace function lepis.hold_cap() returns trigger
	language plpgsql set search_path = pg_catalog, pg_temp as $$
begin
	new.expires_at := least(new.expires_at, now() + interval '1 hour');
	return new;
end $$;
drop trigger if exists hold_cap on lepis.hold;
create trigger hold_cap before insert or update on lepis.hold
	for each row execute function lepis.hold_cap();

-- Whether a job that moves rows between nodes or drops chunks (its steps of kind transfer,
-- dechunk, dissolve or cleanup) is under way: running or cancelling, with one such step started
-- and one not finished, and none of its steps waiting on a hold (`held`). True from a transfer's
-- start through its job's last such step, a dechunk included, unless the job waits on a hold,
-- which a holder waiting for false must not wait on. A failed job moves nothing until it is
-- resumed, and a resumed step is admitted again under the hold. A holder waits for false after
-- writing its row: a job that started before the row was written still finishes.
create or replace function lepis.moving() returns boolean
	language sql stable security definer set search_path = pg_catalog, pg_temp as $$
	select exists (
		select from lepis.job j
		where j.state in ('running', 'cancelling')
			and exists (
				select from lepis.job_step s where s.job_id = j.id and s.started_at is not null
					and s.kind in ('transfer', 'dechunk', 'dissolve', 'cleanup'))
			and exists (
				select from lepis.job_step s where s.job_id = j.id
					and s.kind in ('transfer', 'dechunk', 'dissolve', 'cleanup')
					and s.state not in ('done', 'skipped'))
			and not exists (
				select from lepis.job_step s where s.job_id = j.id and s.state not in ('done', 'skipped')
					and s.detail ? 'held'))
$$;
revoke all on function lepis.moving() from public;

-- The home's change stream tables (`ops/stream.rs` `node_tables_sql`, which every node gets at
-- node.add and from the leader's reconcile): what Lepis wrote, readable by Pheme alone.
create table if not exists lepis.marker (prefix text not null, chunk text not null, epoch bigint not null, from_node text not null, to_node text not null, at timestamptz not null default now(), xid xid8 not null default pg_current_xact_id(), primary key (prefix, chunk, epoch, to_node, from_node));
create table if not exists lepis.origin (name text primary key, job bigint not null, at timestamptz not null default now());
revoke all on lepis.marker, lepis.origin from public;

-- Pheme's login writes holds and reads lepis.moving(). The host agent grants the same when it
-- makes the login after this ran.
do $$ begin
	if exists (select from pg_roles where rolname = 'snout_pheme') then
		grant usage on schema lepis to snout_pheme;
		grant select, insert, update, delete on lepis.hold to snout_pheme;
		grant execute on function lepis.moving() to snout_pheme;
		grant select on lepis.marker, lepis.origin to snout_pheme;
	end if;
end $$;
