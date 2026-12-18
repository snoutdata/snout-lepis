-- Reads the database's owner asks the router for, from inside the home node (reads.rs).
-- Applied by the router itself when it starts, not part of catalog.sql: the router that can answer
-- is the one that says so. Idempotent.
--
-- The requests are in `lepis`, where a customer's roles hold nothing (the Cloud's host takes away whatever
-- they are granted there). The four functions the database's owner may call are in `lepis_read`.

create schema if not exists lepis_read;

create table if not exists lepis.read_request (
	id bigint generated always as identity primary key,
	asked_at timestamptz not null default now(),
	sql text not null,
	seconds int not null check (seconds between 1 and 3600),
	max_rows int not null check (max_rows between 1 and 1000000),
	max_bytes int not null check (max_bytes > 0),
	search_path text not null,
	time_zone text not null,
	state text not null default 'queued' check (state in ('queued', 'running', 'done', 'failed')),
	-- The answer: the columns' names, and each row as an array of its values as text.
	columns jsonb,
	rows jsonb,
	error text
);
create index if not exists read_request_queued on lepis.read_request (id) where state = 'queued';

-- Whether the database's rows are on more than one node, so a query run on the home alone may miss some.
create or replace function lepis_read.is_spread() returns boolean
	language sql stable security definer set search_path = pg_catalog, pg_temp as $$
	select count(*) > 1 from lepis.node where state <> 'removed';
$$;

-- Asks for one read. COMMIT after it: the router sees the request then, and not before.
create or replace function lepis_read.ask(sql text, seconds int, max_rows int, max_bytes int,
	search_path text, time_zone text) returns bigint
	language plpgsql security definer set search_path = pg_catalog, pg_temp as $$
declare
	v_id bigint;
begin
	-- What nobody came back for.
	delete from lepis.read_request where asked_at < now() - interval '2 hours';
	insert into lepis.read_request (sql, seconds, max_rows, max_bytes, search_path, time_zone)
		values ($1, $2, $3, $4, $5, $6) returning id into v_id;
	perform pg_notify('lepis_read', v_id::text);
	return v_id;
end $$;

-- What a read came to, once: an answer that is given is forgotten. No row while it is not ready.
create or replace function lepis_read.take(id bigint)
	returns table (columns jsonb, rows jsonb, error text)
	language sql security definer set search_path = pg_catalog, pg_temp as $$
	delete from lepis.read_request r where r.id = $1 and r.state in ('done', 'failed')
		returning r.columns, r.rows, r.error;
$$;

-- For a caller that stops waiting: a request not started is never run, and no answer is kept.
create or replace function lepis_read.forget(id bigint) returns void
	language sql security definer set search_path = pg_catalog, pg_temp as $$
	delete from lepis.read_request r where r.id = $1;
$$;

-- The database's owner may ask, and whoever holds the owner's rights; nobody else.
do $$
declare
	owner_name text := (select pg_get_userbyid(datdba) from pg_database where datname = current_database());
	f text;
begin
	execute format('grant usage on schema lepis_read to %I', owner_name);
	foreach f in array array['lepis_read.is_spread()', 'lepis_read.ask(text, int, int, int, text, text)',
		'lepis_read.take(bigint)', 'lepis_read.forget(bigint)'] loop
		execute format('revoke all on function %s from public', f);
		execute format('grant execute on function %s to %I', f, owner_name);
	end loop;
end $$;
