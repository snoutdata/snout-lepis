-- The data API's reload, on a cluster of several nodes (notices.rs). Applied by the home's router while
-- the cluster has more than one node. Idempotent.
--
-- PostgREST reloads its schema on `notify pgrst`, which an event trigger sends at every schema change. A
-- change on several nodes commits in two phases, and PREPARE refuses a transaction that notified. So on a
-- cluster those triggers are off, the change is written down here in its own transaction, and the router
-- notifies once it has committed.

create table if not exists lepis.schema_change (
	id bigint generated always as identity primary key,
	at timestamptz not null default now()
);

create or replace function lepis.note_schema_change() returns event_trigger
	language plpgsql security definer set search_path = pg_catalog, pg_temp as $$
begin
	-- A node without the catalog: a physical copy settling into a node (`settle_schema_sql` renames the home's
	-- `lepis` it came with, which fires this trigger, and makes a new one without `lepis.node`), whose own
	-- schema changes the data API's triggers on it say.
	if to_regclass('lepis.node') is null then
		return;
	end if;
	-- One node: the triggers are on and have said it already.
	if (select count(*) from lepis.node where state in ('active', 'draining')) < 2 then
		return;
	end if;
	if tg_event = 'sql_drop' then
		if not exists (select from pg_event_trigger_dropped_objects() where not is_temporary) then
			return;
		end if;
	elsif not exists (select from pg_event_trigger_ddl_commands() where schema_name is distinct from 'pg_temp') then
		return;
	end if;
	insert into lepis.schema_change default values;
end $$;
do $$
begin
	if not (select rolsuper from pg_roles where rolname = current_user) then
		return;
	end if;
	if not exists (select from pg_event_trigger where evtname = 'lepis_note_change') then
		create event trigger lepis_note_change on ddl_command_end
			when tag in ('CREATE SCHEMA', 'ALTER SCHEMA', 'CREATE TABLE', 'CREATE TABLE AS', 'SELECT INTO',
				'ALTER TABLE', 'CREATE FOREIGN TABLE', 'ALTER FOREIGN TABLE', 'CREATE VIEW', 'ALTER VIEW',
				'CREATE MATERIALIZED VIEW', 'ALTER MATERIALIZED VIEW', 'CREATE FUNCTION', 'ALTER FUNCTION',
				'CREATE PROCEDURE', 'ALTER PROCEDURE', 'CREATE TRIGGER', 'CREATE TYPE', 'ALTER TYPE',
				'CREATE EXTENSION', 'CREATE RULE', 'COMMENT')
			execute function lepis.note_schema_change();
	end if;
	if not exists (select from pg_event_trigger where evtname = 'lepis_note_drop') then
		create event trigger lepis_note_drop on sql_drop execute function lepis.note_schema_change();
	end if;
end $$;
