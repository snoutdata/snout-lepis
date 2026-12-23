//! A physical split (L8) onto a node made as a standby of the home, into a cluster that already has
//! two nodes. With two nodes the home has the data API's notice triggers (`catalog_notices.sql`,
//! `notices.rs`), and a standby of the home carries them and their function. The settle renames the
//! copied `lepis` schema, which fired them, and the function read `lepis.node`, gone by then: the
//! split failed with 42P01 (the shard stream drill, 2026-12-23). Now the settle drops them first.
//!
//! Then the stuck state that failure left: a node promoted, still with the old function (no
//! guard) and its triggers, its settle run again. And after each split, a schema change through the
//! cluster still reaches the data API (`notify pgrst` on the home).
//!
//! Needs `LEPIS_PN_HOME`, `LEPIS_PN_DATA`, `LEPIS_PN_STANDBY` and `LEPIS_PN_STANDBY2`
//! (`scripts/it-physical-notices.sh`), and skips without them.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::{PGRST_TRIGGERS, listen, pgrst_states};
use lepis::config::Config;
use lepis::server::{self, App};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

const TOKEN: &str = "a-physical-notices-admin-token";
const SEED: u64 = 4242;
const SEED_ROWS: i64 = 5_000;

/// `lepis.note_schema_change()` as the home had it before the guard: what a node copied from it
/// then still carries.
const OLD_NOTE_FUNCTION: &str = "
create or replace function lepis.note_schema_change() returns event_trigger
	language plpgsql security definer set search_path = pg_catalog, pg_temp as $$
begin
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
end $$;";

/// Fails a settle once: the drop of `lepis_settling` it ends with, on a node copied from the home.
const BLOCKER: &str = "
create or replace function public.pn_block_settle() returns event_trigger language plpgsql as $$
begin
	if exists (select from pg_event_trigger_dropped_objects() where object_type = 'schema'
		and object_identity = 'lepis_settling') then
		raise exception 'pn: the settle is held by the test';
	end if;
end $$;
create event trigger pn_block_settle on sql_drop execute function public.pn_block_settle();";

fn env(k: &str) -> Option<String> {
	std::env::var(k).ok().filter(|v| !v.is_empty())
}

async fn connect(address: &str, user: &str, password: &str) -> Option<Client> {
	let (host, port) = address.rsplit_once(':')?;
	let (client, conn) = tokio_postgres::Config::new()
		.host(host)
		.port(port.parse().ok()?)
		.user(user)
		.password(password)
		.dbname("postgres")
		.connect_timeout(Duration::from_secs(5))
		.connect(NoTls)
		.await
		.ok()?;
	tokio::spawn(conn);
	Some(client)
}

async fn admin_of(address: &str) -> Client {
	connect(address, "postgres", "x")
		.await
		.unwrap_or_else(|| panic!("postgres@{address}"))
}

async fn one(c: &Client, sql: &str) -> String {
	c.simple_query(sql)
		.await
		.unwrap_or_else(|e| panic!("{sql}: {e}"))
		.into_iter()
		.find_map(|m| match m {
			SimpleQueryMessage::Row(r) => Some(r.get(0).unwrap_or_default().to_string()),
			_ => None,
		})
		.unwrap_or_default()
}

/// Waits until `sql` answers `want` on `c`.
async fn until(c: &Client, sql: &str, want: &str, what: &str) {
	let deadline = Instant::now() + Duration::from_secs(60);
	loop {
		let got = one(c, sql).await;
		if got == want {
			return;
		}
		assert!(Instant::now() < deadline, "{what}: {sql} gave {got:?}");
		tokio::time::sleep(Duration::from_millis(200)).await;
	}
}

struct Admin {
	addr: String,
}

impl Admin {
	async fn call(&self, method: &str, path: &str, body: Option<&Value>) -> (u16, Value) {
		let mut s = tokio::net::TcpStream::connect(&self.addr).await.unwrap();
		let body = body.map(|b| b.to_string()).unwrap_or_default();
		let req = format!(
			"{method} {path} HTTP/1.1\r\nhost: lepis\r\nauthorization: Bearer {TOKEN}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
			body.len()
		);
		s.write_all(req.as_bytes()).await.unwrap();
		let mut out = Vec::new();
		s.read_to_end(&mut out).await.unwrap();
		let text = String::from_utf8_lossy(&out);
		let status: u16 = text[9..12].parse().unwrap();
		let json = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
		(status, serde_json::from_str(json).unwrap_or(Value::Null))
	}

	async fn start(&self, op: &Value) -> i64 {
		let (status, plan) = self.call("POST", "/v1/plan", Some(op)).await;
		assert_eq!(status, 200, "plan {op}: {plan}");
		let (status, v) = self.call("POST", "/v1/jobs", Some(op)).await;
		assert_eq!(status, 201, "run {op}: {v}");
		v["job"].as_i64().unwrap()
	}

	/// The job once it has finished, failed or been cancelled.
	async fn wait(&self, id: i64) -> Value {
		let deadline = Instant::now() + Duration::from_secs(300);
		loop {
			let (_, j) = self.call("GET", &format!("/v1/jobs/{id}"), None).await;
			match j["state"].as_str() {
				Some("done" | "failed" | "cancelled") => return j,
				_ if Instant::now() > deadline => panic!("job {id} did not finish: {j}"),
				_ => tokio::time::sleep(Duration::from_millis(200)).await,
			}
		}
	}

	async fn op(&self, op: Value) -> Value {
		let j = self.wait(self.start(&op).await).await;
		assert_eq!(j["state"], "done", "{op} did not finish: {j:#}");
		j
	}

	async fn status(&self) -> Value {
		let (s, v) = self.call("GET", "/v1/status", None).await;
		assert_eq!(s, 200, "{v}");
		v
	}
}

/// (lo, hi, node) of the keyspace's ranges, lowest first.
fn ranges(status: &Value, keyspace: &str) -> Vec<(i64, i64, i64)> {
	let ks = status["keyspaces"]
		.as_array()
		.unwrap()
		.iter()
		.find(|k| k["name"] == keyspace)
		.unwrap_or_else(|| panic!("no keyspace {keyspace} in {status}"));
	let mut out: Vec<(i64, i64, i64)> = ks["ranges"]
		.as_array()
		.unwrap()
		.iter()
		.map(|r| {
			let n = |v: &Value| {
				v.as_i64()
					.or_else(|| v.as_str().and_then(|s| s.parse().ok()))
					.unwrap()
			};
			(n(&r["lo"]), n(&r["hi"]), n(&r["node"]))
		})
		.collect();
	out.sort();
	out
}

fn transfer(j: &Value) -> &Value {
	&j["steps"]
		.as_array()
		.unwrap()
		.iter()
		.find(|s| s["kind"] == "transfer")
		.unwrap_or_else(|| panic!("no transfer step: {j:#}"))["detail"]
}

/// What a `listen pgrst` on the home has heard since the last call, waiting for `within` at most.
async fn heard(rx: &mut tokio::sync::mpsc::UnboundedReceiver<String>, within: Duration) -> usize {
	let Ok(Some(first)) = tokio::time::timeout(within, rx.recv()).await else {
		return 0;
	};
	assert_eq!(first, "reload schema");
	let mut n = 1;
	tokio::time::sleep(Duration::from_millis(300)).await;
	while rx.try_recv().is_ok() {
		n += 1;
	}
	n
}

const NOTE_TRIGGERS: &str = "select count(*) from pg_event_trigger where evtname in ('lepis_note_change', 'lepis_note_drop')";
const GUARDED: &str = "select coalesce((select position('to_regclass' in prosrc) > 0 from pg_proc \
	where oid = to_regprocedure('lepis.note_schema_change()')), false)";

/// A schema change through the cluster (a schema and a function in it, made on every node): the
/// data API hears of each once, and every node has the function.
async fn reaches_the_data_api(lepis: &str, home: &str, nodes: &[&str], schema: &str) {
	let (listener, mut rx) = listen(home, "pgrst").await;
	tokio::time::sleep(Duration::from_secs(3)).await;
	while rx.try_recv().is_ok() {}
	let c = connect(lepis, "phys_app", "app-pw")
		.await
		.expect("phys_app through lepis");
	for sql in [
		format!("create schema {schema}"),
		format!("create function {schema}.f() returns int language sql as 'select 1'"),
	] {
		c.batch_execute(&sql)
			.await
			.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
		assert_eq!(
			heard(&mut rx, Duration::from_secs(5)).await,
			1,
			"{sql}: the data API was not told once"
		);
	}
	for a in nodes {
		assert_eq!(
			one(
				&admin_of(a).await,
				&format!(
					"select count(*) from pg_proc where oid = to_regprocedure('{schema}.f()')"
				)
			)
			.await,
			"1",
			"{a} has no {schema}.f()"
		);
	}
	drop(listener);
}

/// After a settle: the node is promoted, has none of the home's notice triggers, and of schema lepis
/// only lepis.marker and lepis.origin.
async fn settled(c: &Client, who: &str) {
	assert_eq!(
		one(c, "select pg_is_in_recovery()").await,
		"f",
		"{who} was not promoted"
	);
	assert_eq!(
		one(c, NOTE_TRIGGERS).await,
		"0",
		"{who} kept the home's notice triggers"
	);
	assert_eq!(
		one(
			c,
			"select coalesce(string_agg(c.relname, ',' order by c.relname), '') from pg_class c \
			join pg_namespace n on n.oid = c.relnamespace where n.nspname in ('lepis', 'lepis_settling') \
			and c.relkind in ('r', 'v', 'S')"
		)
		.await,
		"marker,origin",
		"{who}'s schema lepis"
	);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_standby_of_a_clusters_home_takes_a_range_by_promotion() {
	let (Some(primary), Some(data), Some(standby), Some(standby2)) = (
		env("LEPIS_PN_HOME"),
		env("LEPIS_PN_DATA"),
		env("LEPIS_PN_STANDBY"),
		env("LEPIS_PN_STANDBY2"),
	) else {
		eprintln!("LEPIS_PN_HOME / _DATA / _STANDBY / _STANDBY2 not set; skipped");
		return;
	};
	let home = admin_of(&primary).await;
	let d = admin_of(&data).await;
	let (phost, pport) = primary.rsplit_once(':').unwrap();
	// The data API's triggers, as every SnoutData project has them, on the home (and so on its
	// copies) and on the data node; the app may make schemas.
	home.batch_execute(&format!(
		"drop schema if exists physx cascade; drop schema if exists lepis cascade; drop schema if exists lepis_move cascade;
		do $$ begin
			if not exists (select from pg_roles where rolname = 'phys_app') then
				create role phys_app login password 'app-pw';
			end if;
		end $$;
		grant create on database postgres to phys_app;
		create schema physx;
		create table physx.ledger (acct bigint not null, id bigint not null, note text, primary key (acct, id));
		grant usage on schema physx to phys_app;
		grant select, insert, update, delete on all tables in schema physx to phys_app;
		insert into physx.ledger select (g % 500) + 1, g, 'seed' from generate_series(1, {SEED_ROWS}) g;
		{PGRST_TRIGGERS}
		{catalog}
		insert into lepis.node (id, name, host, port, dbname, sslmode, kind, state)
			values (1, 'n1', '{phost}', {pport}, 'postgres', 'disable', 'home', 'active');
		select lepis.bump();",
		catalog = lepis::catalog::CATALOG_SQL,
	))
	.await
	.expect("setup");
	d.batch_execute(PGRST_TRIGGERS)
		.await
		.expect("the data node's data API triggers");
	let (sb, sb2) = (admin_of(&standby).await, admin_of(&standby2).await);
	for (c, a) in [(&sb, &standby), (&sb2, &standby2)] {
		assert_eq!(
			one(c, "select pg_is_in_recovery()").await,
			"t",
			"{a} is not a standby"
		);
		until(
			c,
			"select coalesce((select count(*) from physx.ledger), 0)",
			&SEED_ROWS.to_string(),
			"the standby replays the setup",
		)
		.await;
	}

	let config: std::collections::HashMap<String, String> = [
		("LEPIS_HOME", primary.clone()),
		("LEPIS_HOME_SSLMODE", "disable".into()),
		("LEPIS_SERVICE_USER", "postgres".into()),
		("LEPIS_SERVICE_PASSWORD", "x".into()),
	]
	.into_iter()
	.map(|(k, v)| (k.to_string(), v))
	.collect();
	let app: Arc<App> = App::new(Config::from_map(&config).unwrap()).unwrap();
	let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let lepis = l.local_addr().unwrap().to_string();
	tokio::spawn(server::serve(app.clone(), l));
	let al = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let admin = Admin {
		addr: al.local_addr().unwrap().to_string(),
	};
	tokio::spawn(lepis::admin::serve_admin(
		app.clone(),
		al,
		TOKEN.into(),
		Arc::new(tokio::sync::Notify::new()),
	));
	tokio::time::sleep(Duration::from_millis(500)).await;

	admin
		.op(json!({"op": "keyspace.create", "name": "acct", "key_type": "bigint", "seed": SEED, "ranges": 4, "nodes": [1]}))
		.await;
	admin
		.op(
			json!({"op": "table.distribute", "table": "physx.ledger", "column": "acct", "keyspace": "acct"}),
		)
		.await;

	// A cluster of two: the data node added, and a range moved onto it (logically).
	let (dh, dp) = data.rsplit_once(':').unwrap();
	admin
		.op(json!({"op": "node.add", "name": "n2", "host": dh, "port": dp.parse::<u16>().unwrap(), "dbname": "postgres", "sslmode": "disable"}))
		.await;
	d.batch_execute("grant create on database postgres to phys_app")
		.await
		.unwrap();
	let r = ranges(&admin.status().await, "acct");
	let j = admin
		.op(
			json!({"op": "range.move", "keyspace": "acct", "range": r[0].0.to_string(), "to": "n2"}),
		)
		.await;
	assert_eq!(transfer(&j)["strategy"], "logical", "{j:#}");

	// Two nodes: the home has the notice triggers, its copies replay them, and the data API's
	// own are off on both nodes.
	until(&home, NOTE_TRIGGERS, "2", "the home's notice triggers").await;
	for (c, a) in [(&sb, &standby), (&sb2, &standby2)] {
		until(
			c,
			NOTE_TRIGGERS,
			"2",
			&format!("{a} carries the home's notice triggers"),
		)
		.await;
		assert_eq!(one(c, GUARDED).await, one(&home, GUARDED).await);
	}
	for a in [&primary, &data] {
		let deadline = Instant::now() + Duration::from_secs(30);
		while pgrst_states(a).await != "DD" {
			assert!(
				Instant::now() < deadline,
				"the data API's triggers are on at {a}"
			);
			tokio::time::sleep(Duration::from_millis(200)).await;
		}
	}

	// (a) The standby joins and takes a range of the home by promotion; its settle drops the
	// notice triggers it came with.
	let (sh, sp) = standby.rsplit_once(':').unwrap();
	admin
		.op(
			json!({"op": "node.attach", "name": "n3", "host": sh, "port": sp.parse::<u16>().unwrap(),
			"dbname": "postgres", "sslmode": "disable", "standby_of": 1}),
		)
		.await;
	let j = admin
		.op(
			json!({"op": "range.move", "keyspace": "acct", "range": r[1].0.to_string(), "to": "n3"}),
		)
		.await;
	let t = transfer(&j);
	assert_eq!(t["strategy"], "physical", "{j:#}");
	assert_eq!(t["phase"], "cleaned", "{j:#}");
	for v in t["verify"].as_array().unwrap() {
		assert_eq!(v["equal"], true, "{v}");
	}
	settled(&sb, "n3").await;
	assert!(ranges(&admin.status().await, "acct").contains(&(r[1].0, r[1].1, 3)));
	let deadline = Instant::now() + Duration::from_secs(30);
	while pgrst_states(&standby).await != "DD" {
		assert!(
			Instant::now() < deadline,
			"the data API's triggers are on at n3"
		);
		tokio::time::sleep(Duration::from_millis(200)).await;
	}

	// (c) A schema change through the cluster reaches the data API, and every node.
	reaches_the_data_api(&lepis, &primary, &[&primary, &data, &standby], "pn_after_a").await;

	// (b) The stuck state a settle that failed on it left: a node promoted that still has the
	// home's whole catalog, the function without the guard and both triggers. The home's function
	// is set back to the old one, so its copy has it, and the settle is made to fail once.
	home.batch_execute(OLD_NOTE_FUNCTION).await.unwrap();
	home.batch_execute(BLOCKER).await.unwrap();
	until(
		&sb2,
		GUARDED,
		"f",
		"the second standby replays the old function",
	)
	.await;
	until(
		&sb2,
		"select count(*) from pg_event_trigger where evtname = 'pn_block_settle'",
		"1",
		"the second standby replays the blocker",
	)
	.await;
	let (sh, sp) = standby2.rsplit_once(':').unwrap();
	admin
		.op(
			json!({"op": "node.attach", "name": "n4", "host": sh, "port": sp.parse::<u16>().unwrap(),
			"dbname": "postgres", "sslmode": "disable", "standby_of": 1}),
		)
		.await;
	let id = admin
		.start(
			&json!({"op": "range.move", "keyspace": "acct", "range": r[2].0.to_string(), "to": "n4"}),
		)
		.await;
	let j = admin.wait(id).await;
	assert_eq!(j["state"], "failed", "the settle was not held: {j:#}");
	assert!(
		matches!(
			transfer(&j)["phase"].as_str(),
			Some("verified" | "unverified")
		),
		"not stopped at the settle: {j:#}"
	);
	assert!(
		j.to_string().contains("held by the test"),
		"the settle failed on something else: {j:#}"
	);
	assert_eq!(
		one(&sb2, "select pg_is_in_recovery()").await,
		"f",
		"n4 was not promoted"
	);
	assert_eq!(one(&sb2, GUARDED).await, "f", "n4 has the guarded function");
	assert_eq!(
		one(&sb2, NOTE_TRIGGERS).await,
		"2",
		"n4 lost the notice triggers"
	);
	assert_eq!(
		one(&sb2, "select (to_regclass('lepis.node') is not null)::text").await,
		"true",
		"n4 lost its copy of the catalog"
	);
	// Its settle run again: through with the old function, by dropping the triggers first.
	for c in [&sb2, &home] {
		c.batch_execute(
			"drop event trigger pn_block_settle; drop function public.pn_block_settle()",
		)
		.await
		.unwrap();
	}
	let (code, v) = admin
		.call("POST", &format!("/v1/jobs/{id}/resume"), None)
		.await;
	assert_eq!(code, 200, "resume: {v}");
	let j = admin.wait(id).await;
	assert_eq!(j["state"], "done", "the settle run again: {j:#}");
	assert_eq!(transfer(&j)["phase"], "cleaned", "{j:#}");
	settled(&sb2, "n4").await;
	assert!(ranges(&admin.status().await, "acct").contains(&(r[2].0, r[2].1, 4)));

	// The home's own function back, as its router has it, and the data API still told.
	home.batch_execute(lepis::notices::NOTICES_SQL)
		.await
		.unwrap();
	reaches_the_data_api(
		&lepis,
		&primary,
		&[&primary, &data, &standby, &standby2],
		"pn_after_b",
	)
	.await;
	admin.op(json!({"op": "verify", "keyspace": "acct"})).await;
}
