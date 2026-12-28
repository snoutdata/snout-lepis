//! What a schema change takes away from a split table it takes from every chunk: a column, a NOT NULL and
//! a CHECK, also from chunks that moved, so an insert that is right for the table is right for the chunk.
//! And chunks from before that was so: put right where it is safe, and what an old change left is told.
//!
//! Needs `LEPIS_IT_HOME`, `LEPIS_IT_DATA_NODES` and `LEPIS_ORACLE_REFERENCE` (`scripts/it.sh`,
//! `LEPIS_IT_ONLY=cluster_columns`). Skips without.

#[macro_use]
mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;
use lepis::config::Config;
use lepis::ops::{Pg, Target, stream};
use lepis::server::{self, App};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TOKEN: &str = "a-token-for-the-columns-test";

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

	/// Runs one operation to the end; it must finish.
	async fn op(&self, op: Value) -> Value {
		let (status, v) = self.call("POST", "/v1/jobs", Some(&op)).await;
		assert_eq!(status, 201, "run {op}: {v}");
		let id = v["job"].as_i64().unwrap();
		let deadline = Instant::now() + Duration::from_secs(100);
		loop {
			let (_, j) = self.call("GET", &format!("/v1/jobs/{id}"), None).await;
			match j["state"].as_str() {
				Some("done") => return j,
				Some("failed" | "cancelled") => panic!("{op} did not finish: {j:#}"),
				_ if Instant::now() > deadline => panic!("job {id} did not finish: {j:#}"),
				_ => tokio::time::sleep(Duration::from_millis(200)).await,
			}
		}
	}
}

async fn one(c: &Client, sql: &str) -> String {
	match c
		.simple_query(sql)
		.await
		.unwrap()
		.into_iter()
		.find_map(|m| match m {
			SimpleQueryMessage::Row(r) => Some(r.get(0).map(str::to_string)),
			_ => None,
		}) {
		Some(Some(v)) => v,
		_ => String::new(),
	}
}

/// Lepis on this bed: its admin API, and where clients connect.
async fn started(b: &Bed) -> (Arc<App>, Admin, String) {
	let config: HashMap<String, String> = [
		("LEPIS_HOME", b.home.clone()),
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
	(app, admin, lepis)
}

/// The chunks on a server whose columns or constraints count as their own though the table has them.
const OWN: &str = "select count(*) from pg_inherits i join pg_class k on k.oid = i.inhrelid \
	where i.inhparent = 'col.t'::regclass and k.relkind = 'r' \
	and (exists (select from pg_attribute a where a.attrelid = k.oid and a.attislocal and a.attinhcount > 0) \
		or exists (select from pg_constraint o where o.conrelid = k.oid and o.conislocal and o.coninhcount > 0))";

/// The names of the chunks a server has rows of `col.t` in.
const CHUNKS: &str = "select coalesce(string_agg(k.oid::regclass::text, ' ' order by k.relname), '') from pg_inherits i \
	join pg_class k on k.oid = i.inhrelid where i.inhparent = 'col.t'::regclass and k.relkind = 'r'";

#[tokio::test]
async fn what_a_table_loses_its_chunks_lose_too() {
	let b = need_bed!();
	let nodes = node_ids(&b);
	let mut on = Vec::new();
	for (_, a) in &nodes {
		let c = connect(a, "postgres", "x").await;
		c.batch_execute("drop schema if exists col cascade")
			.await
			.unwrap();
		c.batch_execute(PGRST_TRIGGERS).await.unwrap();
		on.push(c);
	}
	distribute(&b).await;
	let (app, admin, lepis) = started(&b).await;
	let home = &on[0];
	// An app makes its schema on every server itself: this version brings none along.
	for c in &on[1..] {
		c.batch_execute("create schema col authorization lepis_app")
			.await
			.unwrap();
	}
	home.batch_execute(
		"create schema col authorization lepis_app; set role lepis_app;
		create table col.t (id bigint primary key, m text not null, n int not null, o int, d text default 'old',
			constraint o_pos check (o > 0));
		insert into col.t (id, m, n, o) select g, 'm', g, g from generate_series(1, 200) g;
		reset role",
	)
	.await
	.unwrap();
	admin
		.op(json!({"op": "keyspace.create", "name": "kc", "key_type": "bigint", "nodes": [1, 2]}))
		.await;
	admin
		.op(json!({"op": "table.distribute", "table": "col.t", "column": "id", "keyspace": "kc", "chunks": 8}))
		.await;
	// One range goes on, so the third server's chunks came by a move.
	let range = one(
		home,
		"select lo from lepis.range where keyspace = 'kc' and node_id = 2 order by lo limit 1",
	)
	.await;
	admin
		.op(json!({"op": "range.move", "keyspace": "kc", "range": range, "to": 3}))
		.await;
	let mut with_chunks = 0;
	for c in &on {
		with_chunks += usize::from(!one(c, CHUNKS).await.is_empty());
	}
	assert!(with_chunks >= 2, "only {with_chunks} servers have chunks");

	let client = connect(&lepis, "lepis_app", "app-pw").await;
	for sql in [
		"alter table col.t drop column m",
		"alter table col.t alter column n drop not null",
		"alter table col.t drop constraint o_pos",
		// The new column is not the old one, though it has its name and type.
		"alter table col.t drop column d, add column d text default 'new'",
	] {
		client
			.batch_execute(sql)
			.await
			.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
	}
	let rows: Vec<String> = (1001..=1200).map(|i| format!("({i}, null, -1)")).collect();
	client
		.batch_execute(&format!(
			"insert into col.t (id, n, o) values {}",
			rows.join(", ")
		))
		.await
		.unwrap_or_else(|e| panic!("the insert: {e:?}"));
	assert_eq!(one(&client, "select count(*) from col.t").await, "400");
	assert_eq!(
		one(&client, "select count(*) from col.t where d = 'new'").await,
		"400"
	);
	for (i, c) in on.iter().enumerate() {
		assert_eq!(one(c, OWN).await, "0", "server {}", i + 1);
	}

	// Chunks from before: their columns are their own, and one still has a column its table lost.
	let (at, old) = {
		let mut found = None;
		for (i, c) in on.iter().enumerate() {
			if let Some(name) = one(c, CHUNKS)
				.await
				.split(' ')
				.next()
				.filter(|n| !n.is_empty())
			{
				found = Some((i, name.to_string()));
			}
		}
		found.expect("a chunk")
	};
	on[at]
		.batch_execute(&format!(
			"update pg_attribute set attislocal = true where attrelid = '{old}'::regclass and attnum > 0 and attinhcount > 0;
			alter table {old} add column gone int not null default 7"
		))
		.await
		.unwrap();
	assert_eq!(one(&on[at], OWN).await, "1");
	// Added again, Postgres would merge it with the one the chunk kept, and "7" would be back: refused, and
	// nothing of it stays, before the round put the marks right and after it.
	let again = async |when: &str, sql: &str| {
		let e = client.batch_execute(sql).await.expect_err(when);
		let e = e.as_db_error().unwrap();
		assert_eq!(e.code().code(), "0A000", "{when}: {e}");
		assert!(
			e.message().starts_with("col.t had a column gone before")
				&& e.message()
					.contains(&format!("alter table {old} drop column gone")),
			"{when}: {e}"
		);
		for c in &on {
			let shell = "select count(*) from pg_attribute where attrelid = to_regclass('col.t') and attname = 'gone'";
			assert_eq!(one(c, shell).await, "0", "{when}");
		}
	};
	again("before the round", "alter table col.t add column gone int").await;
	let mut h = Pg::connect(&app, &Target::home(&app)).await.unwrap();
	stream::reconcile(&app, &mut h).await;
	assert_eq!(one(&on[at], OWN).await, "0", "the marks are put right");
	let (_, status) = admin.call("GET", "/v1/status", None).await;
	let told = status["chunk_left"].as_array().cloned().unwrap_or_default();
	assert_eq!(told.len(), 1, "{:#}", status["chunk_left"]);
	assert_eq!(told[0]["node"], json!(nodes[at].0.0));
	assert_eq!(told[0]["chunk"], json!(old));
	assert_eq!(told[0]["table"], json!("col.t"));
	assert_eq!(told[0]["what"], json!("column gone (not null)"));
	let command = told[0]["command"].as_str().unwrap().to_string();
	assert_eq!(command, format!("alter table {old} drop column gone"));
	// Told and not taken away: that is the owner's to do.
	assert_eq!(
		one(&on[at], &format!("select max(gone) from {old}")).await,
		"7"
	);
	again("after it", "alter table col.t add column gone int").await;
	again(
		"if not exists",
		"alter table col.t add column fine int, add column if not exists gone int",
	)
	.await;
	client
		.batch_execute("alter table col.t add column fine int")
		.await
		.expect("a new name");
	on[at].batch_execute(&command).await.unwrap();
	client
		.batch_execute("alter table col.t add column gone int")
		.await
		.expect("after the told statement");
	assert_eq!(one(&client, "select count(gone) from col.t").await, "0");
	stream::reconcile(&app, &mut h).await;
	let (_, status) = admin.call("GET", "/v1/status", None).await;
	assert_eq!(status["chunk_left"], json!([]));
}
