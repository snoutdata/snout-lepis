//! A data node that is a guarded pair follows its own
//! failover in the catalog, with no control plane. The node's primary and its synchronous standby
//! each have a guard; one witness holds the pair as `<project>/<node>`; the router and its admin
//! API run here. Its primary's postmaster and guard are killed: the standby's guard is granted the
//! place, promotes its copy and asks the router for `node.readdress`, the catalog names the
//! promoted copy, and a write through the router lands there, with the one written before.
//!
//! Needs `LEPIS_GN_HOME`, `LEPIS_GN_A` (the node's primary) and `LEPIS_GN_B` (its standby, streaming
//! as `b`), from `scripts/it-guard-node.sh`; skips without them.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, Instant};

use lepis::config::Config;
use lepis::guard::run::{GuardConfig, run_guard};
use lepis::guard::serve::{WitnessConfig, serve_witness};
use lepis::server::{self, App};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

const ADMIN_TOKEN: &str = "a-guard-node-admin-token";
/// The routers' `LEPIS_READDRESS_TOKEN`: the secret of the per-node tokens; the guard holds n2's.
const READDRESS_TOKEN: &str = "a-guard-node-readdress-token";
const OPERATOR: &str = "a-guard-node-operator";
const PAIR_TOKEN: &str = "a-guard-node-pair-token-of-32-chars-or-more";
const PAIR: &str = "a19x3mjw9p0j1/b2k4m6p8r0t1v";
const LEASE_MS: u64 = 4_000;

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
		.connect_timeout(Duration::from_secs(3))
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

/// One HTTP call, as the admin API and the witness both take them.
async fn http(
	addr: &str,
	token: &str,
	method: &str,
	path: &str,
	body: Option<&Value>,
) -> (u16, Value) {
	let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
	let body = body.map(|b| b.to_string()).unwrap_or_default();
	let req = format!(
		"{method} {path} HTTP/1.1\r\nhost: lepis\r\nauthorization: Bearer {token}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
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

/// Polls `check` every 200 ms until it holds, failing with `what` past `limit`.
async fn until<F, Fut>(limit: Duration, what: &str, mut check: F)
where
	F: FnMut() -> Fut,
	Fut: std::future::Future<Output = bool>,
{
	let deadline = Instant::now() + limit;
	while !check().await {
		assert!(Instant::now() < deadline, "not {what} within {limit:?}");
		tokio::time::sleep(Duration::from_millis(200)).await;
	}
}

fn status_of(path: &PathBuf) -> Value {
	std::fs::read_to_string(path)
		.ok()
		.and_then(|t| serde_json::from_str(&t).ok())
		.unwrap_or(Value::Null)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_data_node_pair_follows_its_own_failover_in_the_catalog() {
	let (Some(home), Some(a), Some(b)) =
		(env("LEPIS_GN_HOME"), env("LEPIS_GN_A"), env("LEPIS_GN_B"))
	else {
		eprintln!("LEPIS_GN_HOME / LEPIS_GN_A / LEPIS_GN_B not set; skipped");
		return;
	};
	let (h, pa, pb) = (
		admin_of(&home).await,
		admin_of(&a).await,
		admin_of(&b).await,
	);
	assert_eq!(
		one(&pb, "select pg_is_in_recovery()").await,
		"t",
		"{b} is not a standby"
	);

	// The application's role with ONE verifier on the home and the node (L11); the node's table.
	h.batch_execute(
		"drop schema if exists gn cascade; drop schema if exists lepis cascade;
		do $$ begin
			if not exists (select from pg_roles where rolname = 'gn_app') then
				create role gn_app login password 'app-pw';
			end if;
		end $$;
		create schema gn; create table gn.t (k bigint primary key, v text);
		grant usage on schema gn to gn_app; grant select, insert on gn.t to gn_app;",
	)
	.await
	.expect("home");
	let verifier = one(
		&h,
		"select rolpassword from pg_authid where rolname = 'gn_app'",
	)
	.await;
	let v = lepis::catalog::quote_literal(&verifier);
	pa.batch_execute(&format!(
		"drop schema if exists gn cascade;
		do $$ begin
			if exists (select from pg_roles where rolname = 'gn_app') then alter role gn_app password {v};
			else create role gn_app login password {v}; end if;
		end $$;
		create schema gn; create table gn.t (k bigint primary key, v text);
		grant usage on schema gn to gn_app; grant select, insert on gn.t to gn_app;"
	))
	.await
	.expect("node");
	until(
		Duration::from_secs(30),
		"the standby replaying the node's table",
		|| async {
			one(
				&pb,
				"select count(*) from pg_tables where schemaname = 'gn'",
			)
			.await == "1"
		},
	)
	.await;

	// The catalog: the home, and node 2 at the primary, owning every key.
	let ((hh, hp), (ah, ap), (bh, bp)) = (
		home.rsplit_once(':').unwrap(),
		a.rsplit_once(':').unwrap(),
		b.rsplit_once(':').unwrap(),
	);
	h.batch_execute(&format!(
		"{catalog}
		insert into lepis.node (id, name, host, port, dbname, sslmode, kind, state) values
			(1, 'n1', '{hh}', {hp}, 'postgres', 'disable', 'home', 'active'),
			(2, 'n2', '{ah}', {ap}, 'postgres', 'disable', 'data', 'active');
		insert into lepis.keyspace values ('k', 'hash', 'bigint', 7);
		insert into lepis.range values ('k', {lo}, {hi}, 2);
		insert into lepis.relation values ('gn', 't', 'sharded', 'k', 'k');
		select lepis.bump();",
		catalog = lepis::catalog::CATALOG_SQL,
		lo = i64::MIN,
		hi = i64::MAX,
	))
	.await
	.expect("catalog");

	// The router and its admin API.
	let config: HashMap<String, String> = [
		("LEPIS_HOME", home.clone()),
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
	let admin = al.local_addr().unwrap().to_string();
	tokio::spawn(lepis::admin::serve_admin_tokens(
		app.clone(),
		al,
		lepis::admin::Tokens {
			admin: ADMIN_TOKEN.into(),
			readdress: Some(READDRESS_TOKEN.into()),
		},
		Arc::new(tokio::sync::Notify::new()),
	));

	// The witness, holding the node's pair under its `<project>/<node>` name.
	let dir = std::env::temp_dir().join(format!("lepis-gn-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(&dir).unwrap();
	let witness = {
		let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
		l.local_addr().unwrap().to_string()
	};
	tokio::spawn(serve_witness(WitnessConfig {
		addr: witness.clone(),
		dir: dir.join("witness"),
		operator_token: OPERATOR.into(),
		tls: None,
		cleartext_ok: false,
	}));
	tokio::time::sleep(Duration::from_millis(500)).await;
	let encoded = PAIR.replace('/', "%2F");
	let (s, v) = http(
		&witness,
		OPERATOR,
		"PUT",
		&format!("/v1/clusters/{encoded}"),
		Some(&json!({"primary": "a", "standby": "b", "lease_ms": LEASE_MS, "token": PAIR_TOKEN})),
	)
	.await;
	assert_eq!(s, 201, "{v}");

	// A guard beside each copy, each told the node's id, the router and its own address.
	let guard = |copy: &str, peer: &str, pg: &str| {
		let m: HashMap<String, String> = [
			("LEPIS_GUARD_WITNESS", witness.clone()),
			("LEPIS_GUARD_CLUSTER", PAIR.into()),
			("LEPIS_GUARD_TOKEN", PAIR_TOKEN.into()),
			("LEPIS_GUARD_COPY", copy.into()),
			("LEPIS_GUARD_PEER", peer.into()),
			("LEPIS_GUARD_PG", pg.into()),
			("LEPIS_GUARD_PG_SSLMODE", "disable".into()),
			("LEPIS_GUARD_PG_PASSWORD", "x".into()),
			(
				"LEPIS_GUARD_STATE",
				dir.join(format!("{copy}.json")).display().to_string(),
			),
			(
				"LEPIS_GUARD_STATUS",
				dir.join(format!("{copy}.status")).display().to_string(),
			),
			("LEPIS_GUARD_LEASE_MS", LEASE_MS.to_string()),
			("LEPIS_GUARD_TICK_MS", "500".into()),
			("LEPIS_GUARD_NODE_ID", "2".into()),
			("LEPIS_GUARD_ROUTERS", admin.clone()),
			(
				"LEPIS_GUARD_ROUTER_TOKEN",
				lepis::admin::readdress_token_for(READDRESS_TOKEN, "2"),
			),
			("LEPIS_GUARD_ADDRESS", pg.into()),
		]
		.into_iter()
		.map(|(k, v)| (k.to_string(), v))
		.collect();
		GuardConfig::from_map(&m).expect("guard config")
	};
	let guard_a = tokio::spawn(run_guard(guard("a", "b", &a)));
	let _guard_b = tokio::spawn(run_guard(guard("b", "a", &b)));
	let (status_a, status_b) = (dir.join("a.status"), dir.join("b.status"));

	// The pair at rest: b synchronous and vouched for, and a's guard finds the catalog names a
	// already (a plan refused as already done changes nothing).
	until(Duration::from_secs(60), "b vouched for", || async {
		let (_, st) = http(
			&witness,
			OPERATOR,
			"GET",
			&format!("/v1/clusters/{encoded}"),
			None,
		)
		.await;
		st["eligible"] == json!(true)
	})
	.await;
	until(
		Duration::from_secs(30),
		"a's guard seeing the catalog name a",
		|| async { status_of(&status_a)["readdress"] == "named" },
	)
	.await;
	assert_eq!(
		status_of(&status_b)["readdress"],
		"idle",
		"a standby asks nothing"
	);
	let (_, jobs) = http(&admin, ADMIN_TOKEN, "GET", "/v1/jobs", None).await;
	assert_eq!(jobs["jobs"], json!([]), "already done: no job written");
	// n2's token is made as the host makes it (`lepisNodeReaddressToken`: over the id in decimal);
	// the router keys it as `readdress_key` does, so the two agree here or every guard is refused.
	let n2_token = lepis::admin::readdress_token_for(READDRESS_TOKEN, "2");
	assert_eq!(
		n2_token,
		lepis::admin::readdress_token_for(
			READDRESS_TOKEN,
			&lepis::admin::readdress_key(lepis::catalog::NodeId(2))
		)
	);
	// It writes and reads n2's node.readdress jobs, and nothing else.
	for (method, path, body) in [
		("GET", "/v1/jobs", None),
		("GET", "/v1/status", None),
		(
			"POST",
			"/v1/jobs",
			Some(json!({"op": "node.remove", "node": 2})),
		),
	] {
		let (status, _) = http(&admin, &n2_token, method, path, body.as_ref()).await;
		assert_eq!(status, 403, "{method} {path} with n2's readdress token");
	}
	// a's ask, refused as already done, still kept its epoch on the row.
	let epoch_a: i64 = one(
		&h,
		"select coalesce(labels->>'readdress_epoch', '-1') from lepis.node where id = 2",
	)
	.await
	.parse()
	.unwrap();
	assert!(epoch_a >= 1, "a's epoch was not kept: {epoch_a}");
	let ask = |host: &str, port: &str, epoch: Option<i64>| {
		let mut v = json!({"op": "node.readdress", "node": 2, "host": host, "port": port.parse::<u16>().unwrap()});
		if let Some(e) = epoch {
			v["epoch"] = json!(e);
		}
		v
	};
	let at_a = ask(ah, ap, Some(epoch_a));
	// The right token is taken: a's own ask again, done already (twice: a replay writes nothing).
	for _ in 0..2 {
		let (status, v) = http(&admin, &n2_token, "POST", "/v1/jobs", Some(&at_a)).await;
		assert_eq!(
			(status, v["error"]["kind"].as_str()),
			(409, Some("already_done")),
			"n2's token, n2's address: {v}"
		);
	}
	// Any other is no token for n2: the secret itself, another node's, one of another shape.
	for token in [
		READDRESS_TOKEN.to_string(),
		lepis::admin::readdress_token_for(READDRESS_TOKEN, "3"),
		lepis::admin::readdress_token_for("another-secret-sixteen", "2"),
		n2_token.to_uppercase(),
		"x".to_string(),
	] {
		let (status, _) = http(&admin, &token, "POST", "/v1/jobs", Some(&at_a)).await;
		assert_eq!(
			status, 401,
			"a readdress of n2 with a token not n2's: {token}"
		);
	}
	// Without an epoch it is refused; with an older one, or a's own for another address, stale.
	let (status, v) = http(
		&admin,
		&n2_token,
		"POST",
		"/v1/jobs",
		Some(&ask(ah, ap, None)),
	)
	.await;
	assert_eq!(status, 400, "no epoch: {v}");
	for (body, what) in [
		(ask(ah, ap, Some(epoch_a - 1)), "an older epoch"),
		(
			ask("127.0.0.1", "1", Some(epoch_a)),
			"the same epoch, elsewhere",
		),
	] {
		let (status, v) = http(&admin, &n2_token, "POST", "/v1/jobs", Some(&body)).await;
		assert_eq!(
			(status, v["error"]["kind"].as_str()),
			(409, Some("stale_epoch")),
			"{what}: {v}"
		);
	}
	let (_, jobs) = http(&admin, ADMIN_TOKEN, "GET", "/v1/jobs", None).await;
	assert_eq!(jobs["jobs"], json!([]), "none of these wrote a job");

	let app_client = connect(&lepis, "gn_app", "app-pw")
		.await
		.expect("through the router");
	app_client
		.batch_execute("insert into gn.t (k, v) values (1, 'before')")
		.await
		.expect("a write before");
	assert_eq!(
		one(&pa, "select count(*) from gn.t").await,
		"1",
		"the write is on the node"
	);

	// The primary's server dies: its guard, and its postmaster as a crash would.
	guard_a.abort();
	let pid = one(
		&pa,
		"select split_part(pg_read_file('postmaster.pid'), chr(10), 1)",
	)
	.await;
	let _ = pa
		.batch_execute(&format!("copy (select 1) to program 'kill -KILL {pid}'"))
		.await;
	let killed = Instant::now();

	// b promoted, and the catalog names it: the router reads it at the epoch the job bumped.
	until(Duration::from_secs(60), "the catalog naming b", || async {
		one(
			&h,
			"select host || ':' || port from lepis.node where id = 2",
		)
		.await == format!("{bh}:{bp}")
	})
	.await;
	eprintln!(
		"the catalog named b {:?} after a was killed",
		killed.elapsed()
	);
	assert_eq!(one(&pb, "select pg_is_in_recovery()").await, "f");
	// The guard learns it when it next asks after the job (every second).
	until(
		Duration::from_secs(10),
		"b's guard seeing the catalog name b",
		|| async { status_of(&status_b)["readdress"] == "named" },
	)
	.await;
	let (_, jobs) = http(&admin, ADMIN_TOKEN, "GET", "/v1/jobs", None).await;
	let done: Vec<&Value> = jobs["jobs"]
		.as_array()
		.unwrap()
		.iter()
		.filter(|j| j["op"] == "node.readdress" && j["state"] == "done")
		.collect();
	assert_eq!(done.len(), 1, "one job: {jobs}");
	// n2's token reads that job, another node's does not.
	let job = done[0]["id"].as_i64().unwrap();
	let (status, _) = http(&admin, &n2_token, "GET", &format!("/v1/jobs/{job}"), None).await;
	assert_eq!(status, 200, "n2's token reads n2's job");
	for other in ["1", "3"] {
		let t = lepis::admin::readdress_token_for(READDRESS_TOKEN, other);
		let (status, _) = http(&admin, &t, "GET", &format!("/v1/jobs/{job}"), None).await;
		assert_eq!(
			status, 401,
			"node {other}'s token (3: no node) reads no job of n2"
		);
	}
	// A job it may not see, none, or no job id at all: the same answer.
	for path in ["/v1/jobs/abc", "/v1/jobs/99999999"] {
		let (status, _) = http(&admin, &n2_token, "GET", path, None).await;
		assert_eq!(status, 401, "{path} with n2's token");
	}
	// Replays: a's old ask (its primary is gone) is stale; b's own again is done already.
	let epoch_b: i64 = one(
		&h,
		"select coalesce(labels->>'readdress_epoch', '-1') from lepis.node where id = 2",
	)
	.await
	.parse()
	.unwrap();
	assert!(
		epoch_b > epoch_a,
		"b's epoch {epoch_b} is not past a's {epoch_a}"
	);
	let (status, v) = http(&admin, &n2_token, "POST", "/v1/jobs", Some(&at_a)).await;
	assert_eq!(
		(status, v["error"]["kind"].as_str()),
		(409, Some("stale_epoch")),
		"a's ask replayed after b took over: {v}"
	);
	let (status, v) = http(
		&admin,
		&n2_token,
		"POST",
		"/v1/jobs",
		Some(&ask(bh, bp, Some(epoch_b))),
	)
	.await;
	assert_eq!(
		(status, v["error"]["kind"].as_str()),
		(409, Some("already_done")),
		"b's ask replayed: {v}"
	);
	assert_eq!(
		one(
			&h,
			"select host || ':' || port from lepis.node where id = 2"
		)
		.await,
		format!("{bh}:{bp}"),
		"the replays changed nothing"
	);
	// A person re-addresses n2 (no epoch) to b by another name; the guard of epoch_b asking for
	// its own address again is taken, not refused as stale: the row no longer says what it did.
	let ip = one(&pb, "select host(inet_server_addr())").await;
	let (status, v) = http(
		&admin,
		ADMIN_TOKEN,
		"POST",
		"/v1/jobs",
		Some(&ask(&ip, bp, None)),
	)
	.await;
	assert_eq!(status, 201, "a person's readdress: {v}");
	until(Duration::from_secs(30), "n2 at b's other name", || async {
		one(&h, "select host from lepis.node where id = 2").await == ip
	})
	.await;
	assert_eq!(
		one(
			&h,
			"select coalesce(labels->>'readdress_by_hand', '') || ',' || (labels->>'readdress_epoch') from lepis.node where id = 2"
		)
		.await,
		format!("true,{epoch_b}")
	);
	let (status, v) = http(
		&admin,
		&n2_token,
		"POST",
		"/v1/jobs",
		Some(&ask(bh, bp, Some(epoch_b))),
	)
	.await;
	// The guard may have asked first.
	assert!(
		status == 201 || v["error"]["kind"] == "already_done",
		"epoch_b for b after a person's readdress: {status} {v}"
	);
	until(Duration::from_secs(30), "n2 back at b", || async {
		one(
			&h,
			"select host || ':' || port || ',' || coalesce(labels->>'readdress_by_hand', '') from lepis.node where id = 2",
		)
		.await == format!("{bh}:{bp},")
	})
	.await;

	// A write through the router lands on b, beside the one acknowledged before.
	let deadline = Instant::now() + Duration::from_secs(30);
	loop {
		let client = connect(&lepis, "gn_app", "app-pw").await;
		match client {
			Some(c) => match c
				.batch_execute("insert into gn.t (k, v) values (2, 'after')")
				.await
			{
				Ok(()) => break,
				Err(e) => assert!(
					Instant::now() < deadline,
					"no write after the failover: {e}"
				),
			},
			None => assert!(Instant::now() < deadline, "no login after the failover"),
		}
		tokio::time::sleep(Duration::from_millis(250)).await;
	}
	assert_eq!(
		one(
			&pb,
			"select string_agg(k || '=' || v, ',' order by k) from gn.t"
		)
		.await,
		"1=before,2=after"
	);
	let _ = std::fs::remove_dir_all(&dir);
	eprintln!("ok: {:?} from the kill to the write on b", killed.elapsed());
}
