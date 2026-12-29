//! Phase 4's gate against a real three-node cluster: the operations engine moves rows while a
//! write load runs through Lepis, and afterwards no row is lost or duplicated.
//!
//! A table is distributed from the home node, then a range is split (half moving), a range moves,
//! two ranges merge, a tenant is pinned to its own node, a node is drained and removed, the
//! cluster scales back out (node add, then a rebalance), and a move is cancelled; then verify. Eight writers insert and update
//! through the router the whole time, retrying what the cutovers refuse (`40001` from a fence, which the node says as `23514`,
//! the `57014` of a drain abort, a broken session). The write latency each one saw, retries
//! included, is the pause the application felt; the jobs record the pause they measured.
//!
//! Needs `LEPIS_IT_HOME`, `LEPIS_IT_DATA_NODES` and `LEPIS_ORACLE_REFERENCE` (`scripts/it.sh`).

#[macro_use]
mod common;

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use common::*;
use lepis::config::Config;
use lepis::server::{self, App};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const TOKEN: &str = "an-admin-token-for-the-tests";
const WORKERS: usize = 8;
const SEED_ROWS: i64 = 20_000;
static T0: std::sync::OnceLock<Instant> = std::sync::OnceLock::new();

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

	async fn plan(&self, op: Value) -> Value {
		let (status, plan) = self.call("POST", "/v1/plan", Some(&op)).await;
		assert_eq!(status, 200, "plan {op}: {plan}");
		for k in [
			"steps",
			"moves",
			"estimated_rows",
			"estimated_copy_seconds",
			"expected_pause_ms",
			"max_write_pause_ms",
		] {
			assert!(plan.get(k).is_some(), "plan {op} has no {k}: {plan}");
		}
		plan
	}

	async fn start(&self, op: Value) -> i64 {
		let (status, v) = self.call("POST", "/v1/jobs", Some(&op)).await;
		assert_eq!(status, 201, "run {op}: {v}");
		v["job"].as_i64().unwrap()
	}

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

	/// Plans, runs and waits for one operation; it must finish.
	async fn op(&self, op: Value) -> Value {
		let plan = self.plan(op.clone()).await;
		let id = self.start(op.clone()).await;
		let j = self.wait(id).await;
		assert_eq!(j["state"], "done", "{op} failed: {j:#}");
		eprintln!(
			"  (finished at {:.1}s)",
			T0.get().map_or(0.0, |t| t.elapsed().as_secs_f64())
		);
		for s in j["steps"].as_array().unwrap() {
			let d = &s["detail"];
			if d.get("prepare_ms").is_some() {
				eprintln!(
					"    move: tables {} ms, prepared {} ms, copy {} s, mark {} ms, cutover {}",
					d["tables_ms"],
					d["prepare_ms"],
					d["copy_seconds"],
					d["mark_rtt_ms"],
					d["cutover"]
				);
			}
		}
		eprintln!(
			"{:<18} job {id}: {} cutover(s), estimated {} rows, {:.1}s copy; measured pauses {:?} ms",
			op["op"].as_str().unwrap(),
			plan["cutovers"],
			plan["estimated_rows"],
			plan["estimated_copy_seconds"].as_f64().unwrap_or(0.0),
			pauses(&j)
				.iter()
				.map(|p| p.round() as i64)
				.collect::<Vec<_>>(),
		);
		j
	}

	async fn status(&self) -> Value {
		let (s, v) = self.call("GET", "/v1/status", None).await;
		assert_eq!(s, 200, "{v}");
		v
	}
}

/// The ranges of a keyspace, as (lo, hi, node).
fn ranges(status: &Value, keyspace: &str) -> Vec<(i64, i64, i64)> {
	status["keyspaces"]
		.as_array()
		.unwrap()
		.iter()
		.find(|k| k["name"] == keyspace)
		.unwrap()["ranges"]
		.as_array()
		.unwrap()
		.iter()
		.map(|r| {
			(
				r["lo"].as_str().unwrap().parse().unwrap(),
				r["hi"].as_str().unwrap().parse().unwrap(),
				r["node"].as_i64().unwrap(),
			)
		})
		.collect()
}

/// Every cutover a job made: its measured pause.
fn pauses(job: &Value) -> Vec<f64> {
	job["steps"]
		.as_array()
		.unwrap()
		.iter()
		.filter_map(|s| s["detail"]["cutover"]["pause_ms"].as_f64())
		.collect()
}

async fn try_connect(address: &str) -> Option<Client> {
	let (host, port) = address.rsplit_once(':').unwrap();
	let (client, conn) = tokio_postgres::Config::new()
		.host(host)
		.port(port.parse().unwrap())
		.user("lepis_app")
		.password("app-pw")
		.dbname("postgres")
		.connect_timeout(Duration::from_secs(5))
		.connect(NoTls)
		.await
		.ok()?;
	tokio::spawn(conn);
	Some(client)
}

#[derive(Default)]
struct Stats {
	/// When each write started (from the test's start) and how long it took, retries included.
	latency: Vec<(Duration, Duration)>,
	inserted: Vec<(i64, i64)>,
	/// Per row: updates acknowledged, and updates whose outcome is unknown (the session broke).
	updated: BTreeMap<(i64, i64), (i32, i32)>,
	errors: BTreeMap<String, usize>,
	stale_updates: usize,
}

struct Rng(u64);
impl Rng {
	fn next(&mut self) -> u64 {
		self.0 ^= self.0 << 13;
		self.0 ^= self.0 >> 7;
		self.0 ^= self.0 << 17;
		self.0
	}
}

enum Outcome {
	Done,
	/// The session broke after the statement was sent: it may or may not have committed.
	Unknown,
}

/// One write, retried until it lands. An insert that meets its own key on a retry landed the
/// first time; an update that matches nothing went to a node that no longer owns the row (a
/// session that has not reloaded the catalog) and is retried on a fresh session.
async fn write(
	lepis: &str,
	client: &mut Option<Client>,
	sql: &str,
	insert: bool,
	stats: &StdMutex<Stats>,
) -> Outcome {
	let begun = Instant::now();
	let mut trail: Vec<String> = Vec::new();
	let mut attempt = 0;
	loop {
		attempt += 1;
		assert!(attempt < 2000, "{sql} never landed");
		if client.is_none() {
			*client = try_connect(lepis).await;
			if client.is_none() {
				tokio::time::sleep(Duration::from_millis(20)).await;
				continue;
			}
		}
		let c = client.as_ref().unwrap();
		match c.simple_query(sql).await {
			Ok(messages) => {
				let n = messages.iter().find_map(|m| match m {
					SimpleQueryMessage::CommandComplete(n) => Some(*n),
					_ => None,
				});
				if !insert && n == Some(0) {
					stats.lock().unwrap().stale_updates += 1;
					trail.push(format!("{} stale", begun.elapsed().as_millis()));
					*client = None;
					continue;
				}
				if begun.elapsed() > Duration::from_secs(2) {
					eprint!(
						"t={:.1}s ",
						T0.get().map_or(0.0, |t| t.elapsed().as_secs_f64())
					);
					eprintln!(
						"slow write: {} ms, {attempt} attempts {trail:?}: {sql}",
						begun.elapsed().as_millis()
					);
				}
				return Outcome::Done;
			}
			Err(e) => {
				let code = e.as_db_error().map(|d| d.code().code().to_string());
				trail.push(format!(
					"{} {}",
					begun.elapsed().as_millis(),
					code.clone().unwrap_or_else(|| e.to_string())
				));
				if insert && attempt > 1 && code.as_deref() == Some("23505") {
					return Outcome::Done;
				}
				*stats
					.lock()
					.unwrap()
					.errors
					.entry(code.clone().unwrap_or_else(|| "session".into()))
					.or_default() += 1;
				*client = None;
				if code.is_none() && !insert {
					return Outcome::Unknown;
				}
				tokio::time::sleep(Duration::from_millis(5)).await;
			}
		}
	}
}

async fn load(
	lepis: String,
	w: usize,
	stop: Arc<AtomicBool>,
	next: Arc<AtomicI64>,
	stats: Arc<StdMutex<Stats>>,
	t0: Instant,
) {
	let mut rng = Rng(0x9e37_79b9_7f4a_7c15 ^ (w as u64 + 1).wrapping_mul(0x2545_f491_4f6c_dd1d));
	let mut client = try_connect(&lepis).await;
	let mut mine: Vec<(i64, i64)> = Vec::new();
	while !stop.load(Ordering::Relaxed) {
		let started = t0.elapsed();
		let begun = Instant::now();
		if mine.is_empty() || rng.next() % 10 < 6 {
			let acct = (rng.next() % 1000) as i64 + 1;
			let id = next.fetch_add(1, Ordering::Relaxed);
			let sql = format!(
				"insert into opsx.ledger (acct, id, n, note) values ({acct}, {id}, 0, 'w{w}')"
			);
			write(&lepis, &mut client, &sql, true, &stats).await;
			mine.push((acct, id));
			let mut s = stats.lock().unwrap();
			s.inserted.push((acct, id));
			s.latency.push((started, begun.elapsed()));
		} else {
			let (acct, id) = mine[(rng.next() % mine.len() as u64) as usize];
			let sql = format!("update opsx.ledger set n = n + 1 where acct = {acct} and id = {id}");
			let outcome = write(&lepis, &mut client, &sql, false, &stats).await;
			let mut s = stats.lock().unwrap();
			let e = s.updated.entry((acct, id)).or_default();
			match outcome {
				Outcome::Done => e.0 += 1,
				Outcome::Unknown => e.1 += 1,
			}
			s.latency.push((started, begun.elapsed()));
		}
	}
}

fn percentile(v: &mut [f64], p: f64) -> f64 {
	if v.is_empty() {
		return 0.0;
	}
	v.sort_by(|a, b| a.partial_cmp(b).unwrap());
	v[((v.len() as f64 - 1.0) * p).round() as usize]
}

/// With LEPIS_IT_CHUNKS set (the run that lays the oracle out as chunks, common/mod.rs) the table
/// is stored as chunks: every move is a chunk move, the split lands between
/// chunks, and there is no pin (a chunked keyspace has none). Otherwise one heap a node.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn operations_under_write_load_lose_nothing() {
	ops_under_load(std::env::var("LEPIS_IT_CHUNKS").is_ok()).await;
}

async fn ops_under_load(chunked: bool) {
	let b = need_bed!();
	let nodes = node_ids(&b);
	let home = connect(&b.home, "postgres", "x").await;
	for (_, a) in &nodes {
		let admin = connect(a, "postgres", "x").await;
		// The marker rows an earlier run left (the heap run before the chunked one) go too.
		admin
			.batch_execute("drop schema if exists opsx cascade; drop table if exists lepis.marker")
			.await
			.unwrap();
	}
	home.batch_execute(&format!(
		"create schema opsx;
		create table opsx.ledger (acct bigint not null, id bigint not null, n int not null default 0,
			note text, primary key (acct, id));
		grant usage on schema opsx to lepis_app;
		grant select, insert, update, delete on opsx.ledger to lepis_app;
		insert into opsx.ledger select (g % 500) + 1, g, 0, 'seed' from generate_series(1, {SEED_ROWS}) g;"
	))
	.await
	.unwrap();

	// One router, with the admin API on a port of its own.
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

	// The API refuses without the token, and names what it cannot do.
	let mut s = tokio::net::TcpStream::connect(&admin.addr).await.unwrap();
	s.write_all(b"GET /v1/status HTTP/1.1\r\n\r\n")
		.await
		.unwrap();
	let mut out = String::new();
	s.read_to_string(&mut out).await.unwrap();
	assert!(out.starts_with("HTTP/1.1 401"), "{out}");
	let (code, e) = admin
		.call(
			"POST",
			"/v1/plan",
			Some(&json!({"op": "range.move", "keyspace": "nope", "range": 0, "to": 2})),
		)
		.await;
	assert_eq!(
		(code, e["error"]["kind"].as_str()),
		(404, Some("no_such_keyspace")),
		"{e}"
	);
	assert!(
		e["error"]["message"]
			.as_str()
			.unwrap()
			.contains("no keyspace nope"),
		"{e}"
	);
	// 404 for what does not exist, 400 for input that cannot be right, 409 for what the
	// cluster's state refuses; `kind` is the machine-readable reason.
	for (method, path, body, status, kind) in [
		("GET", "/v1/jobs/99999", None, 404, "no_such_job"),
		("POST", "/v1/jobs/99999/cancel", None, 404, "no_such_job"),
		("POST", "/v1/jobs/99999/resume", None, 404, "no_such_job"),
		(
			"POST",
			"/v1/plan",
			Some(json!({"op": "range.teleport"})),
			400,
			"unknown_operation",
		),
		(
			"POST",
			"/v1/plan",
			Some(json!({"op": "range.move", "keyspace": "tenant"})),
			400,
			"bad_request",
		),
		(
			"POST",
			"/v1/plan",
			Some(json!({"op": "node.remove", "node": 1})),
			409,
			"home_node",
		),
		(
			"POST",
			"/v1/plan",
			Some(json!({"op": "node.remove", "node": 2})),
			409,
			"node_not_empty",
		),
		("POST", "/v1/nothing", None, 404, "no_such_route"),
	] {
		let (code, e) = admin.call(method, path, body.as_ref()).await;
		assert_eq!(
			(code, e["error"]["kind"].as_str()),
			(status, Some(kind)),
			"{method} {path}: {e}"
		);
		assert!(
			e["error"]["message"]
				.as_str()
				.is_some_and(|m| !m.is_empty()),
			"{e}"
		);
	}
	// A plan's 64-bit bounds are strings.
	let first = ranges(&admin.status().await, "tenant")[0].0;
	let p = admin
		.plan(json!({"op": "range.split", "keyspace": "tenant", "range": first.to_string()}))
		.await;
	let split = &p["steps"][0]["args"]["change"]["split"];
	assert_eq!(split["lo"], json!(first.to_string()), "{p}");
	assert!(
		p["moves"][0]["change"]["range_owner"]["hi"].is_string(),
		"{p}"
	);

	admin
		.op(json!({"op": "keyspace.create", "name": "acct", "key_type": "bigint", "seed": 4242, "ranges": 2, "nodes": [1, 2]}))
		.await;

	// A node.add at the address of a node already in the cluster is refused, before anything
	// there is touched.
	let (h2, p2) = b.data[0].rsplit_once(':').unwrap();
	let (code, e) = admin
		.call(
			"POST",
			"/v1/plan",
			Some(&json!({"op": "node.add", "name": "n9", "host": h2, "port": p2.parse::<u16>().unwrap(), "dbname": "postgres", "sslmode": "disable"})),
		)
		.await;
	assert_eq!(
		(code, e["error"]["kind"].as_str()),
		(409, Some("node_name_taken")),
		"{e}"
	);
	// The leader made the stream tables on every node (its reconcile), with the transaction id.
	for (_, a) in &nodes {
		let c = connect(a, "postgres", "x").await;
		let deadline = Instant::now() + Duration::from_secs(30);
		loop {
			let n: i64 = c
				.query_one(
					"select count(*) from pg_attribute where not attisdropped and attnum > 0 and \
					((attrelid = to_regclass('lepis.marker') and attname = 'xid') \
					or (attrelid = to_regclass('lepis.origin') and attname = 'name'))",
					&[],
				)
				.await
				.unwrap()
				.get(0);
			let trigger: i64 = c
				.query_one(
					"select count(*) from pg_event_trigger where evtname = 'lepis_mirror_publications'",
					&[],
				)
				.await
				.unwrap()
				.get(0);
			// The home too: a node like the others (the publication trigger with the tables).
			if n == 2 && trigger == 1 {
				break;
			}
			assert!(
				Instant::now() < deadline,
				"{a} has no lepis.marker, lepis.origin or publication trigger"
			);
			tokio::time::sleep(Duration::from_millis(200)).await;
		}
	}

	// The load, through Lepis, for the rest of the test.
	let stop = Arc::new(AtomicBool::new(false));
	let next = Arc::new(AtomicI64::new(1_000_000));
	let stats = Arc::new(StdMutex::new(Stats::default()));
	let t0 = Instant::now();
	T0.set(t0).ok();
	let sampler = tokio::spawn(sample_stalls(nodes.clone(), stop.clone(), t0));
	let mut workers = Vec::new();
	for w in 0..WORKERS {
		workers.push(tokio::spawn(load(
			lepis.clone(),
			w,
			stop.clone(),
			next.clone(),
			stats.clone(),
			t0,
		)));
	}
	tokio::time::sleep(Duration::from_secs(2)).await;

	let mut jobs = Vec::new();
	jobs.push(
		admin
			.op(
				json!({"op": "table.distribute", "table": "opsx.ledger", "column": "acct", "keyspace": "acct", "heap": !chunked}),
			)
			.await,
	);

	// Split node 2's range and move the upper half to node 3.
	let st = admin.status().await;
	let (lo2, hi2, _) = *ranges(&st, "acct").iter().find(|r| r.2 == 2).unwrap();
	jobs.push(
		admin
			.op(json!({"op": "range.split", "keyspace": "acct", "range": lo2.to_string(), "to": 3}))
			.await,
	);
	let st = admin.status().await;
	let r = ranges(&st, "acct");
	assert!(
		r.iter().any(|x| x.0 == lo2 && x.2 == 2) && r.iter().any(|x| x.1 == hi2 && x.2 == 3),
		"{r:?}"
	);
	let upper = r.iter().find(|x| x.1 == hi2).unwrap().0;

	// A publication made on node 3 itself (not through Lepis), after its chunks were made: the
	// next move onto node 3 puts every chunk there in it (a chunk is published where it lives).
	let n3 = connect(&b.data[1], "postgres", "x").await;
	if chunked {
		n3.batch_execute("create publication cdc_it_pub for table opsx.ledger")
			.await
			.unwrap();
	}

	// Node 1's range moves to node 3.
	let (lo1, _, _) = *r.iter().find(|x| x.2 == 1).unwrap();
	jobs.push(
		admin
			.op(
				json!({"op": "range.move", "keyspace": "acct", "range": lo1.to_string(), "to": "n3"}),
			)
			.await,
	);
	if chunked {
		let (chunks, published): (i64, i64) = {
			let r = n3
				.query_one(
					"select count(*), count(*) filter (where exists (select from pg_publication_rel pr \
						join pg_publication p on p.oid = pr.prpubid where p.pubname = 'cdc_it_pub' and pr.prrelid = i.inhrelid)) \
					from pg_inherits i where i.inhparent = 'opsx.ledger'::regclass",
					&[],
				)
				.await
				.unwrap();
			(r.get(0), r.get(1))
		};
		assert!(chunks > 0, "node 3 has no chunk of opsx.ledger");
		assert_eq!(
			published, chunks,
			"a chunk on node 3 is not in the shell's publication"
		);
		n3.batch_execute("drop publication cdc_it_pub")
			.await
			.unwrap();
		// A shell put in a publication outside Lepis's DDL path (a reader's own) brings its chunks
		// in the same statement, and takes them out with it (the node's event trigger).
		// ONLY: Postgres adds the shell alone, so what puts the chunks there is Lepis's.
		let in_pub = |p: &str| {
			format!(
				"select count(*) filter (where exists (select from pg_publication_rel pr \
				join pg_publication p on p.oid = pr.prpubid where p.pubname = '{p}' and pr.prrelid = i.inhrelid)) \
				from pg_inherits i where i.inhparent = 'opsx.ledger'::regclass"
			)
		};
		let count = |sql: String| {
			let n3 = &n3;
			async move { n3.query_one(&sql, &[]).await.unwrap().get::<_, i64>(0) }
		};
		// A publication of the shell made while Lepis's own mirror runs (its flag set) is left as
		// it is by the trigger: it mirrors only the publication changed.
		n3.batch_execute(
			"set lepis.mirroring = 'on'; create publication cdc_it_other for table only opsx.ledger; reset lepis.mirroring",
		)
		.await
		.unwrap();
		assert_eq!(count(in_pub("cdc_it_other")).await, 0);
		n3.batch_execute(
			"create publication cdc_it_late; alter publication cdc_it_late add table only opsx.ledger",
		)
		.await
		.unwrap();
		assert_eq!(
			count(in_pub("cdc_it_late")).await,
			chunks,
			"the chunks did not join the publication with their shell"
		);
		assert_eq!(
			count(in_pub("cdc_it_other")).await,
			0,
			"the trigger changed a publication nobody altered"
		);
		n3.batch_execute("alter publication cdc_it_late drop table only opsx.ledger")
			.await
			.unwrap();
		assert_eq!(
			count(in_pub("cdc_it_late")).await,
			0,
			"the chunks did not leave the publication with their shell"
		);
		// A chunk another session holds: the customer's statement is neither blocked past the
		// trigger's lock wait nor failed; the chunks wait for the reconcile.
		let chunk: String = n3
			.query_one(
				"select i.inhrelid::regclass::text from pg_inherits i where i.inhparent = 'opsx.ledger'::regclass order by 1 limit 1",
				&[],
			)
			.await
			.unwrap()
			.get(0);
		let locker = connect(&b.data[1], "postgres", "x").await;
		locker
			.batch_execute(&format!(
				"begin; lock table {chunk} in access exclusive mode"
			))
			.await
			.unwrap();
		let t = Instant::now();
		n3.batch_execute("alter publication cdc_it_late add table only opsx.ledger")
			.await
			.expect("the customer's statement failed because of the trigger");
		assert!(
			t.elapsed() < Duration::from_secs(5),
			"blocked {:?}",
			t.elapsed()
		);
		let shell: i64 = n3
			.query_one(
				"select count(*) from pg_publication_rel r join pg_publication p on p.oid = r.prpubid \
				where p.pubname = 'cdc_it_late' and r.prrelid = 'opsx.ledger'::regclass",
				&[],
			)
			.await
			.unwrap()
			.get(0);
		assert_eq!(shell, 1, "the customer's change did not stand");
		locker.batch_execute("rollback").await.unwrap();
		n3.batch_execute("drop publication cdc_it_late; drop publication cdc_it_other")
			.await
			.unwrap();
	}
	// Both sides wrote a lepis.marker row for each move marker, the same rows, in a table PUBLIC
	// may not touch.
	let marked = "select coalesce(string_agg(chunk || ':' || from_node || '>' || to_node || '@' || epoch, ',' order by chunk, epoch), '') \
		from lepis.marker where prefix = 'lepis.move' and from_node = 'n1' and to_node = 'n3'";
	let on_n3: String = n3.query_one(marked, &[]).await.unwrap().get(0);
	assert!(on_n3.contains("acct#"), "no marker row on n3: {on_n3:?}");
	let on_n1: String = home.query_one(marked, &[]).await.unwrap().get(0);
	assert_eq!(on_n1, on_n3, "the two sides' marker rows differ");
	let public: i64 = n3
		.query_one(
			"select count(*) from pg_class c, aclexplode(coalesce(c.relacl, acldefault('r', c.relowner))) a \
			where c.oid = 'lepis.marker'::regclass and a.grantee = 0",
			&[],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(public, 0, "PUBLIC may touch lepis.marker");
	// Each side's rows of the move were written by one transaction, the messages' own.
	let xids: i64 = n3
		.query_one(
			"select count(distinct xid) from lepis.marker where prefix = 'lepis.move' \
			and from_node = 'n1' and to_node = 'n3' and epoch = (select max(epoch) from lepis.marker \
				where prefix = 'lepis.move' and from_node = 'n1' and to_node = 'n3')",
			&[],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(
		xids, 1,
		"n3's marker rows of one move in more than one transaction"
	);
	// The move's subscriptions on node 3 are gone, and their origins are still named in
	// lepis.origin, under its job, in a table PUBLIC may not touch either.
	let moved_job = jobs.last().unwrap()["id"].as_i64().unwrap();
	let r = n3
		.query_one(
			"select (select count(*) from lepis.origin where job = $1 and name ~ '^pg_[0-9]+$'), \
			(select count(*) from pg_subscription where subname like 'lepis\\_j%'), \
			(select count(*) from pg_class c, aclexplode(coalesce(c.relacl, acldefault('r', c.relowner))) a \
				where c.oid = 'lepis.origin'::regclass and a.grantee = 0)",
			&[&moved_job],
		)
		.await
		.unwrap();
	let (origins, subs, public): (i64, i64, i64) = (r.get(0), r.get(1), r.get(2));
	assert!(origins > 0, "no lepis.origin row for job {moved_job} on n3");
	assert_eq!(subs, 0, "a move's subscription is left on n3");
	assert_eq!(public, 0, "PUBLIC may touch lepis.origin");

	// The two halves of the split come back together (the upper half moves to node 2 first).
	jobs.push(
		admin
			.op(
				json!({"op": "range.merge", "keyspace": "acct", "a": lo2.to_string(), "b": upper.to_string()}),
			)
			.await,
	);
	let st = admin.status().await;
	assert!(
		ranges(&st, "acct").contains(&(lo2, hi2, 2)),
		"{:?}",
		ranges(&st, "acct")
	);

	// A tenant on a node of its own (a heap keyspace; a chunked one has no pins).
	if !chunked {
		jobs.push(
			admin
				.op(json!({"op": "tenant.pin", "keyspace": "acct", "value": "7", "node": 3}))
				.await,
		);
		let st = admin.status().await;
		let pins = &st["keyspaces"]
			.as_array()
			.unwrap()
			.iter()
			.find(|k| k["name"] == "acct")
			.unwrap()["pins"];
		assert_eq!(pins, &json!([{"value": "7", "node": 3}]));
	}

	// Node 3 gives everything back (every keyspace, the pin included) and leaves.
	jobs.push(admin.op(json!({"op": "node.drain", "node": 3})).await);
	// A change stream's slot on node 3 that has not confirmed its last change holds the removal
	// (the retire message, read past by every stream), with no time limit; once it confirms, the node goes and so does the slot.
	n3.batch_execute("select pg_create_logical_replication_slot('cdc_it', 'test_decoding')")
		.await
		.unwrap();
	let id = admin.start(json!({"op": "node.remove", "node": 3})).await;
	let deadline = Instant::now() + Duration::from_secs(60);
	let held = loop {
		let (_, j) = admin.call("GET", &format!("/v1/jobs/{id}"), None).await;
		if let Some(w) = j["steps"][0]["detail"]["waiting_for_streams"].as_str() {
			break w.to_string();
		}
		assert!(Instant::now() < deadline, "the removal never waited: {j:#}");
		tokio::time::sleep(Duration::from_millis(200)).await;
	};
	assert!(held.contains("cdc_it"), "{held}");
	// Nothing moves onto the node being removed.
	let st = admin.status().await;
	let (lo, _, _) = ranges(&st, "acct")[0];
	let (code, e) = admin
		.call(
			"POST",
			"/v1/plan",
			Some(
				&json!({"op": "range.move", "keyspace": "acct", "range": lo.to_string(), "to": 3}),
			),
		)
		.await;
	assert_eq!(
		(code, e["error"]["kind"].as_str()),
		(409, Some("node_unsuitable")),
		"{e}"
	);
	// The waiting removal does not hold up the queue: a later job runs and finishes meanwhile.
	let later = admin
		.start(json!({"op": "restore_point", "name": "it_while_waiting"}))
		.await;
	let lj = admin.wait(later).await;
	assert_eq!(
		lj["state"], "done",
		"a job after the waiting removal: {lj:#}"
	);
	tokio::time::sleep(Duration::from_secs(6)).await;
	let (_, j) = admin.call("GET", &format!("/v1/jobs/{id}"), None).await;
	assert_eq!(
		j["state"], "running",
		"the removal went ahead of its stream: {j:#}"
	);
	assert!(
		ranges(&admin.status().await, "acct")
			.iter()
			.all(|r| r.2 != 3),
		"node 3 still owns rows"
	);
	n3.batch_execute("select pg_replication_slot_advance('cdc_it', pg_current_wal_lsn())")
		.await
		.unwrap();
	let j = admin.wait(id).await;
	assert_eq!(j["state"], "done", "{j:#}");
	assert_eq!(
		j["steps"][0]["detail"]["slots_dropped_3"],
		json!(["cdc_it"]),
		"{j:#}"
	);
	// Where it confirmed when it was dropped, kept with the job, at or past the retire position.
	let detail = &j["steps"][0]["detail"];
	let at = detail["slots_confirmed_3"]["cdc_it"]
		.as_str()
		.unwrap_or_default()
		.to_string();
	let retire = detail["retire_lsn_3"]
		.as_str()
		.unwrap_or_default()
		.to_string();
	let past: bool = n3
		.query_one(
			"select $1::text::pg_lsn >= $2::text::pg_lsn",
			&[&at, &retire],
		)
		.await
		.unwrap()
		.get(0);
	assert!(past, "cdc_it dropped at {at}, retire {retire}: {j:#}");
	let left: i64 = n3
		.query_one(
			"select count(*) from pg_replication_slots where slot_name = 'cdc_it'",
			&[],
		)
		.await
		.unwrap()
		.get(0);
	assert_eq!(left, 0, "the confirmed slot was left on the removed node");
	eprintln!("node.remove        job {id}: waited for cdc_it, then removed n3 and dropped it");
	jobs.push(j);
	// The same server joins again as a new node, and the keyspaces spread onto it.
	let (h3, p3) = b.data[1].rsplit_once(':').unwrap();
	jobs.push(
		admin
			.op(json!({"op": "scale", "add": [{"name": "n4", "host": h3, "port": p3.parse::<u16>().unwrap(), "dbname": "postgres", "sslmode": "disable"}]}))
			.await,
	);
	let st = admin.status().await;
	assert!(
		ranges(&st, "acct").iter().any(|r| r.2 == 4),
		"{:?}",
		ranges(&st, "acct")
	);
	// Joining again, the server's rows from when it was n3 were cleared; what is there now is n4's.
	let n4 = connect(&b.data[1], "postgres", "x").await;
	let r = n4
		.query_one(
			"select (select count(*) from lepis.marker where 'n3' in (from_node, to_node)), \
			(select count(*) from lepis.origin where job = $1)",
			&[&moved_job],
		)
		.await
		.unwrap();
	let (old_markers, old_origins): (i64, i64) = (r.get(0), r.get(1));
	assert_eq!(
		(old_markers, old_origins),
		(0, 0),
		"node.add left the rows of the server's earlier membership"
	);

	// A move cancelled at once: rolled back before its cutover, or finished after it.
	let st = admin.status().await;
	let (lo, _, owner) = ranges(&st, "acct")[0];
	let to = if owner == 1 { 2 } else { 1 };
	let id = admin
		.start(json!({"op": "range.move", "keyspace": "acct", "range": lo.to_string(), "to": to}))
		.await;
	// Cancelled once its copy is under way, so the rollback is what is tested.
	let deadline = Instant::now() + Duration::from_secs(60);
	while Instant::now() < deadline {
		let (_, j) = admin.call("GET", &format!("/v1/jobs/{id}"), None).await;
		if j["steps"][0]["detail"]["phase"].is_string() {
			break;
		}
		tokio::time::sleep(Duration::from_millis(20)).await;
	}
	let (code, c) = admin
		.call("POST", &format!("/v1/jobs/{id}/cancel"), None)
		.await;
	assert_eq!(code, 200, "{c}");
	let j = admin.wait(id).await;
	assert_eq!(j["state"], "cancelled", "{j:#}");
	let st = admin.status().await;
	if j["steps"][0]["detail"]["phase"] == "rolled_back" {
		assert!(
			ranges(&st, "acct").contains(&(lo, ranges(&st, "acct")[0].1, owner)),
			"a rolled back move changed the owner"
		);
	}
	eprintln!(
		"cancel             job {id}: phase {}",
		j["steps"][0]["detail"]["phase"]
	);
	jobs.push(j);

	tokio::time::sleep(Duration::from_secs(2)).await;
	stop.store(true, Ordering::Relaxed);
	for w in workers {
		w.await.unwrap();
	}
	sampler.await.unwrap();
	let v = admin.op(json!({"op": "verify"})).await;
	let report = &v["steps"][0]["detail"];
	assert_eq!(report["ok"], true, "{report:#}");
	for t in report["tables"].as_array().unwrap() {
		assert_eq!(t["foreign_rows"], "0", "left for cleanup: {t}");
	}

	// Every row exactly once across the nodes, every acknowledged write in it.
	let mut seen: BTreeMap<(i64, i64), i32> = BTreeMap::new();
	let mut dup = 0;
	for (id, a) in &nodes {
		let c = connect(a, "postgres", "x").await;
		let rows = c
			.query("select acct, id, n from opsx.ledger", &[])
			.await
			.unwrap();
		eprintln!("node {}: {} ledger rows", id.0, rows.len());
		for r in rows {
			if seen.insert((r.get(0), r.get(1)), r.get(2)).is_some() {
				dup += 1;
			}
		}
	}
	let stats = std::mem::take(&mut *stats.lock().unwrap());
	let expected: HashSet<(i64, i64)> = (1..=SEED_ROWS)
		.map(|g| ((g % 500) + 1, g))
		.chain(stats.inserted.iter().copied())
		.collect();
	let lost = expected.iter().filter(|k| !seen.contains_key(k)).count();
	let extra = seen.keys().filter(|k| !expected.contains(k)).count();
	let mut wrong_updates = 0;
	for (k, (acked, unknown)) in &stats.updated {
		let n = seen.get(k).copied().unwrap_or(-1);
		if n < *acked || n > acked + unknown {
			wrong_updates += 1;
			eprintln!("row {k:?}: n = {n}, {acked} updates acknowledged, {unknown} unknown");
		}
	}
	let mut slow: Vec<(Duration, Duration)> = stats.latency.clone();
	slow.sort_by_key(|(_, d)| std::cmp::Reverse(*d));
	eprintln!(
		"slowest writes (started at, took): {:?}",
		slow.iter()
			.take(5)
			.map(|(s, d)| (s.as_secs_f64(), d.as_millis()))
			.collect::<Vec<_>>()
	);
	let mut all: Vec<f64> = stats
		.latency
		.iter()
		.map(|(_, d)| d.as_secs_f64() * 1000.0)
		.collect();
	let writes = all.len();
	let p50 = percentile(&mut all, 0.50);
	let p99 = percentile(&mut all, 0.99);
	let p999 = percentile(&mut all, 0.999);
	let max = all.last().copied().unwrap_or(0.0);
	let mut cut: Vec<f64> = jobs.iter().flat_map(pauses).collect();
	let cutovers = cut.len();
	let cut_p99 = percentile(&mut cut, 0.99);
	let cut_max = cut.last().copied().unwrap_or(0.0);
	let version = home
		.query_one("select current_setting('server_version_num')", &[])
		.await
		.unwrap()
		.get::<_, String>(0);
	eprintln!(
		"GATE pg {version}: {writes} writes ({} inserts, {} rows updated) in {:.1}s; lost {lost}, duplicated {dup}, unexpected {extra}, wrong updates {wrong_updates}",
		stats.inserted.len(),
		stats.updated.len(),
		t0.elapsed().as_secs_f64()
	);
	eprintln!(
		"GATE pg {version}: client write latency p50 {p50:.1} ms, p99 {p99:.1} ms, p99.9 {p999:.1} ms, max {max:.1} ms"
	);
	eprintln!(
		"GATE pg {version}: {cutovers} cutovers, measured pause p99 {cut_p99:.1} ms, max {cut_max:.1} ms; retried errors {:?}, stale updates {}",
		stats.errors, stats.stale_updates
	);
	assert_eq!((lost, dup, extra, wrong_updates), (0, 0, 0, 0));
	// An application's role may write all through a conversion; and a statement of its own that a
	// chunk move refused runs again where its rows are, so the client is never told to retry it.
	assert_eq!(stats.errors.get("42501"), None, "{:?}", stats.errors);
	if chunked {
		assert_eq!(stats.errors.get("40001"), None, "{:?}", stats.errors);
	}
	assert!(
		cut_max <= 2000.0,
		"a cutover paused writes for {cut_max} ms"
	);
	assert!(p99 <= 2000.0, "p99 write latency {p99} ms");

	// Nothing a job made is left on any node.
	for (_, a) in &nodes {
		let c = connect(a, "postgres", "x").await;
		let left: i64 = c
			.query_one(
				"select (select count(*) from pg_replication_slots where slot_name like 'lepis_j%') \
				+ (select count(*) from pg_publication where pubname like 'lepis_j%') \
				+ (select count(*) from pg_subscription where subname like 'lepis_j%')",
				&[],
			)
			.await
			.unwrap()
			.get(0);
		assert_eq!(
			left, 0,
			"{a} still has a slot, publication or subscription a job made"
		);
	}
	let st = admin.status().await;
	assert!(
		st["routers"]
			.as_array()
			.unwrap()
			.iter()
			.any(|r| r["current"] == true),
		"{st:#}"
	);

	// A hold (lepis.hold) stops the table going home, its dechunk too, while later jobs run; once
	// it is gone the job starts; a new hold lets the step under way finish and holds the next, with
	// lepis.moving() false while it waits and true otherwise from its first move through its last
	// moving step (the dechunk on chunks).
	home.batch_execute(
		"insert into lepis.hold (holder, reason, expires_at) values ('it', 'the test', now() + interval '10 minutes')",
	)
	.await
	.unwrap();
	let id = admin
		.start(json!({"op": "table.global", "table": "opsx.ledger"}))
		.await;
	let deadline = Instant::now() + Duration::from_secs(60);
	loop {
		let (_, j) = admin.call("GET", &format!("/v1/jobs/{id}"), None).await;
		if j["steps"][0]["detail"]["held"].is_string() {
			break;
		}
		assert!(Instant::now() < deadline, "the move was not held: {j:#}");
		tokio::time::sleep(Duration::from_millis(200)).await;
	}
	let later = admin
		.start(json!({"op": "restore_point", "name": "it_while_held"}))
		.await;
	assert_eq!(
		admin.wait(later).await["state"],
		"done",
		"a job after the held one"
	);
	let (_, j) = admin.call("GET", &format!("/v1/jobs/{id}"), None).await;
	assert_eq!(j["state"], "running", "{j:#}");
	assert!(
		j["steps"]
			.as_array()
			.unwrap()
			.iter()
			.all(|s| s["started_at"].is_null()),
		"a held step started: {j:#}"
	);
	async fn moving_of(c: &Client, id: i64) -> (String, String) {
		let r = c
			.query_one(
				"select lepis.moving()::text, (select string_agg(kind || ':' || state \
					|| case when detail ? 'held' then ':held' else '' end \
					|| case when started_at is not null then ':started' else '' end, ',' order by n) \
				from lepis.job_step where job_id = $1)",
				&[&id],
			)
			.await
			.unwrap();
		(r.get::<_, String>(0), r.get::<_, String>(1))
	}
	let moving = |c| moving_of(c, id);
	assert_eq!(
		moving(&home).await.0,
		"false",
		"moving() while the only job is held"
	);
	home.batch_execute("delete from lepis.hold where holder = 'it'")
		.await
		.unwrap();
	let mut rehold = false;
	let mut released = false;
	let mut pending_at_rehold = 0;
	let mut seen_between = 0;
	let mut seen_held = 0;
	let pending_moves = |steps: &str| {
		steps
			.split(',')
			.filter(|s| {
				(s.starts_with("transfer:") || s.starts_with("dechunk:"))
					&& s.contains(":pending")
					&& !s.contains(":started")
			})
			.count()
	};
	let deadline = Instant::now() + Duration::from_secs(300);
	loop {
		let (m, steps) = moving(&home).await;
		let started = steps.contains("transfer:done") || steps.contains("transfer:running");
		if started && !rehold {
			// A new hold while the job runs: the step under way finishes, the next waits.
			home.batch_execute(
				"insert into lepis.hold (holder, reason, expires_at) values ('it', 'again', now() + interval '10 minutes')",
			)
			.await
			.unwrap();
			rehold = true;
			pending_at_rehold = pending_moves(&moving(&home).await.1);
		}
		let held_now = steps.contains(":held");
		if rehold && !released {
			assert_eq!(
				pending_moves(&steps),
				pending_at_rehold,
				"a moving step started under the hold: {steps}"
			);
		}
		if held_now {
			// Waiting on the hold, the job is not moving: the holder goes on.
			assert_eq!(
				m, "false",
				"moving() true while the job waits on the hold: {steps}"
			);
			seen_held += 1;
			if rehold && !released {
				home.batch_execute("delete from lepis.hold where holder = 'it'")
					.await
					.unwrap();
				released = true;
			}
		}
		// A move done and one of its job's moving steps (a later move, the dechunk) still to do.
		let moving_open = steps.split(',').any(|s| {
			(s.starts_with("transfer:") || s.starts_with("dechunk:")) && !s.contains(":done")
		});
		if steps.contains("transfer:done") && moving_open && !held_now {
			assert_eq!(
				m, "true",
				"moving() false between a move and its job's last moving step: {steps}"
			);
			seen_between += 1;
		}
		let (_, j) = admin.call("GET", &format!("/v1/jobs/{id}"), None).await;
		if j["state"] != "running" && j["state"] != "pending" {
			assert_eq!(j["state"], "done", "{j:#}");
			if chunked {
				assert_eq!(
					j["steps"].as_array().unwrap().last().unwrap()["kind"],
					"dechunk",
					"{j:#}"
				);
			}
			break;
		}
		assert!(
			Instant::now() < deadline,
			"table.global did not finish: {j:#}"
		);
		tokio::time::sleep(Duration::from_millis(50)).await;
	}
	assert!(rehold, "the job never started");
	eprintln!(
		"table.global       job {id}: held, started, held again at its next moving step ({seen_held} samples held, {seen_between} moving between)"
	);
	assert_eq!(moving(&home).await.0, "false", "moving() after the job");
	// A hold lasts an hour from its last write at most, whatever its holder wrote.
	home.batch_execute(
		"insert into lepis.hold (holder, reason, expires_at) values ('it', 'far ahead', now() + interval '10 days') \
		on conflict (holder) do update set expires_at = excluded.expires_at",
	)
	.await
	.unwrap();
	let capped: bool = home
		.query_one(
			"select expires_at <= now() + interval '1 hour' from lepis.hold where holder = 'it'",
			&[],
		)
		.await
		.unwrap()
		.get(0);
	assert!(capped, "a hold far ahead was kept as written");
	home.batch_execute("delete from lepis.hold where holder = 'it'")
		.await
		.unwrap();

	// The runner's pick, in a transaction nothing else sees: a parked job that has begun keeps a
	// later job off its tables, and not off others; one not begun keeps nobody off.
	home.batch_execute(
		"begin;
		create temp table it_jobs (a bigint, b bigint, c bigint) on commit drop;
		with a as (insert into lepis.job (op, args, state) values ('range.move', '{}', 'running') returning id),
			b as (insert into lepis.job (op, args) select 'range.move', '{}' from a returning id),
			c as (insert into lepis.job (op, args) select 'range.move', '{}' from b returning id)
			insert into it_jobs select (select id from a), (select id from b), (select id from c);
		insert into lepis.job_step (job_id, n, kind, args, state)
			select a, 1, 'transfer', '{\"tables\": [\"opsx.ledger\"]}'::jsonb, 'done' from it_jobs union all
			select a, 2, 'transfer', '{\"tables\": [\"opsx.ledger\"]}'::jsonb, 'pending' from it_jobs union all
			select b, 1, 'dechunk', '{\"table\": \"opsx.ledger\"}'::jsonb, 'pending' from it_jobs union all
			select c, 1, 'transfer', '{\"tables\": [\"opsx.other\"]}'::jsonb, 'pending' from it_jobs;",
	)
	.await
	.unwrap();
	let ids = home
		.query_one("select a, b, c from it_jobs", &[])
		.await
		.unwrap();
	let (ja, jb, jc): (i64, i64, i64) = (ids.get(0), ids.get(1), ids.get(2));
	let pick = |skip: Vec<i64>| {
		let home = &home;
		async move {
			let sql = lepis::ops::engine::next_job_sql(&skip);
			// Only the three: any other job still about is not this check's.
			let sql = sql.replace(
				"where state in",
				&format!("where j.id in ({ja}, {jb}, {jc}) and state in"),
			);
			home.simple_query(&sql)
				.await
				.unwrap()
				.into_iter()
				.find_map(|m| match m {
					SimpleQueryMessage::Row(r) => r.get(0).map(|v| v.parse::<i64>().unwrap()),
					_ => None,
				})
				.unwrap_or(-1)
		}
	};
	assert_eq!(
		pick(vec![ja]).await,
		jc,
		"a later job on a begun parked job's table ran first"
	);
	home.batch_execute(&format!(
		"update lepis.job_step set state = 'pending' where job_id = {ja}"
	))
	.await
	.unwrap();
	assert_eq!(
		pick(vec![ja]).await,
		jb,
		"a parked job not begun keeps nobody off"
	);
	// A keyspace a begun parked job's catalog step names (a catalog-only split) keeps another
	// job's step on it off; and an older job waits on a newer one begun and parked.
	home.batch_execute(&format!(
		"update lepis.job_step set state = 'done' where job_id = {ja} and n = 1;
		update lepis.job_step set kind = 'catalog', args = '{{\"split\": {{\"keyspace\": \"it_ks\", \"lo\": \"0\", \"at\": \"5\"}}}}' where job_id = {ja} and n = 2;
		update lepis.job_step set kind = 'catalog', args = '{{\"merge\": {{\"keyspace\": \"it_ks\", \"a\": \"0\", \"b\": \"5\"}}}}' where job_id = {jb}"
	))
	.await
	.unwrap();
	assert_eq!(
		pick(vec![ja]).await,
		jc,
		"a job on a begun parked job's keyspace ran first"
	);
	home.batch_execute(&format!(
		"update lepis.job_step set state = 'pending', args = '{{\"split\": {{\"keyspace\": \"it_ks2\", \"lo\": \"0\", \"at\": \"5\"}}}}' where job_id = {ja};
		update lepis.job set state = 'running' where id = {jc};
		update lepis.job_step set state = 'done' where job_id = {jc};
		insert into lepis.job_step (job_id, n, kind, args, state)
			values ({jc}, 2, 'catalog', '{{\"split\": {{\"keyspace\": \"it_ks2\", \"lo\": \"5\", \"at\": \"7\"}}}}', 'pending')"
	))
	.await
	.unwrap();
	assert_eq!(
		pick(vec![jc]).await,
		jb,
		"an older job ran between the steps of a newer one begun and parked"
	);
	home.batch_execute(&format!(
		"delete from lepis.job_step where job_id = {jc} and n = 2"
	))
	.await
	.unwrap();
	// A removal's retire position is forgotten at resume for a node not removed yet (its rerun
	// writes one after what it came to own), and kept for one removed (its slots still to drop).
	let removed: Option<i32> = home
		.query_one(
			"select min(id) from lepis.node where state = 'removed'",
			&[],
		)
		.await
		.unwrap()
		.get(0);
	let gone = removed.unwrap_or(-7);
	home.batch_execute(&format!(
		"update lepis.job set state = 'failed' where id = {jc};
		insert into lepis.job_step (job_id, n, kind, args, state, detail) values ({jc}, 2, 'catalog', '{{}}', 'failed',
			jsonb_build_object('retire_lsn_1', '0/1', 'retire_lsn_{gone}', '0/2', 'retiring', jsonb_build_array(1, {gone}), 'error', 'x'))"
	))
	.await
	.unwrap();
	home.execute(lepis::ops::engine::RESUME_SQL, &[&jc])
		.await
		.unwrap();
	let keys: String = home
		.query_one(
			&format!("select string_agg(k, ',' order by k) from lepis.job_step, jsonb_object_keys(detail) k where job_id = {jc} and n = 2"),
			&[],
		)
		.await
		.unwrap()
		.get(0);
	let want = if removed.is_some() {
		format!("retire_lsn_{gone},retiring")
	} else {
		"retiring".to_string()
	};
	assert_eq!(keys, want, "what resume kept of the removal's detail");
	home.batch_execute("rollback").await.unwrap();

	resumed_while_its_plan_holds(&home).await;
	node_ids_and_names(&b, &admin, &home).await;
}

/// A failed job is resumed only while its plan still holds: not once a later job names one of its
/// tables or keyspaces, or may have touched any table. In a transaction nothing else sees.
async fn resumed_while_its_plan_holds(home: &Client) {
	const MOVE: &str =
		r#"{"tables": ["opsx.ledger"], "change": {"range_owner": {"keyspace": "kx", "to": 2}}}"#;
	// The old job's step; the later one's state, step and whether that began; does the old one go on?
	let cases = [
		(
			"a pending move",
			"transfer",
			MOVE,
			"pending",
			"transfer",
			MOVE,
			false,
			false,
		),
		(
			"a running move",
			"transfer",
			MOVE,
			"running",
			"transfer",
			MOVE,
			true,
			false,
		),
		(
			"a finished move",
			"transfer",
			MOVE,
			"done",
			"transfer",
			MOVE,
			true,
			false,
		),
		(
			"a failed move",
			"transfer",
			MOVE,
			"failed",
			"transfer",
			MOVE,
			true,
			false,
		),
		(
			"a move cancelled on its way",
			"transfer",
			MOVE,
			"cancelled",
			"transfer",
			MOVE,
			true,
			false,
		),
		(
			"a move cancelled before it began",
			"transfer",
			MOVE,
			"cancelled",
			"transfer",
			MOVE,
			false,
			true,
		),
		(
			"the same table alone",
			"transfer",
			MOVE,
			"done",
			"dechunk",
			r#"{"table": "opsx.ledger"}"#,
			true,
			false,
		),
		(
			"the same keyspace alone",
			"transfer",
			MOVE,
			"done",
			"catalog",
			r#"{"change": {"many": [{"split": {"keyspace": "kx"}}]}}"#,
			true,
			false,
		),
		(
			"the keyspace dropped",
			"transfer",
			MOVE,
			"done",
			"catalog",
			r#"{"change": {"drop_keyspace": {"name": "kx"}}}"#,
			true,
			false,
		),
		(
			"another table and keyspace",
			"transfer",
			MOVE,
			"done",
			"transfer",
			r#"{"tables": ["opsx.other"], "change": {"range_owner": {"keyspace": "ky"}}}"#,
			true,
			true,
		),
		(
			"a cleanup",
			"transfer",
			MOVE,
			"done",
			"cleanup",
			r#"{"node": null}"#,
			true,
			false,
		),
		(
			"a kind not known here",
			"transfer",
			MOVE,
			"done",
			"something.new",
			"{}",
			true,
			false,
		),
		(
			"a check of the same keyspace",
			"transfer",
			MOVE,
			"done",
			"verify",
			r#"{"keyspace": "kx"}"#,
			true,
			true,
		),
		(
			"a node's new address",
			"transfer",
			MOVE,
			"done",
			"node.readdress",
			r#"{"node": 2, "spec": {"name": "n2"}}"#,
			true,
			true,
		),
		(
			"a failover, after a move",
			"node.failover",
			r#"{"node": 2}"#,
			"done",
			"transfer",
			MOVE,
			true,
			true,
		),
		(
			"a cleanup, after a move",
			"cleanup",
			r#"{"node": null}"#,
			"done",
			"transfer",
			MOVE,
			true,
			false,
		),
	];
	let mut wrong = Vec::new();
	for (what, old, old_args, state, kind, args, began, goes_on) in cases {
		home.batch_execute("begin").await.unwrap();
		let job = |state: &'static str| async move {
			home.query_one(
				"insert into lepis.job (op, args, state) values ('range.move', '{}', $1) returning id",
				&[&state],
			)
			.await
			.unwrap()
			.get::<_, i64>(0)
		};
		let (first, later) = (job("failed").await, job(state).await);
		home.batch_execute(&format!(
			"insert into lepis.job_step (job_id, n, kind, args, state, started_at) values \
				({first}, 0, '{old}', '{old_args}', 'failed', now()), \
				({later}, 0, '{kind}', '{args}', 'pending', {})",
			if began { "now()" } else { "null" }
		))
		.await
		.unwrap();
		// Asked first: the statement for the answer's words sees the job while it is failed.
		let why = home
			.query(lepis::ops::engine::LATER_JOB_SQL, &[&first])
			.await
			.unwrap();
		let went = !home
			.query(lepis::ops::engine::RESUME_SQL, &[&first])
			.await
			.unwrap()
			.is_empty();
		if went != goes_on {
			wrong.push(format!("{what}: went on {went}"));
		}
		let named = why
			.first()
			.map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)));
		let both = !args.contains("null") && args != "{}" && !old_args.contains("null");
		let want = (!goes_on).then(|| (later.to_string(), both.to_string()));
		if named != want {
			wrong.push(format!("{what}: the later job is {named:?}, not {want:?}"));
		}
		home.batch_execute("rollback").await.unwrap();
	}
	assert!(wrong.is_empty(), "{wrong:#?}");
}

/// A superuser's session in another database of a data node.
async fn connect_to(host_port: &str, dbname: &str) -> Client {
	let (host, port) = host_port.rsplit_once(':').unwrap();
	let (client, conn) = tokio_postgres::Config::new()
		.host(host)
		.port(port.parse().unwrap())
		.user("postgres")
		.password("x")
		.dbname(dbname)
		.connect(tokio_postgres::NoTls)
		.await
		.unwrap();
	tokio::spawn(conn);
	client
}

/// Node ids and names (`lepis.node_history`, `plan::new_node`). A second database on node 2's
/// server is a node of its own: an add stopped after its row was written is the same node when run
/// again with its name; once that node was active and is removed, its name is never given again;
/// and a catalog from before the history gets it from the nodes it has, the next id above them.
async fn node_ids_and_names(b: &Bed, admin: &Admin, home: &Client) {
	let (h2, p2) = b.data[0].rsplit_once(':').unwrap();
	let p2: u16 = p2.parse().unwrap();
	let n2 = connect(&b.data[0], "postgres", "x").await;
	n2.batch_execute("drop database if exists lepis_extra")
		.await
		.unwrap();
	n2.batch_execute("create database lepis_extra")
		.await
		.unwrap();
	let add = |name: &str| json!({"op": "node.add", "name": name, "host": h2, "port": p2, "dbname": "lepis_extra", "sslmode": "disable"});
	let id_of = |name: &'static str| async move {
		let r = home
			.query_opt("select id, state from lepis.node where name = $1", &[&name])
			.await
			.unwrap();
		r.map(|r| (r.get::<_, i32>(0), r.get::<_, String>(1)))
	};
	// Stopped at its reference copy (held), after its row was written, and cancelled.
	home.batch_execute(
		"insert into lepis.hold (holder, reason, expires_at) values ('it-add', 'the test', now() + interval '10 minutes')",
	)
	.await
	.unwrap();
	let first = admin.start(add("n7")).await;
	let deadline = Instant::now() + Duration::from_secs(60);
	loop {
		let (_, j) = admin.call("GET", &format!("/v1/jobs/{first}"), None).await;
		if j["steps"]
			.as_array()
			.is_some_and(|s| s.iter().any(|s| s["detail"]["held"].is_string()))
		{
			break;
		}
		assert!(Instant::now() < deadline, "the add was never held: {j:#}");
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	let (code, c) = admin
		.call("POST", &format!("/v1/jobs/{first}/cancel"), None)
		.await;
	assert_eq!(code, 200, "{c}");
	assert_eq!(admin.wait(first).await["state"], "cancelled");
	home.batch_execute("delete from lepis.hold where holder = 'it-add'")
		.await
		.unwrap();
	let (stopped, state) = id_of("n7").await.expect("the stopped add's row");
	assert_eq!(state, "joining");
	// Run again with its name: the same node, its own id.
	let again = admin.start(add("n7")).await;
	let j = admin.wait(again).await;
	assert_eq!(j["state"], "done", "the add run again: {j:#}");
	assert_eq!(id_of("n7").await, Some((stopped, "active".to_string())));
	// Active, then removed: its name is never given to another node.
	let j = admin
		.wait(
			admin
				.start(json!({"op": "node.remove", "node": "n7"}))
				.await,
		)
		.await;
	assert_eq!(j["state"], "done", "{j:#}");
	let (code, e) = admin.call("POST", "/v1/plan", Some(&add("n7"))).await;
	assert_eq!(
		(code, e["error"]["kind"].as_str()),
		(409, Some("node_name_retired")),
		"{e}"
	);
	// A new node's id is above every id the cluster has had, a removed node's row gone too.
	let insert_id = |plan: &Value| {
		plan["steps"]
			.as_array()
			.unwrap()
			.iter()
			.find(|s| s["kind"] == "node.insert")
			.and_then(|s| s["args"]["id"].as_i64())
	};
	let highest: i32 = home
		.query_one("select max(id) from lepis.node", &[])
		.await
		.unwrap()
		.get(0);
	assert_eq!(highest, stopped, "n7 was the highest");
	// The same database again, under a new name. While n7's row is there, what n7 left in it is
	// known as this cluster's own.
	let (code, plan) = admin.call("POST", "/v1/plan", Some(&add("n8"))).await;
	assert_eq!(code, 200, "{plan}");
	assert_eq!(insert_id(&plan), Some(i64::from(stopped) + 1), "{plan:#}");
	// With the row gone nothing says whose those rows are: refused, planned or started, and not a
	// row is touched and no job begun.
	home.batch_execute(&format!(
		"delete from lepis.node where id = {stopped}; select lepis.bump()"
	))
	.await
	.unwrap();
	let extra = connect_to(&b.data[0], "lepis_extra").await;
	let state = async || {
		let left: i64 = (extra
			.query_one("select count(*) from oracle.countries", &[])
			.await)
			.unwrap()
			.get(0);
		let jobs: i64 = (home.query_one("select count(*) from lepis.job", &[]).await)
			.unwrap()
			.get(0);
		(left, jobs)
	};
	let before = state().await;
	assert!(before.0 > 0, "n7 left no rows, so this shows nothing");
	for path in ["/v1/plan", "/v1/jobs"] {
		let (code, e) = admin.call("POST", path, Some(&add("n8"))).await;
		assert_eq!(
			(code, e["error"]["kind"].as_str()),
			(409, Some("table_has_rows")),
			"{path}: {e}"
		);
	}
	assert_eq!(state().await, before, "(rows left there, jobs)");
	assert_eq!(id_of("n8").await, None, "a refused server has a row");
	// Emptied by hand, it is a server like any new one.
	drop(extra);
	n2.batch_execute("drop database lepis_extra with (force)")
		.await
		.unwrap();
	n2.batch_execute("create database lepis_extra")
		.await
		.unwrap();
	let (code, plan) = admin.call("POST", "/v1/plan", Some(&add("n8"))).await;
	assert_eq!(code, 200, "{plan}");
	assert_eq!(insert_id(&plan), Some(i64::from(stopped) + 1), "{plan:#}");
	// A catalog from before the history: its jobs schema made again, seeded from the nodes it has
	// (n7's row and name are gone with it: names removed before cannot be known).
	home.batch_execute(
		"drop table lepis.node_history; drop function lepis.node_remember() cascade",
	)
	.await
	.unwrap();
	home.batch_execute(lepis::ops::JOBS_SQL).await.unwrap();
	let (seeded, max): (i32, i32) = {
		let r = home
			.query_one(
				"select (select max(id) from lepis.node_history), (select max(id) from lepis.node)",
				&[],
			)
			.await
			.unwrap();
		(r.get(0), r.get(1))
	};
	assert_eq!(
		seeded, max,
		"the history was not seeded from the catalog's nodes"
	);
	let (code, plan) = admin.call("POST", "/v1/plan", Some(&add("n8"))).await;
	assert_eq!(code, 200, "{plan}");
	assert_eq!(insert_id(&plan), Some(i64::from(max) + 1), "{plan:#}");
	// Two adds planned before either wrote its row: the second takes the next id when it writes,
	// and its later steps follow. The history is locked here so the first waits at its write.
	for db in ["lepis_extra2", "lepis_extra3"] {
		n2.batch_execute(&format!("drop database if exists {db}"))
			.await
			.unwrap();
		n2.batch_execute(&format!("create database {db}"))
			.await
			.unwrap();
	}
	let at = |name: &str, db: &str| json!({"op": "node.add", "name": name, "host": h2, "port": p2, "dbname": db, "sslmode": "disable"});
	let locker = connect(&b.home, "postgres", "x").await;
	locker
		.batch_execute("begin; lock table lepis.node_history in share mode")
		.await
		.unwrap();
	let one = admin.start(at("n8", "lepis_extra2")).await;
	let deadline = Instant::now() + Duration::from_secs(60);
	loop {
		let (_, j) = admin.call("GET", &format!("/v1/jobs/{one}"), None).await;
		if j["steps"].as_array().is_some_and(|s| {
			s.iter()
				.any(|s| s["kind"] == "node.insert" && s["state"] == "running")
		}) {
			break;
		}
		assert!(
			Instant::now() < deadline,
			"n8's insert never started: {j:#}"
		);
		tokio::time::sleep(Duration::from_millis(50)).await;
	}
	// The same name while its add is running is refused.
	let (code, e) = admin
		.call("POST", "/v1/plan", Some(&at("n8", "lepis_extra2")))
		.await;
	assert_eq!(
		(code, e["error"]["kind"].as_str()),
		(409, Some("node_name_taken")),
		"{e}"
	);
	let two = admin.start(at("n9", "lepis_extra3")).await;
	let (_, j2) = admin.call("GET", &format!("/v1/jobs/{two}"), None).await;
	let planned = j2["steps"]
		.as_array()
		.unwrap()
		.iter()
		.find(|s| s["kind"] == "node.insert")
		.and_then(|s| s["args"]["id"].as_i64())
		.unwrap();
	locker.batch_execute("commit").await.unwrap();
	for id in [one, two] {
		let j = admin.wait(id).await;
		assert_eq!(j["state"], "done", "{j:#}");
	}
	let (i8, _) = id_of("n8").await.unwrap();
	let (i9, s9) = id_of("n9").await.unwrap();
	assert_eq!(i64::from(i8), planned, "both were planned with one id");
	assert_ne!(i8, i9, "two nodes with one id");
	assert_eq!(s9, "active", "n9's later steps did not follow its new id");
	for n in ["n8", "n9"] {
		let j = admin
			.wait(admin.start(json!({"op": "node.remove", "node": n})).await)
			.await;
		assert_eq!(j["state"], "done", "{j:#}");
	}
	eprintln!(
		"node ids and names: n7 stopped and run again as node {stopped}, its name refused once removed, the next id {}; n8 and n9 planned as {planned}, written as {i8} and {i9}",
		max + 1
	);
}

/// Every 200 ms, on every node: client statements running for over a second, what they wait on,
/// and what holds the lock they want. Printed once per statement, when first seen, so a stalled
/// write can be matched to its blocker (or shown to have none).
async fn sample_stalls(nodes: Vec<(NodeId, String)>, stop: Arc<AtomicBool>, t0: Instant) {
	let mut conns = Vec::new();
	for (id, a) in &nodes {
		conns.push((id.0, connect(a, "postgres", "x").await));
	}
	let mut seen = HashSet::new();
	while !stop.load(Ordering::Relaxed) {
		for (n, c) in &conns {
			let Ok(rows) = c
				.simple_query(
					"select a.pid, a.query_start::text, coalesce(a.wait_event_type, '-'), coalesce(a.wait_event, '-'), \
					round(extract(epoch from now() - a.query_start)::numeric, 1)::text, \
					left(regexp_replace(a.query, '[[:space:]]+', ' ', 'g'), 70), pg_blocking_pids(a.pid)::text, \
					coalesce((select string_agg(b.pid || ' ' || coalesce(b.application_name, '') || ' [' || b.state || '] ' \
						|| left(regexp_replace(b.query, '[[:space:]]+', ' ', 'g'), 90), ' | ') \
						from pg_stat_activity b where b.pid = any (pg_blocking_pids(a.pid))), '-') \
					from pg_stat_activity a where a.state = 'active' and a.pid <> pg_backend_pid() \
					and a.backend_type = 'client backend' and now() - a.query_start > interval '1 second' \
					and a.application_name not like 'snout-lepis%'",
				)
				.await
			else {
				continue;
			};
			for m in rows {
				if let SimpleQueryMessage::Row(r) = m {
					let key = (
						*n,
						r.get(0).unwrap_or("").to_string(),
						r.get(1).unwrap_or("").to_string(),
					);
					if seen.insert(key) {
						eprintln!(
							"STALL t={:.1}s node {n} pid {} waiting {}s on {}/{}: {} | blocked by {} = {}",
							t0.elapsed().as_secs_f64(),
							r.get(0).unwrap_or(""),
							r.get(4).unwrap_or(""),
							r.get(2).unwrap_or(""),
							r.get(3).unwrap_or(""),
							r.get(5).unwrap_or(""),
							r.get(6).unwrap_or(""),
							r.get(7).unwrap_or(""),
						);
					}
				}
			}
		}
		tokio::time::sleep(Duration::from_millis(200)).await;
	}
}

/// One transaction of the conversion test's, until it commits.
async fn commit(lepis: &str, client: &mut Option<Client>, statements: &[String]) {
	for _ in 0..2000 {
		if client.is_none() {
			*client = try_connect(lepis).await;
			if let Some(c) = client {
				// How a session prints and reads its dates is its own affair, not the capture log's.
				c.batch_execute("set datestyle = 'SQL, DMY'; set timezone = 'Asia/Kolkata'")
					.await
					.unwrap();
			}
		}
		let Some(c) = client.as_ref() else {
			tokio::time::sleep(Duration::from_millis(20)).await;
			continue;
		};
		let mut failed = None;
		for q in std::iter::once("begin")
			.chain(statements.iter().map(String::as_str))
			.chain(["commit"])
		{
			if let Err(e) = c.simple_query(q).await {
				failed = Some(e);
				break;
			}
		}
		let Some(e) = failed else {
			return;
		};
		let code = e.as_db_error().map(|d| d.code().code().to_string());
		assert_eq!(code.as_deref(), Some("40001"), "{statements:?}: {e:?}");
		c.simple_query("rollback").await.unwrap();
		tokio::time::sleep(Duration::from_millis(5)).await;
	}
	panic!("{statements:?} never committed");
}

/// What a conversion into chunks must get right beside the rows of the load above, while the
/// application writes: busy keys with many rows do not keep the cutover from coming (a round
/// copies the rows written, not the keys' own); every committed write arrives, those of transactions that
/// commit out of order too; a unique value handed from row to row arrives; a row others reference is
/// copied again; a key column's text does not depend on the writer's settings; and the table's own
/// trigger fires for the application's writes and never for Lepis's copying.
#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_conversion_under_a_busy_key_copies_what_was_written() {
	const ROWS: i64 = 40_000;
	let b = need_bed!();
	let nodes = node_ids(&b);
	for (_, a) in &nodes {
		connect(a, "postgres", "x")
			.await
			.batch_execute(
				"drop schema if exists convx cascade; create schema convx; grant usage on schema convx to lepis_app;
				create function convx.note() returns trigger language plpgsql as $f$ begin
					if to_regclass('convx.seen') is not null then insert into convx.seen (ref) values (new.ref); end if;
					return null; end $f$",
			)
			.await
			.unwrap();
	}
	let home = connect(&b.home, "postgres", "x").await;
	home.batch_execute(&format!(
		"create table convx.seen (n bigserial primary key, ref text not null);
		create table convx.orders (acct bigint not null, ref text not null, at timestamptz not null, slot bigint, parent text,
			n int not null default 0, primary key (acct, ref, at), unique (acct, slot),
			foreign key (acct, parent, at) references convx.orders (acct, ref, at));
		insert into convx.orders select 1 + g % 16, 'o''' || g, '2026-02-01 03:04:05+00', g, case when g > 16 then 'o''' || (g - 16) end
			from generate_series(1, {ROWS}) g;
		create trigger note after insert or update on convx.orders for each row execute function convx.note();
		grant select, insert, update, delete on convx.orders, convx.seen to lepis_app;
		grant usage on all sequences in schema convx to lepis_app; analyze convx.orders;"
	))
	.await
	.unwrap();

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
	admin
		.op(json!({"op": "keyspace.create", "name": "convx", "key_type": "bigint", "seed": 77, "ranges": 2, "nodes": [1, 2]}))
		.await;

	// Six sessions that count up rows of every key, and two that hand a slot between two rows.
	let stop = Arc::new(AtomicBool::new(false));
	let writes = Arc::new(AtomicI64::new(0));
	let mut workers = Vec::new();
	for w in 0..8i64 {
		let (lepis, stop, writes) = (lepis.clone(), stop.clone(), writes.clone());
		workers.push(tokio::spawn(async move {
			let mut client = None;
			let mut rng = Rng(0x517c_c1b7 + w as u64 * 7919);
			let mut turn = 0;
			while !stop.load(Ordering::Relaxed) {
				turn += 1;
				let count_up = |g: i64, slot: &str| {
					format!(
						"update convx.orders set n = n + 1{slot} where acct = {} and ref = 'o''{g}'",
						1 + g % 16
					)
				};
				let statements = if w < 6 {
					vec![count_up(
						100 + (rng.next() % (ROWS as u64 - 100)) as i64,
						"",
					)]
				} else {
					// Rows 10 and 26 (or 11 and 27) have one slot between them.
					let (a, b) = (w + 4, w + 20);
					let (from, to) = if turn % 2 == 1 { (a, b) } else { (b, a) };
					vec![
						count_up(from, ", slot = null"),
						count_up(to, &format!(", slot = {}", 1_000_000 + w)),
					]
				};
				commit(&lepis, &mut client, &statements).await;
				writes.fetch_add(statements.len() as i64, Ordering::Relaxed);
			}
		}));
	}
	tokio::time::sleep(Duration::from_secs(1)).await;
	let begun = Instant::now();
	admin
		.op(json!({"op": "table.distribute", "table": "convx.orders", "column": "acct", "keyspace": "convx", "chunks": 16}))
		.await;
	let took = begun.elapsed();
	stop.store(true, Ordering::Relaxed);
	for w in workers {
		w.await.unwrap();
	}
	admin.op(json!({"op": "verify", "keyspace": "convx"})).await;

	let writes = writes.load(Ordering::Relaxed);
	let mut on = Vec::new();
	let (mut rows, mut counted, mut handed) = (0i64, 0i64, 0i64);
	for (_, a) in &nodes {
		let c = connect(a, "postgres", "x").await;
		if c.query_one("select to_regclass('convx.orders') is null", &[])
			.await
			.unwrap()
			.get(0)
		{
			continue;
		}
		let r = c
			.query_one(
				"select count(*), coalesce(sum(n), 0)::bigint, count(*) filter (where slot >= 1000000) from convx.orders",
				&[],
			)
			.await
			.unwrap();
		on.push(r.get::<_, i64>(0));
		rows += r.get::<_, i64>(0);
		counted += r.get::<_, i64>(1);
		handed += r.get::<_, i64>(2);
	}
	let fired = home
		.query_one("select count(*) from convx.seen", &[])
		.await
		.unwrap()
		.get::<_, i64>(0);
	eprintln!(
		"conversion of {ROWS} rows of 16 keys in {:.1}s under {writes} writes; the table's trigger fired {fired} times at the home; rows by node {on:?}",
		took.as_secs_f64()
	);
	assert_eq!((rows, counted, handed), (ROWS, writes, 2));
	assert!(on.iter().filter(|n| **n > 0).count() == 2, "{on:?}");
	assert!(fired > 0 && fired <= writes, "{fired} of {writes}");
	assert!(took < Duration::from_secs(60), "{took:?}");
}
