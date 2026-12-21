//! L8's PHYSICAL move (Phase 6) against a real primary and a real streaming standby of it, under a
//! write load through Lepis: `node.attach` joins the standby, `range.split` moves half the
//! keyspace onto it by promoting it, and afterwards no row is lost, duplicated or left on a node
//! that does not own it. Then the promoted node is an ordinary node: a merge moves its range back
//! with the logical path.
//!
//! How the standby was made is not under test (in the Cloud it is a pgBackRest restore from S3,
//! `packages/snoutpod`); here it is `pg_basebackup -R`. Needs `LEPIS_PHYS_PRIMARY` and
//! `LEPIS_PHYS_STANDBY` (`scripts/it-physical.sh`), and skips without them.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use lepis::config::Config;
use lepis::hash::KeyType;
use lepis::server::{self, App};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

const TOKEN: &str = "a-physical-admin-token-for-tests";
const SEED: u64 = 4242;
const SEED_ROWS: i64 = 20_000;
const WORKERS: usize = 4;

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

	async fn op(&self, op: Value) -> Value {
		let (status, plan) = self.call("POST", "/v1/plan", Some(&op)).await;
		assert_eq!(status, 200, "plan {op}: {plan}");
		let (status, v) = self.call("POST", "/v1/jobs", Some(&op)).await;
		assert_eq!(status, 201, "run {op}: {v}");
		let id = v["job"].as_i64().unwrap();
		let deadline = Instant::now() + Duration::from_secs(300);
		loop {
			let (_, j) = self.call("GET", &format!("/v1/jobs/{id}"), None).await;
			match j["state"].as_str() {
				Some("done") => return j,
				Some("failed" | "cancelled") => panic!("{op} did not finish: {j:#}"),
				_ if Instant::now() > deadline => panic!("job {id} did not finish: {j}"),
				_ => tokio::time::sleep(Duration::from_millis(200)).await,
			}
		}
	}

	async fn status(&self) -> Value {
		let (s, v) = self.call("GET", "/v1/status", None).await;
		assert_eq!(s, 200, "{v}");
		v
	}
}

/// (lo, hi, node) of the keyspace's ranges.
fn ranges(status: &Value, keyspace: &str) -> Vec<(i64, i64, i64)> {
	let ks = status["keyspaces"]
		.as_array()
		.unwrap()
		.iter()
		.find(|k| k["name"] == keyspace)
		.unwrap_or_else(|| panic!("no keyspace {keyspace} in {status}"));
	ks["ranges"]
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
		.collect()
}

#[derive(Default)]
struct Stats {
	inserted: Vec<(i64, i64)>,
	errors: BTreeMap<String, usize>,
}

/// Inserts through Lepis until stopped, retrying what a cutover refuses; an insert that meets
/// its own key on a retry had landed the first time.
async fn load(
	lepis: String,
	w: u64,
	stop: Arc<AtomicBool>,
	next: Arc<AtomicI64>,
	stats: Arc<Mutex<Stats>>,
) {
	let mut x = 0x9e37_79b9_7f4a_7c15u64 ^ (w + 1).wrapping_mul(0x2545_f491_4f6c_dd1d);
	let mut client = connect(&lepis, "phys_app", "app-pw").await;
	while !stop.load(Ordering::Relaxed) {
		x ^= x << 13;
		x ^= x >> 7;
		x ^= x << 17;
		let acct = (x % 1000) as i64 + 1;
		let id = next.fetch_add(1, Ordering::Relaxed);
		let sql =
			format!("insert into physx.ledger (acct, id, note) values ({acct}, {id}, 'w{w}')");
		let mut attempt = 0;
		loop {
			attempt += 1;
			assert!(attempt < 2000, "{sql} never landed");
			if client.is_none() {
				client = connect(&lepis, "phys_app", "app-pw").await;
				if client.is_none() {
					tokio::time::sleep(Duration::from_millis(20)).await;
					continue;
				}
			}
			match client.as_ref().unwrap().simple_query(&sql).await {
				Ok(_) => break,
				Err(e) => {
					let code = e.as_db_error().map(|d| d.code().code().to_string());
					if attempt > 1 && code.as_deref() == Some("23505") {
						break;
					}
					*stats
						.lock()
						.unwrap()
						.errors
						.entry(code.unwrap_or_else(|| "session".into()))
						.or_default() += 1;
					client = None;
					tokio::time::sleep(Duration::from_millis(5)).await;
				}
			}
		}
		stats.lock().unwrap().inserted.push((acct, id));
	}
}

async fn later_rows(c: &Client) -> Vec<(i64, i64)> {
	c.query("select acct, id from physx.later", &[])
		.await
		.unwrap()
		.iter()
		.map(|r| (r.get::<_, i64>(0), r.get::<_, i64>(1)))
		.collect()
}

async fn rows(c: &Client) -> Vec<(i64, i64)> {
	c.query("select acct, id from physx.ledger", &[])
		.await
		.unwrap()
		.iter()
		.map(|r| (r.get::<_, i64>(0), r.get::<_, i64>(1)))
		.collect()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn a_standby_takes_half_a_keyspace_by_promotion() {
	let (Some(primary), Some(standby)) = (env("LEPIS_PHYS_PRIMARY"), env("LEPIS_PHYS_STANDBY"))
	else {
		eprintln!("LEPIS_PHYS_PRIMARY / LEPIS_PHYS_STANDBY not set; skipped");
		return;
	};
	let home = admin_of(&primary).await;
	let (phost, pport) = primary.rsplit_once(':').unwrap();
	home.batch_execute(&format!(
		"drop schema if exists physx cascade; drop schema if exists lepis cascade; drop schema if exists lepis_move cascade;
		do $$ begin
			if not exists (select from pg_roles where rolname = 'phys_app') then
				create role phys_app login password 'app-pw';
			end if;
			if not exists (select from pg_roles where rolname = 'snout_pheme') then
				create role snout_pheme login;
			end if;
		end $$;
		create schema physx;
		create table physx.ledger (acct bigint not null, id bigint not null, note text, primary key (acct, id));
		create table physx.plans (id int primary key, name text not null);
		create table physx.notes (acct bigint not null, id bigint not null, body text, primary key (acct, id));
		insert into physx.notes select (g % 500) + 1, g, 'n' from generate_series(1, 2000) g;
		create table physx.later (acct bigint not null, id bigint not null, primary key (acct, id));
		insert into physx.later select (g % 500) + 1, g from generate_series(1, 1500) g;
		insert into physx.plans values (1, 'free'), (2, 'pro');
		grant usage on schema physx to phys_app;
		grant select, insert, update, delete on all tables in schema physx to phys_app;
		insert into physx.ledger select (g % 500) + 1, g, 'seed' from generate_series(1, {SEED_ROWS}) g;
		{catalog}
		insert into lepis.node (id, name, host, port, dbname, sslmode, kind, state)
			values (1, 'n1', '{phost}', {pport}, 'postgres', 'disable', 'home', 'active');
		insert into lepis.relation values ('physx', 'plans', 'global', null, null);
		select lepis.bump();",
		catalog = lepis::catalog::CATALOG_SQL,
	))
	.await
	.expect("setup");
	// The standby has the setup before anything reads it there.
	let sb = admin_of(&standby).await;
	assert_eq!(
		one(&sb, "select pg_is_in_recovery()").await,
		"t",
		"{standby} is not a standby"
	);
	let deadline = Instant::now() + Duration::from_secs(60);
	while one(
		&sb,
		"select count(*) from pg_namespace where nspname = 'lepis'",
	)
	.await != "1"
		|| one(
			&sb,
			"select coalesce((select count(*) from physx.ledger), 0)",
		)
		.await != SEED_ROWS.to_string()
	{
		assert!(
			Instant::now() < deadline,
			"the standby did not replay the setup"
		);
		tokio::time::sleep(Duration::from_millis(200)).await;
	}
	// Pheme's slots (17 and later): `cdc_pheme_it` with failover on, synced to the standby as the
	// copy's, and `cdc_pheme_kept`, one the standby made of its own. After the promotion the first
	// is the target's own, made fresh; the second is kept as it was.
	let slots = one(
		&home,
		"select current_setting('server_version_num')::int >= 170000",
	)
	.await == "t";
	if slots {
		// Each slot in a transaction of its own: none may follow a write.
		for sql in [
			"drop publication if exists lepis_it_pheme; create publication lepis_it_pheme",
			"select pg_create_logical_replication_slot('cdc_pheme_it', 'pgoutput', false, false, true)",
			"select pg_create_logical_replication_slot('cdc_pheme_kept', 'pgoutput')",
		] {
			home.batch_execute(sql)
				.await
				.expect("the primary's pheme slots");
		}
		// The standby's own starts once the primary logs a snapshot it can start from.
		let made = {
			let standby = standby.clone();
			tokio::spawn(async move {
				admin_of(&standby)
					.await
					.batch_execute(
						"select pg_create_logical_replication_slot('cdc_pheme_kept', 'pgoutput')",
					)
					.await
			})
		};
		let deadline = Instant::now() + Duration::from_secs(60);
		while !made.is_finished() {
			assert!(
				Instant::now() < deadline,
				"the standby made no slot of its own"
			);
			home.batch_execute("select pg_log_standby_snapshot()")
				.await
				.unwrap();
			tokio::time::sleep(Duration::from_millis(200)).await;
		}
		made.await.unwrap().expect("a slot of the standby's own");
		// The synced one: the primary's slot moved past where the standby's would start, then synced.
		loop {
			assert!(
				Instant::now() < deadline,
				"cdc_pheme_it never synced to the standby"
			);
			home.batch_execute(
				"select pg_replication_slot_advance('cdc_pheme_it', pg_current_wal_lsn()); select pg_log_standby_snapshot()",
			)
			.await
			.unwrap();
			tokio::time::sleep(Duration::from_millis(500)).await;
			let _ = sb.batch_execute("select pg_sync_replication_slots()").await;
			if one(
				&sb,
				"select coalesce((select synced and not temporary from pg_replication_slots where slot_name = 'cdc_pheme_it'), false)",
			)
			.await == "t"
			{
				break;
			}
		}
		assert_eq!(
			one(
				&sb,
				"select synced from pg_replication_slots where slot_name = 'cdc_pheme_kept'"
			)
			.await,
			"f"
		);
	}

	let config: HashMap<String, String> = [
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
		.op(json!({"op": "keyspace.create", "name": "acct", "key_type": "bigint", "seed": SEED, "ranges": 2, "nodes": [1]}))
		.await;
	// Chunked tables by default, as a cluster makes them; heap tables with LEPIS_PHYS_HEAP set.
	let heap = env("LEPIS_PHYS_HEAP").is_some();
	admin
		.op(
			json!({"op": "table.distribute", "table": "physx.ledger", "column": "acct", "keyspace": "acct", "heap": heap}),
		)
		.await;

	// A standby of a node it is not attached as is refused, and so is a name already taken.
	let (sh, sp) = standby.rsplit_once(':').unwrap();
	let attach = json!({"op": "node.attach", "name": "n2", "host": sh, "port": sp.parse::<u16>().unwrap(),
		"dbname": "postgres", "sslmode": "disable", "standby_of": 1});
	let (code, e) = admin
		.call("POST", "/v1/plan", Some(&json!({"op": "node.attach", "name": "n1", "host": sh, "port": 5432, "sslmode": "disable", "standby_of": 1})))
		.await;
	assert_eq!(
		(code, e["error"]["kind"].as_str()),
		(409, Some("node_name_taken")),
		"{e}"
	);
	let (code, e) = admin
		.call("POST", "/v1/plan", Some(&json!({"op": "node.attach", "name": "n9", "host": phost, "port": pport.parse::<u16>().unwrap(), "sslmode": "disable", "standby_of": 1})))
		.await;
	assert_eq!(code, 409, "the primary itself is not a standby: {e}");
	assert!(
		e["error"]["message"]
			.as_str()
			.unwrap()
			.contains("not in recovery"),
		"{e}"
	);

	// The load, through Lepis, for the rest of the test.
	let stop = Arc::new(AtomicBool::new(false));
	let next = Arc::new(AtomicI64::new(1_000_000));
	let stats = Arc::new(Mutex::new(Stats::default()));
	let mut workers = Vec::new();
	for w in 0..WORKERS {
		workers.push(tokio::spawn(load(
			lepis.clone(),
			w as u64,
			stop.clone(),
			next.clone(),
			stats.clone(),
		)));
	}
	tokio::time::sleep(Duration::from_secs(2)).await;

	let j = admin.op(attach.clone()).await;
	assert_eq!(
		j["steps"][0]["detail"]["attached"]["wal_receiver"], "streaming",
		"{j:#}"
	);
	let st = admin.status().await;
	let n2 = st["nodes"]
		.as_array()
		.unwrap()
		.iter()
		.find(|n| n["name"] == "n2")
		.unwrap();
	assert_eq!(n2["state"], "joining", "{st}");

	// While it is a joining standby, a table distributed into the keyspace, a verify and a cleanup
	// pass it by: it is read-only, and has the fence and the rows by replay. Each of these failed
	// the job with 25006 until 0.1.6 (found live on 2026-10-11, the dashboard's "spread a table").
	let j = admin
		.op(
			json!({"op": "table.distribute", "table": "physx.notes", "column": "acct", "keyspace": "acct", "heap": heap}),
		)
		.await;
	if heap {
		let fences = j["steps"]
			.as_array()
			.unwrap()
			.iter()
			.find(|s| s["kind"] == "fences")
			.unwrap();
		assert_eq!(fences["detail"]["standbys_passed"], json!([2]), "{j:#}");
	}
	admin.op(json!({"op": "verify", "keyspace": "acct"})).await;
	admin.op(json!({"op": "cleanup"})).await;
	assert_eq!(one(&home, "select count(*) from physx.notes").await, "2000");

	// The upper range moves to the standby, which is promoted to take it.
	let r = ranges(&st, "acct");
	let upper = *r.iter().max_by_key(|x| x.0).unwrap();
	let j = admin
		.op(
			json!({"op": "range.move", "keyspace": "acct", "range": upper.0.to_string(), "to": "n2"}),
		)
		.await;
	let step = j["steps"]
		.as_array()
		.unwrap()
		.iter()
		.find(|s| s["kind"] == "transfer")
		.unwrap();
	let d = &step["detail"];
	assert_eq!(d["strategy"], "physical", "{j:#}");
	assert_eq!(d["phase"], "cleaned", "{j:#}");
	for v in d["verify"].as_array().unwrap() {
		assert_eq!(v["equal"], true, "{v}");
		assert_ne!(v["source_rows"], "0", "verify compared nothing: {v}");
	}
	eprintln!("physical cutover: {}", d["cutover"]);
	eprintln!("cleanup: {}", d["cleanup"]);
	assert_eq!(
		one(&sb, "select pg_is_in_recovery()").await,
		"f",
		"the standby was not promoted"
	);

	tokio::time::sleep(Duration::from_secs(2)).await;
	stop.store(true, Ordering::Relaxed);
	for w in workers {
		w.await.unwrap();
	}
	let stats = std::mem::take(&mut *stats.lock().unwrap());
	eprintln!(
		"{} inserts through Lepis, refusals retried: {:?}",
		stats.inserted.len(),
		stats.errors
	);

	// Catalog: n2 is active, owns the upper range, is no longer labelled a standby.
	let st = admin.status().await;
	assert!(ranges(&st, "acct").contains(&(upper.0, upper.1, 2)), "{st}");
	let n2 = st["nodes"]
		.as_array()
		.unwrap()
		.iter()
		.find(|n| n["name"] == "n2")
		.unwrap();
	assert_eq!(n2["state"], "active", "{st}");
	assert_eq!(
		one(
			&home,
			"select coalesce(labels->>'standby_of', 'none') from lepis.node where id = 2"
		)
		.await,
		"none"
	);

	// Every row exactly once, each on its owner; nothing left on a node that does not own it.
	let owner = |acct: i64| {
		let h = KeyType::Int8
			.hash_text_value(&acct.to_string(), SEED)
			.unwrap();
		if (upper.0..=upper.1).contains(&h) {
			2
		} else {
			1
		}
	};
	let on1 = rows(&home).await;
	let on2 = rows(&sb).await;
	assert!(
		on1.iter().all(|(a, _)| owner(*a) == 1),
		"node 1 holds rows it does not own"
	);
	assert!(
		on2.iter().all(|(a, _)| owner(*a) == 2),
		"node 2 holds rows it does not own"
	);
	assert!(!on2.is_empty() && !on1.is_empty());
	let all: BTreeSet<(i64, i64)> = on1.iter().chain(on2.iter()).copied().collect();
	assert_eq!(all.len(), on1.len() + on2.len(), "a row is on both nodes");
	let mut want: BTreeSet<(i64, i64)> = (1..=SEED_ROWS).map(|g| ((g % 500) + 1, g)).collect();
	want.extend(stats.inserted.iter().copied());
	let lost: Vec<_> = want.difference(&all).take(5).collect();
	assert!(
		lost.is_empty(),
		"{} committed rows are missing, e.g. {lost:?}",
		want.difference(&all).count()
	);

	// Cleanup dropped what each side gave up.
	let retired = "select count(*) from pg_class where relname like 'lepis_retired_%'";
	assert_eq!(one(&home, retired).await, "0");
	assert_eq!(one(&sb, retired).await, "0");

	// It was a clone of node 1, and says so once promoted; a table global until now, which the clone
	// brought here whole, is distributed onto it from the home's rows alone: the clone's copy emptied,
	// every row once, each on its owner (failed with 23514 or TableHasRows until 2026-12-14).
	assert_eq!(
		one(
			&home,
			"select coalesce(labels->>'cloned_from', 'none') from lepis.node where id = 2"
		)
		.await,
		"1"
	);
	assert_eq!(
		one(&sb, "select count(*) from physx.later").await,
		"1500",
		"the clone's copy"
	);
	// A node promoted before the label was kept is known by its system identifier: the label goes, so
	// that is what this distribute finds it by.
	home.batch_execute(
		"update lepis.node set labels = labels - 'cloned_from' where id = 2; select lepis.bump()",
	)
	.await
	.unwrap();
	admin
		.op(json!({"op": "table.distribute", "table": "physx.later", "column": "acct", "keyspace": "acct", "heap": heap}))
		.await;
	let (l1, l2) = (later_rows(&home).await, later_rows(&sb).await);
	assert!(
		l1.iter().all(|(a, _)| owner(*a) == 1),
		"node 1 holds rows of physx.later it does not own"
	);
	assert!(
		l2.iter().all(|(a, _)| owner(*a) == 2),
		"node 2 holds rows of physx.later it does not own"
	);
	assert_eq!(
		l1.len() + l2.len(),
		1500,
		"physx.later: {} + {}",
		l1.len(),
		l2.len()
	);

	// The promoted node: its copy of the global table and of Lepis's catalog are gone, its
	// fence refuses a key it does not own, and the old owner's fence refuses the moved keys.
	assert_eq!(one(&sb, "select count(*) from physx.plans").await, "0");
	assert_eq!(one(&home, "select count(*) from physx.plans").await, "2");
	// Of schema lepis only lepis.marker and lepis.origin are left (the copy's subscriptions'
	// origins), the markers with the rows of the move's markers that n2 wrote at its promotion
	// (and the home has the same, for the rows that left it).
	assert_eq!(
		one(
			&sb,
			"select coalesce(string_agg(c.relname, ',' order by c.relname), '') from pg_class c \
			join pg_namespace n on n.oid = c.relnamespace where n.nspname in ('lepis', 'lepis_settling') \
			and c.relkind in ('r', 'v', 'S')"
		)
		.await,
		"marker,origin"
	);
	// The settle made schema lepis again: snout_pheme reads both tables there, as before.
	assert_eq!(
		one(
			&sb,
			"select has_schema_privilege('snout_pheme', 'lepis', 'usage') \
			and has_table_privilege('snout_pheme', 'lepis.marker', 'select') \
			and has_table_privilege('snout_pheme', 'lepis.origin', 'select') \
			and not has_table_privilege('snout_pheme', 'lepis.marker', 'insert')"
		)
		.await,
		"t",
		"snout_pheme lost its grants on the promoted node"
	);
	let marked = "select coalesce(string_agg(chunk || ':' || from_node || '>' || to_node || '@' || epoch, ',' order by chunk), '') \
		from lepis.marker where prefix = 'lepis.move' and to_node = 'n2'";
	let on_n2 = one(&sb, marked).await;
	assert!(
		on_n2.contains("acct#r"),
		"no move marker row on n2: {on_n2:?}"
	);
	assert_eq!(
		one(&home, marked).await,
		on_n2,
		"the two sides' marker rows differ"
	);
	assert_eq!(
		one(
			&sb,
			"select count(*) from pg_class c, aclexplode(coalesce(c.relacl, acldefault('r', c.relowner))) a \
			where c.oid = 'lepis.marker'::regclass and a.grantee = 0"
		)
		.await,
		"0",
		"PUBLIC may touch lepis.marker"
	);
	if slots {
		// The promotion's switch point: where the target's own history starts.
		let switch = one(
			&sb,
			"select split_part(pg_read_file('pg_wal/' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8) || '.history'), E'\\t', 2)",
		)
		.await;
		assert!(switch.contains('/'), "no switch point: {switch:?}");
		// The synced slot was replaced by a fresh one of the same name: unsynced, failover on, after
		// the promotion, and its stream holds the cutover marker.
		assert_eq!(
			one(
				&sb,
				&format!(
					"select synced::text || ',' || failover::text || ',' || (restart_lsn >= '{switch}')::text \
					|| ',' || (confirmed_flush_lsn >= '{switch}')::text from pg_replication_slots where slot_name = 'cdc_pheme_it'"
				)
			)
			.await,
			"false,true,true,true",
			"the target's cdc_pheme_it is not a fresh slot after its promotion at {switch}"
		);
		// Its copy's synchronized_standby_slots (a slot it has not) would hold every logical
		// reader: cleared at the promotion.
		assert_eq!(
			one(&sb, "select current_setting('synchronized_standby_slots')").await,
			"",
			"the target kept its copy's synchronized_standby_slots"
		);
		let marker = one(
			&sb,
			"select count(*) from pg_logical_slot_peek_binary_changes('cdc_pheme_it', null, null, \
			'proto_version', '1', 'publication_names', 'lepis_it_pheme', 'messages', 'true') \
			where get_byte(data, 0) = 77 and position('lepis.move'::bytea in data) > 0",
		)
		.await;
		assert_ne!(
			marker, "0",
			"the target's stream does not hold the cutover marker"
		);
		// The standby's own was kept: unsynced, where it was before the promotion.
		assert_eq!(
			one(
				&sb,
				&format!(
					"select synced::text || ',' || (confirmed_flush_lsn < '{switch}')::text \
					from pg_replication_slots where slot_name = 'cdc_pheme_kept'"
				)
			)
			.await,
			"false,true",
			"the target's own unsynced slot was not kept"
		);
		// Nothing reads them: dropped, so they hold no WAL for the rest.
		for c in [&sb, &home] {
			c.batch_execute(
				"select pg_drop_replication_slot(slot_name) from pg_replication_slots where slot_name like 'cdc\\_pheme\\_%'",
			)
			.await
			.unwrap();
		}
	}
	let moved = (1..10_000).find(|a| owner(*a) == 2).unwrap();
	let kept = (1..10_000).find(|a| owner(*a) == 1).unwrap();
	let e = home
		.simple_query(&format!(
			"insert into physx.ledger values ({moved}, -1, 'direct')"
		))
		.await
		.unwrap_err();
	assert_eq!(e.as_db_error().unwrap().code().code(), "23514", "{e}");
	let e = sb
		.simple_query(&format!(
			"insert into physx.ledger values ({kept}, -1, 'direct')"
		))
		.await
		.unwrap_err();
	assert_eq!(e.as_db_error().unwrap().code().code(), "23514", "{e}");

	// Its replica takes its place (L16-L17): a cascading standby made of the standby before the
	// split, which followed it onto its new timeline when it was promoted. The node answers, so
	// Lepis fences it itself (read-only, sessions ended, the replica caught up), promotes the
	// replica and points node 2's row at it. Rows written to node 2 just before are on it.
	let _node2 = match env("LEPIS_PHYS_REPLICA") {
		None => {
			eprintln!("LEPIS_PHYS_REPLICA not set; the failover is skipped");
			sb
		}
		Some(replica) => {
			let rep = admin_of(&replica).await;
			assert_eq!(one(&rep, "select pg_is_in_recovery()").await, "t");
			let (rh, rp) = replica.rsplit_once(':').unwrap();
			// It keeps the node's name (a change stream goes on reading it as node n2), and says the
			// server that holds it now as `pod`. An older router read a kept name as a failover already
			// cut and skipped the fence and the promotion; the fence's detail below is what says it did not.
			let failover = json!({"op": "node.failover", "node": 2, "name": "n2", "pod": "n2r", "host": rh,
				"port": rp.parse::<u16>().unwrap(), "dbname": "postgres", "sslmode": "disable"});
			let (code, e) = admin
				.call(
					"POST",
					"/v1/plan",
					Some(
						&json!({"op": "node.failover", "node": 1, "name": "n2r", "host": rh,
					"port": rp.parse::<u16>().unwrap(), "dbname": "postgres", "sslmode": "disable"}),
					),
				)
				.await;
			assert_eq!(
				(code, e["error"]["kind"].as_str()),
				(409, Some("home_node")),
				"{e}"
			);
			let (code, e) = admin
				.call(
					"POST",
					"/v1/plan",
					Some(
						&json!({"op": "node.failover", "node": 2, "name": "n9", "host": phost,
					"port": pport.parse::<u16>().unwrap(), "dbname": "postgres", "sslmode": "disable"}),
					),
				)
				.await;
			assert_eq!(code, 409, "the home is not node 2's replica: {e}");
			let app_conn = connect(&lepis, "phys_app", "app-pw")
				.await
				.expect("phys_app through lepis");
			for id in 0..20 {
				app_conn
					.simple_query(&format!(
						"insert into physx.ledger (acct, id, note) values ({moved}, {}, 'before failover')",
						-1000 - id
					))
					.await
					.expect("insert before the failover");
			}
			let before: BTreeSet<(i64, i64)> = rows(&sb).await.into_iter().collect();
			let j = admin.op(failover).await;
			let d = &j["steps"][0]["detail"];
			assert_eq!(d["phase"], "cut", "{j:#}");
			assert_eq!(d["fence"]["how"], "made read-only by lepis", "{j:#}");
			eprintln!("failover: {d}");
			assert_eq!(
				one(&rep, "select pg_is_in_recovery()").await,
				"f",
				"the replica was not promoted"
			);
			assert_eq!(
				one(&rep, "select current_setting('synchronous_standby_names')").await,
				""
			);
			let st = admin.status().await;
			let n2 = st["nodes"]
				.as_array()
				.unwrap()
				.iter()
				.find(|n| n["id"] == 2)
				.unwrap();
			assert_eq!(
				(n2["name"].as_str(), n2["state"].as_str()),
				(Some("n2"), Some("active")),
				"{st}"
			);
			assert_eq!(
				(
					n2["labels"]["pod"].as_str(),
					n2["labels"]["failed_over_from"].as_str()
				),
				(Some("n2r"), Some("n2")),
				"{st}"
			);
			assert!(
				st["features"]
					.as_array()
					.unwrap()
					.iter()
					.any(|f| f == "node_pod"),
				"{st}"
			);
			assert!(ranges(&st, "acct").contains(&(upper.0, upper.1, 2)), "{st}");
			// Every row node 2 had is on its replica, and nothing else.
			let after: BTreeSet<(i64, i64)> = rows(&rep).await.into_iter().collect();
			assert_eq!(after, before, "the replica's rows differ from the node's");
			assert!(
				before
					.iter()
					.filter(|(a, i)| *a == moved && *i <= -1000)
					.count() == 20
			);
			// The router's sessions dial the new address: a write to a moved key lands on the
			// replica, through the same client connection as before.
			app_conn
				.simple_query(&format!(
					"insert into physx.ledger (acct, id, note) values ({moved}, -2000, 'after failover')"
				))
				.await
				.expect("insert after the failover");
			assert_eq!(
				one(
					&rep,
					&format!(
						"select count(*) from physx.ledger where acct = {moved} and id = -2000"
					)
				)
				.await,
				"1"
			);
			// The old node is read-only: nothing can write there any more (the fence ended the
			// sessions it had, this test's among them, so a new one asks).
			let old = admin_of(&standby).await;
			let e = old
				.simple_query(&format!(
					"insert into physx.ledger values ({moved}, -3000, 'old node')"
				))
				.await
				.unwrap_err();
			assert_eq!(e.as_db_error().unwrap().code().code(), "25006", "{e}");
			admin.op(json!({"op": "verify", "keyspace": "acct"})).await;
			rep
		}
	};

	// The promoted node is an ordinary node now: the range comes back by the logical path.
	let lower = *ranges(&st, "acct").iter().min_by_key(|x| x.0).unwrap();
	let j = admin
		.op(json!({"op": "range.merge", "keyspace": "acct", "a": lower.0.to_string(), "b": upper.0.to_string()}))
		.await;
	let step = j["steps"]
		.as_array()
		.unwrap()
		.iter()
		.find(|s| s["kind"] == "transfer")
		.unwrap();
	assert_eq!(step["detail"]["strategy"], "logical", "{j:#}");
	let st = admin.status().await;
	assert_eq!(ranges(&st, "acct"), vec![(i64::MIN, i64::MAX, 1)], "{st}");
	admin.op(json!({"op": "verify", "keyspace": "acct"})).await;

	// And a cluster restore point lands on every node, with the LSN each one wrote it at.
	let j = admin
		.op(json!({"op": "restore_point", "name": "phys-test"}))
		.await;
	let lsns = &j["steps"][0]["detail"]["lsns"];
	assert!(
		lsns["1"]["lsn"].as_str().is_some_and(|s| s.contains('/')),
		"{j:#}"
	);
	assert!(
		lsns["2"]["lsn"].as_str().is_some_and(|s| s.contains('/')),
		"{j:#}"
	);
	assert_eq!(
		one(
			&home,
			"select count(*) from lepis.restore_point where name = 'phys-test'"
		)
		.await,
		"1"
	);
	let (code, e) = admin
		.call(
			"POST",
			"/v1/plan",
			Some(&json!({"op": "restore_point", "name": "Not Valid"})),
		)
		.await;
	assert_eq!(code, 400, "{e}");
}
