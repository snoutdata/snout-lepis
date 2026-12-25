//! A project's primary and its standby, a guard beside each and a witness, and clients behind the
//! routers that follow the pair (`LEPIS_HOMES`): the pass-through (`LEPIS_CATALOG=off`, a project
//! without added servers) and the routed one (`route`, a cluster's copy). What the clients are told
//! while the primary changes, in four ways (`LEPIS_GH_HOW`, a fresh pair each):
//!
//!   switch    a planned switch, asked of the witness
//!   killed    the primary's server and its guard die
//!   cut       the primary loses its standby and the witness, and the clients still reach it: it
//!             fences itself and goes on running
//!   silent    the primary's server loses its network: nobody hears from it again, not even that its
//!             connections are closed (the script takes it off when this test says `SILENT_WORD`)
//!
//! On each router: a session at rest with a temp table and one whose commit waits for the standby (the
//! server can finish neither once it is fenced: dropping the temp table waits for a standby too), and
//! writers that connect again whenever their session ends, pooled on the routed one (`gh_app`; a temp
//! table needs a session of its own there, `gh_own`). Each session ends at once, a commit in doubt
//! is said to be (08007), no write is refused with a code a driver does not connect again on, and no
//! write that was acknowledged is missing from the new primary.
//!
//! Needs `LEPIS_GN_A` (the primary) and `LEPIS_GN_B` (its standby, streaming as `b`), from
//! `scripts/it-guard-node.sh`; skips without them.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use lepis::config::Config;
use lepis::guard::run::{GuardConfig, run_guard};
use lepis::guard::serve::{WitnessConfig, serve_witness};
use lepis::server::{self, App};
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

const OPERATOR: &str = "a-guard-home-operator";
const PAIR_TOKEN: &str = "a-guard-home-pair-token-of-32-chars-or-more";
const LEASE_MS: u64 = 4_000;
/// The script cuts the primary's server off once it reads this.
const SILENT_WORD: &str = "the primary's network goes now";
/// How long after the new primary takes writes every session on a silent one has been answered or ended:
/// the follower's next round (1 s, and 1 s for the server that does not answer), a second for last words
/// (`left.rs`), and a login on the way.
const SILENT_LIMIT: Duration = Duration::from_secs(5);
/// Writers on each router.
const WRITERS: usize = 8;
/// The codes a driver connects again on, and `closed`: the connection ended without a word.
const AGAIN: [&str; 6] = ["57P01", "57P02", "57P03", "08006", "08007", "closed"];

fn env(k: &str) -> Option<String> {
	std::env::var(k).ok().filter(|v| !v.is_empty())
}

type Conn = tokio_postgres::Connection<tokio_postgres::Socket, tokio_postgres::tls::NoTlsStream>;

async fn open(address: &str, user: &str) -> Result<(Client, Conn), tokio_postgres::Error> {
	let (host, port) = address.rsplit_once(':').expect("host:port");
	tokio_postgres::Config::new()
		.host(host)
		.port(port.parse().expect("port"))
		.user(user)
		.password(if user == "postgres" { "x" } else { "app-pw" })
		.dbname("postgres")
		.connect(NoTls)
		.await
}

async fn admin_of(address: &str) -> Client {
	let (c, conn) = open(address, "postgres")
		.await
		.unwrap_or_else(|e| panic!("postgres@{address}: {e}"));
	tokio::spawn(conn);
	c
}

/// One value of a server whose fence may end this very session: asked again until it answers.
async fn ask(address: &str, sql: &str) -> String {
	for _ in 0..100 {
		if let Ok((c, conn)) = open(address, "postgres").await {
			tokio::spawn(conn);
			if let Ok(row) = c.query_one(sql, &[]).await {
				return row.get(0);
			}
		}
		tokio::time::sleep(Duration::from_millis(50)).await;
	}
	panic!("{address} does not answer: {sql}");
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

fn code(e: &tokio_postgres::Error) -> String {
	e.code().map_or("closed".into(), |c| c.code().to_string())
}

async fn witness_call(addr: &str, method: &str, path: &str, body: Value) -> (u16, Value) {
	let mut s = tokio::net::TcpStream::connect(addr).await.unwrap();
	let body = if body.is_null() {
		String::new()
	} else {
		body.to_string()
	};
	let req = format!(
		"{method} {path} HTTP/1.1\r\nhost: lepis\r\nauthorization: Bearer {OPERATOR}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}",
		body.len()
	);
	s.write_all(req.as_bytes()).await.unwrap();
	let mut out = Vec::new();
	s.read_to_end(&mut out).await.unwrap();
	let text = String::from_utf8_lossy(&out);
	let json = text.split_once("\r\n\r\n").map_or("", |(_, b)| b);
	(
		text[9..12].parse().unwrap(),
		serde_json::from_str(json).unwrap_or(Value::Null),
	)
}

/// Polls `check` until it holds, failing with `what` past `limit`.
async fn until<F, Fut>(limit: Duration, what: &str, mut check: F)
where
	F: FnMut() -> Fut,
	Fut: std::future::Future<Output = bool>,
{
	let deadline = Instant::now() + limit;
	while !check().await {
		assert!(Instant::now() < deadline, "not {what} within {limit:?}");
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
}

/// The primary's guard reaches the witness through this, until it is aborted.
async fn way_to(witness: String) -> (String, tokio::task::JoinHandle<()>) {
	let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = l.local_addr().unwrap().to_string();
	let task = tokio::spawn(async move {
		// Dropped with this task, and every connection with it.
		let mut open = tokio::task::JoinSet::new();
		while let Ok((mut from, _)) = l.accept().await {
			let witness = witness.clone();
			open.spawn(async move {
				if let Ok(mut to) = tokio::net::TcpStream::connect(witness).await {
					let _ = tokio::io::copy_bidirectional(&mut from, &mut to).await;
				}
			});
		}
	});
	(address, task)
}

fn guard(copy: &str, peer: &str, pg: &str, witness: &str, dir: &Path) -> GuardConfig {
	let file = |ext: &str| dir.join(format!("{copy}.{ext}")).display().to_string();
	let m: HashMap<String, String> = [
		("LEPIS_GUARD_WITNESS", witness.to_string()),
		("LEPIS_GUARD_CLUSTER", "pair".into()),
		("LEPIS_GUARD_TOKEN", PAIR_TOKEN.into()),
		("LEPIS_GUARD_COPY", copy.into()),
		("LEPIS_GUARD_PEER", peer.into()),
		("LEPIS_GUARD_PG", pg.into()),
		("LEPIS_GUARD_PG_SSLMODE", "disable".into()),
		("LEPIS_GUARD_PG_PASSWORD", "x".into()),
		("LEPIS_GUARD_STATE", file("json")),
		("LEPIS_GUARD_STATUS", file("status")),
		("LEPIS_GUARD_LEASE_MS", LEASE_MS.to_string()),
		("LEPIS_GUARD_TICK_MS", "500".into()),
	]
	.into_iter()
	.map(|(k, v)| (k.to_string(), v))
	.collect();
	GuardConfig::from_map(&m).expect("guard config")
}

async fn router(a: &str, b: &str, catalog: &str) -> String {
	let config: HashMap<String, String> = [
		("LEPIS_HOMES", format!("{a},{b}")),
		("LEPIS_HOME_SSLMODE", "disable".into()),
		("LEPIS_SERVICE_USER", "postgres".into()),
		("LEPIS_SERVICE_PASSWORD", "x".into()),
		("LEPIS_CATALOG", catalog.into()),
		("LEPIS_SESSION_ROLES", "gh_own".into()),
	]
	.into_iter()
	.map(|(k, v)| (k.to_string(), v))
	.collect();
	let app: Arc<App> = App::new(Config::from_map(&config).unwrap()).unwrap();
	let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let address = l.local_addr().unwrap().to_string();
	tokio::spawn(server::serve(app, l));
	address
}

/// A session at rest with a temp table: how it ended, and when.
async fn at_rest(router: String) -> tokio::task::JoinHandle<(String, Instant)> {
	let (c, conn) = open(&router, "gh_own").await.expect("a login");
	let conn = tokio::spawn(conn);
	c.batch_execute("create temp table held (n int); insert into held values (1)")
		.await
		.expect("a temp table");
	tokio::spawn(async move {
		let ended = conn.await.expect("the connection");
		let how = ended.map_or_else(|e| code(&e), |()| "closed".into());
		drop(c);
		(how, Instant::now())
	})
}

/// A session with a temp table, for a commit that will wait for the standby.
async fn to_wait(router: &str) -> Client {
	let (c, conn) = open(router, "gh_own").await.expect("a login");
	tokio::spawn(conn);
	c.batch_execute("create temp table held (n int)")
		.await
		.expect("a temp table");
	c
}

/// The commit that waits: what it was told, and when.
fn waiting(c: Client, n: i64) -> tokio::task::JoinHandle<(String, Instant)> {
	tokio::spawn(async move {
		// The standby has it on disk and has not replayed it (`pg_wal_replay_pause`), or never gets it.
		let sql = format!(
			"begin; set local synchronous_commit = remote_apply; insert into gh.t values ({n}); commit"
		);
		let told = c.batch_execute(&sql).await;
		(
			told.map_or_else(|e| code(&e), |()| "committed".into()),
			Instant::now(),
		)
	})
}

#[derive(Default)]
struct Written {
	acked: Mutex<Vec<(i64, Instant)>>,
	/// What the writers were told, and how often.
	told: Mutex<BTreeMap<String, usize>>,
	stop: AtomicBool,
	next: AtomicI64,
	/// Each writer's try under way, its login included, and every one that took over a second.
	trying: Mutex<BTreeMap<usize, Instant>>,
	long: Mutex<Vec<(Instant, Instant, String)>>,
}

/// Writes one row after another, connecting again when its session ends.
async fn writer(me: usize, router: String, w: Arc<Written>) {
	let mut session: Option<Client> = None;
	while !w.stop.load(Ordering::Relaxed) {
		let done = async {
			if session.as_ref().is_none_or(Client::is_closed) {
				let (c, conn) = open(&router, "gh_app").await?;
				tokio::spawn(conn);
				session = Some(c);
			}
			let n = w.next.fetch_add(1, Ordering::Relaxed);
			let c = session.as_ref().expect("opened");
			c.execute("insert into gh.t values ($1)", &[&n]).await?;
			w.acked.lock().unwrap().push((n, Instant::now()));
			Ok::<(), tokio_postgres::Error>(())
		};
		let began = Instant::now();
		w.trying.lock().unwrap().insert(me, began);
		let done = done.await;
		w.trying.lock().unwrap().remove(&me);
		if began.elapsed() > Duration::from_secs(1) {
			let said = done.as_ref().map_or_else(code, |()| "written".into());
			let tried = (began, Instant::now(), said);
			w.long.lock().unwrap().push(tried);
		}
		if let Err(e) = done {
			*w.told.lock().unwrap().entry(code(&e)).or_default() += 1;
			// As a driver does with these codes. With any other it would go on with the session.
			if AGAIN.contains(&code(&e).as_str()) {
				session = None;
			}
		}
		tokio::time::sleep(Duration::from_millis(5)).await;
	}
}

#[tokio::test(flavor = "multi_thread", worker_threads = 6)]
async fn the_clients_of_a_guarded_pair_hear_at_once_that_its_primary_changed() {
	let (Some(a), Some(b), Some(how)) = (env("LEPIS_GN_A"), env("LEPIS_GN_B"), env("LEPIS_GH_HOW"))
	else {
		eprintln!("LEPIS_GN_A / LEPIS_GN_B / LEPIS_GH_HOW not set; skipped");
		return;
	};
	let (pa, pb) = (admin_of(&a).await, admin_of(&b).await);
	let (ah, ap) = a.rsplit_once(':').unwrap();
	pa.batch_execute(&format!(
		"create role gh_app login password 'app-pw'; create role gh_own login password 'app-pw';
		create schema gh; create table gh.t (n bigint primary key);
		grant usage on schema gh to gh_app, gh_own; grant select, insert on gh.t to gh_app, gh_own;
		{catalog}
		insert into lepis.node (id, name, host, port, dbname, sslmode, kind, state)
			values (1, 'n1', '{ah}', {ap}, 'postgres', 'disable', 'home', 'active');
		select lepis.bump();",
		catalog = lepis::catalog::CATALOG_SQL,
	))
	.await
	.expect("the primary's tables");

	// The witness, and a guard beside each copy.
	let dir = std::env::temp_dir().join(format!("lepis-gh-{}", std::process::id()));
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
	let pair = json!({"primary": "a", "standby": "b", "lease_ms": LEASE_MS, "token": PAIR_TOKEN});
	let (s, v) = witness_call(&witness, "PUT", "/v1/clusters/pair", pair).await;
	assert_eq!(s, 201, "{v}");
	let (as_witness, way) = way_to(witness.clone()).await;
	let guard_a = tokio::spawn(run_guard(guard("a", "b", &a, &as_witness, &dir)));
	let _guard_b = tokio::spawn(run_guard(guard("b", "a", &b, &witness, &dir)));
	until(Duration::from_secs(60), "b vouched for", || async {
		let path = "/v1/clusters/pair";
		let (_, st) = witness_call(&witness, "GET", path, Value::Null).await;
		st["eligible"] == json!(true)
	})
	.await;

	// The clients, on both routers.
	let routers = [
		("off", router(&a, &b, "off").await),
		("route", router(&a, &b, "route").await),
	];
	let mut written = Vec::new();
	for (i, (_, address)) in routers.iter().enumerate() {
		let logged_in = || async { open(address, "gh_app").await.is_ok() };
		until(
			Duration::from_secs(30),
			"a login through the router",
			logged_in,
		)
		.await;
		let w = Arc::new(Written {
			next: AtomicI64::new(1_000_000 * (i as i64 + 1)),
			..Default::default()
		});
		for me in 0..WRITERS {
			tokio::spawn(writer(me, address.clone(), w.clone()));
		}
		written.push(w);
	}
	tokio::time::sleep(Duration::from_secs(1)).await;
	let mut resting = Vec::new();
	let mut ready = Vec::new();
	for (_, address) in &routers {
		resting.push(at_rest(address.clone()).await);
		ready.push(to_wait(address).await);
	}
	let commit = |ready: Vec<Client>| -> Vec<_> {
		ready
			.into_iter()
			.zip(1..)
			.map(|(c, n)| waiting(c, n))
			.collect()
	};
	let mut commits = Vec::new();
	if how != "cut" {
		pb.batch_execute("select pg_wal_replay_pause()")
			.await
			.expect("replay paused");
		commits = commit(std::mem::take(&mut ready));
	}
	tokio::time::sleep(Duration::from_secs(1)).await;
	for c in &commits {
		assert!(!c.is_finished(), "the commit never waited for the standby");
	}

	let began = Instant::now();
	match how.as_str() {
		"switch" => {
			let ask = json!({"id": "x", "kind": "handover", "to": "b"});
			let (s, v) = witness_call(&witness, "POST", "/v1/clusters/pair/request", ask).await;
			assert!(s < 300, "{s} {v}");
		}
		"killed" => {
			guard_a.abort();
			let pid = one(
				&pa,
				"select split_part(pg_read_file('postmaster.pid'), chr(10), 1)",
			)
			.await;
			let kill = format!("copy (select 1) to program 'kill -KILL {pid}'");
			let _ = pa.batch_execute(&kill).await;
		}
		"silent" => {
			// Its guard is on that server too.
			guard_a.abort();
			eprintln!("{SILENT_WORD}");
			until(Duration::from_secs(30), "a cut off", || async {
				let answer = tokio::time::timeout(Duration::from_millis(500), open(&a, "postgres"));
				!matches!(answer.await, Ok(Ok(_)))
			})
			.await;
			// More of them, whose logins meet the silence.
			for ((_, address), w) in routers.iter().zip(&written) {
				for me in WRITERS..2 * WRITERS {
					tokio::spawn(writer(me, address.clone(), w.clone()));
				}
			}
		}
		"cut" => {
			way.abort();
			pb.batch_execute("alter system set primary_conninfo = ''")
				.await
				.expect("alter system");
			pb.batch_execute("select pg_reload_conf()")
				.await
				.expect("reload");
			tokio::time::sleep(Duration::from_millis(300)).await;
			commits = commit(std::mem::take(&mut ready));
		}
		other => panic!("LEPIS_GH_HOW={other}"),
	}

	// When b takes writes, seen while the clients still wait.
	let b_writes = tokio::spawn(async move {
		loop {
			if one(&pb, "select pg_is_in_recovery()").await == "f" {
				return (pb, Instant::now());
			}
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
	});

	// The fence, seen from its own server: it goes on running, and cannot finish the sessions it ended.
	let mut fenced = None;
	let still_there = how == "switch" || how == "cut";
	if still_there {
		until(Duration::from_secs(30), "a fenced", || async {
			ask(&a, "select current_setting('synchronous_standby_names')").await == "lepis_fenced"
		})
		.await;
		fenced = Some(Instant::now());
	}
	let since = |at: Instant| at.saturating_duration_since(fenced.unwrap_or(began));
	let mut told = Vec::new();
	for (i, what) in [resting, commits].into_iter().enumerate() {
		for ((name, _), task) in routers.iter().zip(what) {
			let kind = ["at rest", "waiting"][i];
			let (code, at) = tokio::time::timeout(Duration::from_secs(20), task)
				.await
				.unwrap_or_else(|_| panic!("{how}, {name}: the session {kind} was never told"))
				.unwrap();
			eprintln!(
				"{how}, {name}: the session {kind} was told {code} {:?} after the change began",
				at.saturating_duration_since(began)
			);
			told.push((*name, kind, code, since(at), at));
		}
	}
	let stuck = match how.as_str() {
		"killed" | "silent" => 0,
		_ => ask(
			&a,
			"select count(*)::text from pg_stat_activity where usename = 'gh_own' and wait_event = 'SyncRep'",
		)
		.await
		.parse::<i64>()
		.unwrap(),
	};
	if how == "switch" {
		(admin_of(&b)
			.await
			.batch_execute("select pg_wal_replay_resume()"))
		.await
		.expect("replay goes on");
	}
	let (pb, promoted) = tokio::time::timeout(Duration::from_secs(60), b_writes)
		.await
		.expect("b never took writes")
		.unwrap();
	for ((name, _), w) in routers.iter().zip(&written) {
		until(
			Duration::from_secs(30),
			"writes on the new primary",
			|| async {
				let acked = w.acked.lock().unwrap();
				acked
					.last()
					.is_some_and(|(_, at)| *at > promoted + Duration::from_secs(1))
			},
		)
		.await;
		// Every try from before is judged by its end, below.
		while how == "silent"
			&& promoted.elapsed() < SILENT_LIMIT
			&& (w.trying.lock().unwrap().values()).any(|began| *began < promoted)
		{
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
		w.stop.store(true, Ordering::Relaxed);
		let acked = w.acked.lock().unwrap().clone();
		let gap = acked
			.windows(2)
			.map(|p| p[1].1.saturating_duration_since(p[0].1))
			.max()
			.unwrap();
		eprintln!(
			"{how}, {name}: {} writes acknowledged, the longest wait {gap:?}, told {:?}",
			acked.len(),
			w.told.lock().unwrap()
		);
	}
	tokio::time::sleep(Duration::from_millis(300)).await;

	// Now it is judged.
	let there: HashSet<i64> = pb
		.query("select n from gh.t", &[])
		.await
		.expect("the rows")
		.iter()
		.map(|r| r.get(0))
		.collect();
	for ((name, _), w) in routers.iter().zip(&written) {
		let lost: Vec<i64> = (w.acked.lock().unwrap().iter())
			.map(|(n, _)| *n)
			.filter(|n| !there.contains(n))
			.collect();
		assert!(
			lost.is_empty(),
			"{how}, {name}: acknowledged and gone: {lost:?}"
		);
		for code in w.told.lock().unwrap().keys() {
			assert!(
				AGAIN.contains(&code.as_str()),
				"{how}, {name}: a write was refused with {code}"
			);
		}
	}
	if how == "silent" {
		for ((name, _), w) in routers.iter().zip(&written) {
			let now = Instant::now();
			let under_way = (w.trying.lock().unwrap().values())
				.map(|began| (*began, now, "nothing yet".to_string()))
				.collect::<Vec<_>>();
			let long = w.long.lock().unwrap().clone();
			for (from, to, said) in long.into_iter().chain(under_way) {
				let after = to.saturating_duration_since(promoted);
				eprintln!(
					"{how}, {name}: a try begun {:?} after the cut was told {said} {after:?} after b took writes",
					from.saturating_duration_since(began)
				);
				assert!(
					from > promoted || after < SILENT_LIMIT,
					"{how}, {name}: a writer waited {after:?} after b took writes, and was told {said}"
				);
			}
		}
	}
	for (name, kind, code, after, at) in told {
		if how == "silent" {
			let right = match kind {
				"waiting" => code == "08007",
				_ => code == "08006",
			};
			assert!(right, "{how}, {name}: the session {kind} was told {code}");
			let after = at.saturating_duration_since(promoted);
			assert!(
				after < SILENT_LIMIT,
				"{how}, {name}: the session {kind} was told {after:?} after b took writes"
			);
			continue;
		}
		let right = match (how.as_str(), kind) {
			("killed", _) => AGAIN.contains(&code.as_str()),
			(_, "waiting") => code == "08007",
			_ => code == "57P01" || name == "route" && code == "08006",
		};
		assert!(right, "{how}, {name}: the session {kind} was told {code}");
		assert!(
			after < Duration::from_secs(3),
			"{how}, {name}: the session {kind} was told only after {after:?}"
		);
	}
	if still_there {
		assert!(
			stuck > 0,
			"no session was stuck on the fenced server: this showed nothing"
		);
		eprintln!("{how}: {stuck} sessions still stuck on the fenced server, and no client waited");
	}
	let _ = std::fs::remove_dir_all(&dir);
	eprintln!("ok: {how}, {:?} in all", began.elapsed());
}
