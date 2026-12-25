//! A home that is the copies of one database (`LEPIS_HOMES`, follow.rs): the router uses the copy
//! that takes writes, and follows when another one does. Two Postgres from `scripts/it.sh` stand in
//! for the copies (LEPIS_IT_HOME and LEPIS_ORACLE_REFERENCE); a copy is made "not the primary" the
//! way a guard's fence makes it, `default_transaction_read_only = on`. Its own test binary, because
//! it changes both servers' settings while it runs (and puts them back).

use std::collections::HashMap;
use std::time::Duration;

use lepis::config::Config;
use lepis::server::{self, App};
use tokio_postgres::{Client, NoTls};

fn env(key: &str) -> Option<String> {
	std::env::var(key).ok().filter(|v| !v.is_empty())
}

async fn connect(host: &str, port: u16) -> Client {
	let (client, conn) = tokio_postgres::Config::new()
		.host(host)
		.port(port)
		.user("postgres")
		.password("x")
		.dbname("postgres")
		.connect(NoTls)
		.await
		.expect("connection");
	tokio::spawn(conn);
	client
}

async fn direct(address: &str) -> Client {
	let (host, port) = address.rsplit_once(':').expect("host:port");
	connect(host, port.parse().expect("port")).await
}

async fn read_only(address: &str, on: bool) {
	let c = direct(address).await;
	let sql = if on {
		[
			"alter system set synchronous_standby_names = 'lepis_fenced'",
			"alter system set default_transaction_read_only = on",
		]
	} else {
		[
			"alter system reset synchronous_standby_names",
			"alter system reset default_transaction_read_only",
		]
	};
	for sql in sql {
		c.batch_execute(sql).await.expect("alter system");
	}
	c.batch_execute("select pg_reload_conf()")
		.await
		.expect("reload");
	if on {
		// As the guard's fence does: sessions opened before it end.
		for wait in [0, 20, 50, 100] {
			tokio::time::sleep(Duration::from_millis(wait)).await;
			c.batch_execute(
				"select pg_terminate_backend(pid) from pg_stat_activity \
				 where backend_type = 'client backend' and pid <> pg_backend_pid()",
			)
			.await
			.expect("sessions ended");
		}
	}
}

/// How long one try may take: a login waits up to 30 s for a copy that takes writes (`follow::HOLD`).
/// Without it a try nobody answered held this test, and the servers, for 8 hours (2026-12-25).
const ANSWERED_WITHIN: Duration = Duration::from_secs(40);

/// One write on a login of its own, as a driver makes it: a session that ended under it is opened
/// again (08007: ended while its commit waited, and its temp table with it); a refusal of the write
/// itself is the error, and so is no answer at all.
async fn write_once(router: std::net::SocketAddr) -> Result<(), String> {
	let began = std::time::Instant::now();
	let mut trail = Vec::new();
	for _ in 0..20 {
		let done = tokio::time::timeout(ANSWERED_WITHIN, async {
			let opened = tokio_postgres::Config::new()
				.host(router.ip().to_string())
				.port(router.port())
				.user("postgres")
				.password("x")
				.dbname("postgres")
				.connect(NoTls)
				.await;
			let sql = "create temp table held (n int); insert into held values (1)";
			trail.push(format!("opened {:?} {:?}", opened.is_ok(), began.elapsed()));
			let (c, conn) = opened?;
			tokio::spawn(conn);
			c.batch_execute(sql).await
		})
		.await;
		let Ok(done) = done else {
			return Err(format!("no answer within {ANSWERED_WITHIN:?}: {trail:?}"));
		};
		match done {
			Ok(()) => {
				if began.elapsed() > Duration::from_secs(6) {
					eprintln!("SLOW {trail:?} done {:?}", began.elapsed());
				}
				return Ok(());
			}
			Err(e)
				if e.code()
					.is_none_or(|c| matches!(c.code(), "57P01" | "08007")) =>
			{
				trail.push(format!("{e:?} {:?}", began.elapsed()));
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
			Err(e) => return Err(format!("{e:?}")),
		}
	}
	Err("twenty sessions ended under it".into())
}

/// How many of the router's catalog connections stay on `address`: the follower's own question to each
/// copy, once a second, has the same name and is gone at once.
async fn catalog_watchers(address: &str) -> i64 {
	direct(address)
		.await
		.query_one(
			"select count(*) from pg_stat_activity where application_name = 'snout-lepis catalog' \
			 and backend_start < clock_timestamp() - interval '3 seconds'",
			&[],
		)
		.await
		.expect("activity")
		.get(0)
}

/// Which server a fresh session through the router lands on, by its own address.
async fn lands_on(router: &std::net::SocketAddr) -> String {
	let c = connect(&router.ip().to_string(), router.port()).await;
	c.query_one("select inet_server_addr()::text", &[])
		.await
		.expect("query")
		.get(0)
}

#[tokio::test]
async fn the_router_uses_the_copy_that_takes_writes_and_follows_when_it_moves() {
	let (Some(a), Some(b)) = (env("LEPIS_IT_HOME"), env("LEPIS_ORACLE_REFERENCE")) else {
		eprintln!("LEPIS_IT_HOME and LEPIS_ORACLE_REFERENCE not set; skipped");
		return;
	};
	if env("LEPIS_LOG").is_some() {
		let _ = tracing_subscriber::fmt()
			.with_env_filter(tracing_subscriber::EnvFilter::from_env("LEPIS_LOG"))
			.with_ansi(false)
			.try_init();
	}
	let a_addr: String = direct(&a)
		.await
		.query_one("select inet_server_addr()::text", &[])
		.await
		.unwrap()
		.get(0);
	let b_addr: String = direct(&b)
		.await
		.query_one("select inet_server_addr()::text", &[])
		.await
		.unwrap()
		.get(0);

	// Physical copies share every role's verifier byte for byte; two separate servers do not, so
	// a's is given to b, as a copy would have it.
	let verifier: String = direct(&a)
		.await
		.query_one(
			"select rolpassword from pg_authid where rolname = 'postgres'",
			&[],
		)
		.await
		.unwrap()
		.get(0);
	direct(&b)
		.await
		.batch_execute(&format!("alter role postgres password '{verifier}'"))
		.await
		.expect("the same verifier on b");

	// b is fenced (read-only), a takes writes; the homes are listed b first.
	read_only(&b, true).await;
	let config: HashMap<String, String> = [
		("LEPIS_HOMES", format!("{b},{a}")),
		("LEPIS_HOME_SSLMODE", "disable".into()),
		("LEPIS_SERVICE_USER", "postgres".into()),
		("LEPIS_SERVICE_PASSWORD", "x".into()),
	]
	.into_iter()
	.map(|(k, v)| (k.to_string(), v))
	.collect();
	let app = App::new(Config::from_map(&config).expect("config")).expect("app");
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
		.await
		.expect("bind");
	let router = listener.local_addr().expect("address");
	tokio::spawn(server::serve(app, listener));

	let mut first = String::new();
	for _ in 0..50 {
		tokio::time::sleep(Duration::from_millis(200)).await;
		if let Ok(Ok(on)) = tokio::time::timeout(
			Duration::from_secs(3),
			tokio::spawn(async move { lands_on(&router).await }),
		)
		.await
		{
			first = on;
			break;
		}
	}
	assert_eq!(
		first, a_addr,
		"the router started on a copy that does not take writes"
	);

	// The failover: a fenced, b the primary. New sessions land on b within a few seconds.
	read_only(&a, true).await;
	read_only(&b, false).await;
	let mut moved = String::new();
	for _ in 0..30 {
		tokio::time::sleep(Duration::from_millis(250)).await;
		moved = lands_on(&router).await;
		if moved == b_addr {
			break;
		}
	}
	assert_eq!(moved, b_addr, "the router did not follow the primary");

	// A planned switch back: for 4 s no copy takes writes. Writers keep coming all the while, from the
	// very moment of the fence, and each write is made: the ones that met it waited.
	// `scripts/it-follow-slow.sh`: servers whose logins take long, and enough writers that some always
	// meet the moment between the fence's read-only and its end of the sessions.
	let slow: Option<u64> = env("LEPIS_FOLLOW_EVERY_MS").map(|ms| ms.parse().expect("a number"));
	let every = Duration::from_millis(slow.unwrap_or(100));
	let writer = tokio::spawn(async move {
		let (mut longest, started) = (Duration::ZERO, std::time::Instant::now());
		let mut writes = Vec::new();
		while started.elapsed() < Duration::from_secs(7) {
			writes.push(tokio::spawn(async move {
				let at = std::time::Instant::now();
				// Not one is refused, not even in the milliseconds between the fence's read-only and its
				// end of the sessions: that session is ended too, and opened again (`fence.rs`).
				if let Err(e) = write_once(router).await {
					panic!("a write during a planned switch: {e}");
				}
				at.elapsed()
			}));
			tokio::time::sleep(every).await;
		}
		for w in writes {
			longest = longest.max(w.await.expect("the writer"));
		}
		longest
	});
	tokio::time::sleep(Duration::from_secs(1)).await;
	read_only(&b, true).await;
	tokio::time::sleep(Duration::from_secs(4)).await;
	read_only(&a, false).await;
	let wrote = tokio::time::timeout(Duration::from_secs(90), writer).await;
	let back = tokio::time::timeout(ANSWERED_WITHIN, lands_on(&router)).await;
	// The old home goes on running, fenced: the catalog is not watched there any more.
	tokio::time::sleep(Duration::from_secs(4)).await;
	let watchers = (catalog_watchers(&b).await, catalog_watchers(&a).await);
	// Before anything is judged: a fence left on holds what waits for it.
	read_only(&b, false).await;
	let longest = wrote
		.expect("the writers are still waiting")
		.expect("the writers");
	let back = back.expect("no session through the router");
	assert_eq!(
		watchers,
		(0, 1),
		"catalog connections on the old home and the new"
	);
	assert!(
		longest > Duration::from_secs(3),
		"nobody waited: {longest:?}"
	);
	// How long is judged on servers that keep up; on slow ones only that every write was made.
	assert!(
		slow.is_some() || longest < Duration::from_secs(8),
		"held too long: {longest:?}"
	);
	assert_eq!(back, a_addr, "the router did not follow the switch back");
}
