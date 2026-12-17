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

/// One write on a login of its own, as a driver makes it: a session that ended under it is opened
/// again; a refusal of the write itself is the error.
async fn write_once(router: std::net::SocketAddr) -> Result<(), String> {
	let began = std::time::Instant::now();
	let mut trail = Vec::new();
	for _ in 0..20 {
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
		let done = match opened {
			Ok((c, conn)) => {
				tokio::spawn(conn);
				c.batch_execute(sql).await
			}
			Err(e) => Err(e),
		};
		match done {
			Ok(()) => {
				if began.elapsed() > Duration::from_secs(6) {
					eprintln!("SLOW {trail:?} done {:?}", began.elapsed());
				}
				return Ok(());
			}
			Err(e) if e.code().is_none_or(|c| c.code() == "57P01") => {
				trail.push(format!("{e:?} {:?}", began.elapsed()));
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
			Err(e) => return Err(format!("{e:?}")),
		}
	}
	Err("twenty sessions ended under it".into())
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
	let env: HashMap<String, String> = [
		("LEPIS_HOMES", format!("{b},{a}")),
		("LEPIS_HOME_SSLMODE", "disable".into()),
		("LEPIS_SERVICE_USER", "postgres".into()),
		("LEPIS_SERVICE_PASSWORD", "x".into()),
	]
	.into_iter()
	.map(|(k, v)| (k.to_string(), v))
	.collect();
	let app = App::new(Config::from_map(&env).expect("config")).expect("app");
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
	let writer = tokio::spawn(async move {
		let (mut longest, started) = (Duration::ZERO, std::time::Instant::now());
		let mut met = 0;
		let mut writes = Vec::new();
		while started.elapsed() < Duration::from_secs(7) {
			writes.push(tokio::spawn(async move {
				let at = std::time::Instant::now();
				let mut refused = 0;
				while let Err(e) = write_once(router).await {
					assert!(
						e.contains("E25006") && refused < 3,
						"a write during a planned switch: {e}"
					);
					refused += 1;
				}
				(at.elapsed(), refused)
			}));
			tokio::time::sleep(Duration::from_millis(100)).await;
		}
		for w in writes {
			let (took, refused) = w.await.expect("the writer");
			longest = longest.max(took);
			met += refused;
		}
		(longest, met)
	});
	tokio::time::sleep(Duration::from_secs(1)).await;
	read_only(&b, true).await;
	tokio::time::sleep(Duration::from_secs(4)).await;
	read_only(&a, false).await;
	let (longest, met) = writer.await.expect("the writers");
	let back = lands_on(&router).await;
	read_only(&b, false).await;
	// Only one whose session had begun and was not ended yet, in the milliseconds of the fence itself.
	assert!(met <= 1, "{met} writes refused");
	assert!(
		longest > Duration::from_secs(3),
		"nobody waited: {longest:?}"
	);
	assert!(
		longest < Duration::from_secs(8),
		"held too long: {longest:?}"
	);
	assert_eq!(back, a_addr, "the router did not follow the switch back");
}
