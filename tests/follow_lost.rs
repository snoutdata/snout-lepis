//! A home whose primary was lost (follow.rs, "A lost primary is waited for"): the copy the router uses
//! does not answer at all, and the other takes no writes until it is granted the primary's place. A
//! login meanwhile waits for it and is made there, never refused. The two Postgres of `scripts/it.sh`
//! stand in for the copies: LEPIS_IT_HOME, the primary, reached through a forwarder that is cut as its
//! server's power is, and LEPIS_ORACLE_REFERENCE, fenced as a standby answers until it is promoted. Its
//! own test binary, because it changes that server's settings while it runs.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use lepis::config::Config;
use lepis::server::{self, App};
use tokio_postgres::{Client, NoTls};

fn env(key: &str) -> Option<String> {
	std::env::var(key).ok().filter(|v| !v.is_empty())
}

async fn connect(host: &str, port: u16) -> Result<Client, tokio_postgres::Error> {
	let (client, conn) = tokio_postgres::Config::new()
		.host(host)
		.port(port)
		.user("postgres")
		.password("x")
		.dbname("postgres")
		.connect(NoTls)
		.await?;
	tokio::spawn(conn);
	Ok(client)
}

async fn direct(address: &str) -> Client {
	let (host, port) = address.rsplit_once(':').expect("host:port");
	connect(host, port.parse().expect("port"))
		.await
		.expect("connection")
}

async fn fenced(address: &str, on: bool) {
	let c = direct(address).await;
	let sql = if on {
		"alter system set synchronous_standby_names = 'lepis_fenced'"
	} else {
		"alter system reset synchronous_standby_names"
	};
	c.batch_execute(sql).await.expect("alter system");
	c.batch_execute("select pg_reload_conf()")
		.await
		.expect("reload");
}

/// The lost copy's server, while it lives: each connection made here goes on to `to`. Aborting the
/// task ends it and every connection it carried, as a server losing its power does.
fn forward(listener: tokio::net::TcpListener, to: String) -> tokio::task::JoinHandle<()> {
	tokio::spawn(async move {
		let mut carried = tokio::task::JoinSet::new();
		while let Ok((mut inbound, _)) = listener.accept().await {
			let to = to.clone();
			carried.spawn(async move {
				if let Ok(mut outbound) = tokio::net::TcpStream::connect(&to).await {
					let _ = tokio::io::copy_bidirectional(&mut inbound, &mut outbound).await;
				}
			});
		}
	})
}

#[tokio::test]
async fn a_login_while_the_lost_primary_is_replaced_waits_and_is_made_on_the_new_one() {
	let (Some(a), Some(b)) = (env("LEPIS_IT_HOME"), env("LEPIS_ORACLE_REFERENCE")) else {
		eprintln!("LEPIS_IT_HOME and LEPIS_ORACLE_REFERENCE not set; skipped");
		return;
	};
	// Physical copies share every role's verifier byte for byte: a's is given to b, as follow.rs does.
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

	// The primary is a, reached through its server (the forwarder); b is the standby, which takes no
	// writes until it is granted the primary's place.
	let primary = tokio::net::TcpListener::bind("127.0.0.1:0")
		.await
		.expect("bind");
	let lost = primary.local_addr().expect("address");
	let server_of_a = forward(primary, a.clone());
	fenced(&b, true).await;
	let env: HashMap<String, String> = [
		("LEPIS_HOMES", format!("{lost},{b}")),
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
	let mut up = false;
	for _ in 0..50 {
		tokio::time::sleep(Duration::from_millis(200)).await;
		if let Ok(Ok(Ok(_))) = tokio::time::timeout(
			Duration::from_secs(3),
			tokio::spawn(async move { connect(&router.ip().to_string(), router.port()).await }),
		)
		.await
		{
			up = true;
			break;
		}
	}
	assert!(up, "the router never served its primary");

	// The primary's server is lost; a login comes at once, and three seconds later b is promoted.
	server_of_a.abort();
	let began = Instant::now();
	let login = tokio::spawn(async move {
		let c = connect(&router.ip().to_string(), router.port()).await?;
		c.batch_execute("create temp table held (n int); insert into held values (1)")
			.await
			.map(|()| Instant::now())
	});
	tokio::time::sleep(Duration::from_secs(3)).await;
	fenced(&b, false).await;
	let made = login.await.expect("the login");
	let made = match made {
		Ok(at) => at,
		Err(e) => panic!("the login was refused: {e:?}"),
	};
	let waited = made.duration_since(began);
	assert!(
		waited > Duration::from_millis(2500),
		"nobody waited: {waited:?}"
	);
	assert!(waited < Duration::from_secs(8), "held too long: {waited:?}");
}
