//! A home's own router whose home is a standby (its server back after a failover, follow.rs "The home's own
//! router"): a login is closed before a word, so the door takes it to a router that has a primary.
//! LEPIS_IT_HOME_REPLICA, the streaming standby of `scripts/it.sh`, is that home.

use std::collections::HashMap;
use std::time::Duration;

use lepis::config::Config;
use lepis::server::{self, App};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn env(key: &str) -> Option<String> {
	std::env::var(key).ok().filter(|v| !v.is_empty())
}

/// A plain startup packet for `postgres` on `postgres`, and every byte the router answers until it closes.
async fn answer(router: std::net::SocketAddr) -> Vec<u8> {
	let mut s = tokio::net::TcpStream::connect(router)
		.await
		.expect("connect");
	let mut body = Vec::new();
	body.extend_from_slice(&196608u32.to_be_bytes());
	for (k, v) in [("user", "postgres"), ("database", "postgres")] {
		body.extend_from_slice(k.as_bytes());
		body.push(0);
		body.extend_from_slice(v.as_bytes());
		body.push(0);
	}
	body.push(0);
	let mut packet = ((body.len() + 4) as u32).to_be_bytes().to_vec();
	packet.extend_from_slice(&body);
	s.write_all(&packet).await.expect("startup");
	let mut out = Vec::new();
	let _ = tokio::time::timeout(Duration::from_secs(5), s.read_to_end(&mut out)).await;
	out
}

#[tokio::test]
async fn a_login_on_a_router_whose_home_is_a_standby_is_closed_before_a_word() {
	let _ = tracing_subscriber::fmt()
		.with_env_filter("lepis=debug")
		.with_test_writer()
		.try_init();
	let Some(standby) = env("LEPIS_IT_HOME_REPLICA") else {
		eprintln!("LEPIS_IT_HOME_REPLICA not set; skipped");
		return;
	};
	let env: HashMap<String, String> = [
		("LEPIS_HOME", standby),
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
	tokio::time::sleep(Duration::from_secs(4)).await;
	let said = answer(router).await;
	assert!(
		said.is_empty(),
		"the router answered {} bytes: {:?}",
		said.len(),
		String::from_utf8_lossy(&said)
	);
}
