//! A copy's router (`LEPIS_CATALOG=off`, Metis Phase 10 step 5) against a home that HAS the Lepis
//! catalog, signed in as a login with no rights on schema `lepis`, the way the agent's
//! `routerLoginSql` makes `snoutpod_router`. With the catalog on, that router stops at its first
//! read ("permission denied for schema lepis", fleet drill 6). With it off it relays a client's
//! session to the home, writes no `lepis.router` heartbeat, and holds no advisory lock: in-doubt
//! recovery and the job runner, whose locks belong to the home's own router, never start.
//!
//! A sharded project's copy's router (`LEPIS_CATALOG=route`) reads the catalog
//! and acks its epoch, but reaches each data node at the address and pinned certificate it was
//! given, never the catalog's, refuses a statement for a node it was not given, leaves other
//! routers' rows alone, and refuses schema and role changes.
//! Runs against LEPIS_IT_HOME from `scripts/it.sh`, in databases of its own.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use lepis::config::Config;
use lepis::server::{self, App};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_postgres::{Client, NoTls};

const DB: &str = "lepis_copy_it";
const ROUTER: &str = "lepis_copy_it_router";
const USER: &str = "lepis_copy_it_user";

fn env(key: &str) -> Option<String> {
	std::env::var(key).ok().filter(|v| !v.is_empty())
}

async fn connect(
	host: &str,
	port: u16,
	user: &str,
	password: &str,
	db: &str,
) -> Result<Client, tokio_postgres::Error> {
	let (client, conn) = tokio_postgres::Config::new()
		.host(host)
		.port(port)
		.user(user)
		.password(password)
		.dbname(db)
		.connect_timeout(Duration::from_secs(3))
		.connect(NoTls)
		.await?;
	tokio::spawn(conn);
	Ok(client)
}

async fn admin(home: &str, db: &str) -> Client {
	let (host, port) = home.rsplit_once(':').expect("host:port");
	connect(host, port.parse().expect("port"), "postgres", "x", db)
		.await
		.expect("direct connection")
}

async fn router(
	home: &str,
	catalog: &str,
) -> (tokio::task::JoinHandle<std::io::Result<()>>, SocketAddr) {
	start(
		[
			("LEPIS_HOME", home.to_string()),
			("LEPIS_HOME_SSLMODE", "disable".into()),
			("LEPIS_SERVICE_USER", ROUTER.into()),
			("LEPIS_SERVICE_PASSWORD", "r".into()),
			("LEPIS_SERVICE_DATABASE", DB.into()),
			(
				"LEPIS_VERIFIER_QUERY",
				format!("select {ROUTER}.verifier($1)"),
			),
			("LEPIS_CATALOG", catalog.into()),
		]
		.into_iter(),
	)
	.await
}

async fn start(
	config: impl Iterator<Item = (&'static str, String)>,
) -> (tokio::task::JoinHandle<std::io::Result<()>>, SocketAddr) {
	let config: HashMap<String, String> = config.map(|(k, v)| (k.to_string(), v)).collect();
	let app = App::new(Config::from_map(&config).expect("config")).expect("app");
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
		.await
		.expect("bind");
	let at = listener.local_addr().expect("address");
	(tokio::spawn(server::serve_with(app, listener, None)), at)
}

#[tokio::test]
async fn a_copys_router_relays_without_reading_the_catalog() {
	let Some(home) = env("LEPIS_IT_HOME") else {
		eprintln!("LEPIS_IT_HOME not set; skipped");
		return;
	};
	let root = admin(&home, "postgres").await;
	// One statement each: DROP and CREATE DATABASE refuse a transaction block.
	for sql in [
		format!("drop database if exists {DB} with (force)"),
		format!("drop role if exists {ROUTER}"),
		format!("drop role if exists {USER}"),
		format!("create database {DB}"),
		format!("create role {ROUTER} login noinherit password 'r'"),
		format!("create role {USER} login password 'u'"),
		format!("grant connect on database {DB} to {ROUTER}, {USER}"),
	] {
		root.batch_execute(&sql).await.expect(&sql);
	}

	// The home's catalog, as lepisBootstrapSql leaves it for a separated layout: its home row
	// names a host only the home's own pod reaches.
	let db = admin(&home, DB).await;
	db.batch_execute(lepis::catalog::CATALOG_SQL)
		.await
		.expect("catalog");
	db.batch_execute(&format!(
		"insert into lepis.node (id, name, host, port, dbname, sslmode, kind, state)
			values (1, 'home', 'home-pod.invalid', 5432, '{DB}', 'disable', 'home', 'active');
		create schema {ROUTER} authorization postgres;
		create function {ROUTER}.verifier(role_name text) returns text
			language sql stable security definer set search_path = pg_catalog as $f$
			select a.rolpassword from pg_catalog.pg_authid a
			where a.rolname = role_name and a.rolcanlogin and not a.rolsuper
		$f$;
		revoke all on schema {ROUTER} from public;
		revoke all on function {ROUTER}.verifier(text) from public;
		grant usage on schema {ROUTER} to {ROUTER};
		grant execute on function {ROUTER}.verifier(text) to {ROUTER};"
	))
	.await
	.expect("router login");
	let usage: bool = db
		.query_one(
			&format!("select has_schema_privilege('{ROUTER}', 'lepis', 'usage')"),
			&[],
		)
		.await
		.expect("privilege")
		.get(0);
	assert!(!usage, "the router's login was given schema lepis");

	// The catalog on: the router stops at its first read, as drill 6's did.
	let (on, _) = router(&home, "on").await;
	let stopped = tokio::time::timeout(Duration::from_secs(10), on)
		.await
		.expect("a router with the catalog on kept running")
		.expect("join");
	let e = stopped
		.expect_err("a router with the catalog on started")
		.to_string();
	assert!(e.contains("permission denied for schema lepis"), "{e}");

	// Off: a client's session reaches the home as that client.
	let (off, at) = router(&home, "off").await;
	let mut client = None;
	for _ in 0..50 {
		if let Ok(c) = connect(&at.ip().to_string(), at.port(), USER, "u", DB).await {
			client = Some(c);
			break;
		}
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	let client = client.expect("the copy's router never answered");
	let row = client
		.query_one("select current_user::text, current_database()::text", &[])
		.await
		.expect("query through the router");
	assert_eq!(
		(row.get::<_, String>(0), row.get::<_, String>(1)),
		(USER.to_string(), DB.to_string())
	);

	// Past recovery's and the runner's first pass, had either started.
	tokio::time::sleep(Duration::from_secs(3)).await;
	let locks: i64 = db
		.query_one(
			&format!(
				"select count(*) from pg_locks l join pg_stat_activity a on a.pid = l.pid
				where l.locktype = 'advisory' and a.usename = '{ROUTER}'"
			),
			&[],
		)
		.await
		.expect("locks")
		.get(0);
	assert_eq!(locks, 0, "the copy's router took an advisory lock");
	let heartbeats: i64 = db
		.query_one("select count(*) from lepis.router", &[])
		.await
		.expect("router rows")
		.get(0);
	assert_eq!(heartbeats, 0, "the copy's router wrote a heartbeat");
	assert!(!off.is_finished(), "the copy's router stopped");

	off.abort();
	drop(client);
	drop(db);
	for sql in [
		format!("drop database if exists {DB} with (force)"),
		format!("drop role if exists {ROUTER}"),
		format!("drop role if exists {USER}"),
	] {
		root.batch_execute(&sql).await.expect(&sql);
	}
}

const ROUTE_DB: &str = "lepis_route_it";
/// The data node's database, on the same Postgres: reached through `tls_front` alone.
const ROUTE_N2: &str = "lepis_route_it_n2";
const ROUTE_ROUTER: &str = "lepis_route_it_router";
const ROUTE_USER: &str = "lepis_route_it_user";

/// A self-signed certificate and its key in `dir`, as a node's own (`openssl req -x509`).
fn certificate(dir: &Path, name: &str) -> (PathBuf, PathBuf) {
	let (cert, key) = (
		dir.join(format!("{name}.pem")),
		dir.join(format!("{name}.key")),
	);
	let made = std::process::Command::new("openssl")
		.args([
			"req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
		])
		.args(["-subj", &format!("/CN={name}"), "-keyout"])
		.arg(&key)
		.arg("-out")
		.arg(&cert)
		.output()
		.expect("openssl");
	assert!(
		made.status.success(),
		"openssl: {}",
		String::from_utf8_lossy(&made.stderr)
	);
	(cert, key)
}

/// A data node that speaks TLS with its own certificate: Postgres's SSLRequest answered, the TLS
/// ended here, and the session relayed in the clear to `to`. Counts the sessions it took.
async fn tls_front(cert: &Path, key: &Path, to: String) -> (SocketAddr, Arc<AtomicUsize>) {
	let (config, _) = lepis::tls::server_config(cert, key).expect("the node's certificate");
	let acceptor = tokio_rustls::TlsAcceptor::from(config);
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
		.await
		.expect("bind");
	let at = listener.local_addr().expect("address");
	let sessions = Arc::new(AtomicUsize::new(0));
	let counted = sessions.clone();
	tokio::spawn(async move {
		loop {
			let Ok((mut tcp, _)) = listener.accept().await else {
				return;
			};
			let (acceptor, to, counted) = (acceptor.clone(), to.clone(), counted.clone());
			tokio::spawn(async move {
				let mut request = [0u8; 8];
				if tcp.read_exact(&mut request).await.is_err()
					|| request != [0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f]
					|| tcp.write_all(b"S").await.is_err()
				{
					return;
				}
				let Ok(mut tls) = acceptor.accept(tcp).await else {
					return;
				};
				let Ok(mut node) = tokio::net::TcpStream::connect(&to).await else {
					return;
				};
				counted.fetch_add(1, Ordering::SeqCst);
				let _ = tokio::io::copy_bidirectional(&mut tls, &mut node).await;
			});
		}
	});
	(at, sessions)
}

fn sqlstate(e: &tokio_postgres::Error) -> String {
	e.as_db_error()
		.map(|d| d.code().code().to_string())
		.unwrap_or_else(|| format!("no SQLSTATE: {e}"))
}

#[tokio::test]
async fn a_sharded_projects_copy_routes_by_the_addresses_it_was_given() {
	let Some(home) = env("LEPIS_IT_HOME") else {
		eprintln!("LEPIS_IT_HOME not set; skipped");
		return;
	};
	let root = admin(&home, "postgres").await;
	for sql in [
		format!("drop database if exists {ROUTE_DB} with (force)"),
		format!("drop database if exists {ROUTE_N2} with (force)"),
		format!("drop role if exists {ROUTE_ROUTER}"),
		format!("drop role if exists {ROUTE_USER}"),
		format!("create database {ROUTE_DB}"),
		format!("create database {ROUTE_N2}"),
		format!("create role {ROUTE_ROUTER} login noinherit password 'r'"),
		format!("create role {ROUTE_USER} login password 'u'"),
		format!("grant connect on database {ROUTE_DB} to {ROUTE_ROUTER}, {ROUTE_USER}"),
		format!("grant connect on database {ROUTE_N2} to {ROUTE_USER}"),
	] {
		root.batch_execute(&sql).await.expect(&sql);
	}

	// The data node n2: a row only it has.
	let n2 = admin(&home, ROUTE_N2).await;
	n2.batch_execute(&format!(
		"create table t2 (id bigint primary key, v text);
		insert into t2 values (1, 'on n2');
		grant select on t2 to {ROUTE_USER};"
	))
	.await
	.expect("n2");

	// The home's catalog: every address in it is one only the home's own pod reaches. n2 owns
	// keyspace k2 and n3 owns k3; the copy is given n2 alone. The home has every table, empty, as
	// a cluster's home does: it describes a statement before its Bind is routed.
	let db = admin(&home, ROUTE_DB).await;
	db.batch_execute(lepis::catalog::CATALOG_SQL)
		.await
		.expect("catalog");
	db.batch_execute(&format!(
		"create table t2 (id bigint primary key, v text);
		create table t3 (id bigint primary key, v text);
		grant select on t2, t3 to {ROUTE_USER};
		insert into lepis.node (id, name, host, port, dbname, sslmode, kind, state) values
			(1, 'home', 'home-pod.invalid', 5432, '{ROUTE_DB}', 'disable', 'home', 'active'),
			(2, 'n2', 'n2-pod.invalid', 5432, '{ROUTE_N2}', 'disable', 'data', 'active'),
			(3, 'n3', 'n3-pod.invalid', 5432, 'lepis_route_it_n3', 'disable', 'data', 'active');
		insert into lepis.keyspace values ('k2', 'hash', 'bigint', 2), ('k3', 'hash', 'bigint', 3);
		insert into lepis.range values
			('k2', -9223372036854775808, 9223372036854775807, 2),
			('k3', -9223372036854775808, 9223372036854775807, 3);
		insert into lepis.relation values
			('public', 't2', 'sharded', 'k2', 'id'),
			('public', 't3', 'sharded', 'k3', 'id');
		-- A router long gone: the home's router removes its row, a copy's does not.
		insert into lepis.router (id, epoch, seen_at) values ('gone', 1, now() - interval '2 hours');
		select lepis.bump();
		create schema {ROUTE_ROUTER} authorization postgres;
		create function {ROUTE_ROUTER}.verifier(role_name text) returns text
			language sql stable security definer set search_path = pg_catalog as $f$
			select a.rolpassword from pg_catalog.pg_authid a
			where a.rolname = role_name and a.rolcanlogin and not a.rolsuper
		$f$;
		revoke all on schema {ROUTE_ROUTER} from public;
		revoke all on function {ROUTE_ROUTER}.verifier(text) from public;
		grant usage on schema {ROUTE_ROUTER} to {ROUTE_ROUTER};
		grant execute on function {ROUTE_ROUTER}.verifier(text) to {ROUTE_ROUTER};
		-- The routing copy's rights, and delete on lepis.router besides, so
		-- the gone router's row surviving is the router's doing, not the grants'.
		grant usage on schema lepis to {ROUTE_ROUTER};
		grant select on lepis.cluster, lepis.node, lepis.keyspace, lepis.range, lepis.pin,
			lepis.relation, lepis.chunk, lepis.sequence to {ROUTE_ROUTER};
		grant select, insert, update, delete on lepis.router to {ROUTE_ROUTER};
		grant select, insert, delete on lepis.prepared to {ROUTE_ROUTER};"
	))
	.await
	.expect("catalog rows and the router's login");
	let epoch: i64 = db
		.query_one("select epoch from lepis.cluster", &[])
		.await
		.expect("epoch")
		.get(0);

	// n2 behind its own certificate, pinned in the copy's CA directory.
	let dir = std::env::temp_dir().join(format!("lepis-route-it-{}", std::process::id()));
	let _ = std::fs::remove_dir_all(&dir);
	std::fs::create_dir_all(&dir).expect("CA directory");
	let (cert, key) = certificate(&dir, "n2");
	let (front, sessions) = tls_front(&cert, &key, home.clone()).await;

	let (route, at) = start(
		[
			("LEPIS_HOME", home.clone()),
			("LEPIS_HOME_SSLMODE", "disable".into()),
			("LEPIS_SERVICE_USER", ROUTE_ROUTER.into()),
			("LEPIS_SERVICE_PASSWORD", "r".into()),
			("LEPIS_SERVICE_DATABASE", ROUTE_DB.into()),
			(
				"LEPIS_VERIFIER_QUERY",
				format!("select {ROUTE_ROUTER}.verifier($1)"),
			),
			("LEPIS_CATALOG", "route".into()),
			("LEPIS_NODES", format!("n2={front}")),
			("LEPIS_NODE_CA_DIR", dir.display().to_string()),
		]
		.into_iter(),
	)
	.await;
	let mut client = None;
	for _ in 0..50 {
		if let Ok(c) = connect(&at.ip().to_string(), at.port(), ROUTE_USER, "u", ROUTE_DB).await {
			client = Some(c);
			break;
		}
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	let client = client.expect("the copy's router never answered");

	// A read for n2 reaches it at the address the copy was given, over TLS pinned to its file.
	let row = client
		.query_one("select v from t2 where id = 1", &[])
		.await
		.expect("a read routed to n2");
	assert_eq!(row.get::<_, String>(0), "on n2");
	assert!(
		sessions.load(Ordering::SeqCst) >= 1,
		"n2 was reached another way"
	);

	// n3 was not given: refused, never dialled.
	let e = client
		.query_one("select id from t3 where id = 1", &[])
		.await
		.expect_err("a read for a node the copy was not given");
	assert_eq!(sqlstate(&e), "55000", "{e:?}");

	// Schema and role changes belong to the home's router.
	for sql in [
		"alter table t2 add column w int",
		"create role lepis_route_it_other",
	] {
		let e = client.batch_execute(sql).await.expect_err(sql);
		assert_eq!(sqlstate(&e), "0A000", "{sql}: {e:?}");
	}

	// The ack: its own row at the catalog's epoch; the gone router's row left alone.
	let mut acked: i64 = 0;
	for _ in 0..50 {
		acked = db
			.query_one(
				"select count(*) from lepis.router where id <> 'gone' and epoch = $1",
				&[&epoch],
			)
			.await
			.expect("router rows")
			.get(0);
		if acked > 0 {
			break;
		}
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	assert_eq!(acked, 1, "the copy's router wrote no heartbeat");
	let gone: i64 = db
		.query_one("select count(*) from lepis.router where id = 'gone'", &[])
		.await
		.expect("the gone router's row")
		.get(0);
	assert_eq!(gone, 1, "the copy's router removed another router's row");

	// Past recovery's and the runner's first pass, had either started.
	tokio::time::sleep(Duration::from_secs(3)).await;
	let locks: i64 = db
		.query_one(
			&format!(
				"select count(*) from pg_locks l join pg_stat_activity a on a.pid = l.pid
				where l.locktype = 'advisory' and a.usename = '{ROUTE_ROUTER}'"
			),
			&[],
		)
		.await
		.expect("locks")
		.get(0);
	assert_eq!(locks, 0, "the copy's router took an advisory lock");
	assert!(!route.is_finished(), "the copy's router stopped");
	route.abort();
	drop(client);

	// Its targets from a file its host writes (LEPIS_TARGETS_FILE): taken again when it changes, with
	// no restart, so a client's session stays open across a node added and a home told beside it.
	let targets = dir.join("targets");
	std::fs::write(&targets, format!("home {home}\n")).expect("targets");
	let (followed, at) = start(
		[
			("LEPIS_HOME_SSLMODE", "disable".into()),
			("LEPIS_SERVICE_USER", ROUTE_ROUTER.into()),
			("LEPIS_SERVICE_PASSWORD", "r".into()),
			("LEPIS_SERVICE_DATABASE", ROUTE_DB.into()),
			(
				"LEPIS_VERIFIER_QUERY",
				format!("select {ROUTE_ROUTER}.verifier($1)"),
			),
			("LEPIS_CATALOG", "route".into()),
			("LEPIS_TARGETS_FILE", targets.display().to_string()),
			("LEPIS_NODE_CA_DIR", dir.display().to_string()),
		]
		.into_iter(),
	)
	.await;
	let mut client = None;
	for _ in 0..50 {
		if let Ok(c) = connect(&at.ip().to_string(), at.port(), ROUTE_USER, "u", ROUTE_DB).await {
			client = Some(c);
			break;
		}
		tokio::time::sleep(Duration::from_millis(100)).await;
	}
	let client = client.expect("the copy's router (targets file) never answered");
	let e = client
		.query_one("select v from t2 where id = 1", &[])
		.await
		.expect_err("n2 before the file names it");
	assert_eq!(sqlstate(&e), "55000", "{e:?}");
	// n2 added, and a second home that takes no writes (nothing listens there): the one in use stays.
	std::fs::write(
		&targets,
		format!("# pins 1\nhome {home}\nhome 127.0.0.1:9\nnode n2 {front}\n"),
	)
	.expect("targets");
	let mut row = None;
	for _ in 0..40 {
		tokio::time::sleep(Duration::from_millis(250)).await;
		if let Ok(r) = client.query_one("select v from t2 where id = 1", &[]).await {
			row = Some(r);
			break;
		}
	}
	let row = row.expect("n2 never reached after the file named it, on the same session");
	assert_eq!(row.get::<_, String>(0), "on n2");
	// Taken away again: refused, on the same session still.
	std::fs::write(&targets, format!("home {home}\n")).expect("targets");
	let mut refused = false;
	for _ in 0..40 {
		tokio::time::sleep(Duration::from_millis(250)).await;
		if let Err(e) = client.query_one("select v from t2 where id = 1", &[]).await {
			assert_eq!(sqlstate(&e), "55000", "{e:?}");
			refused = true;
			break;
		}
	}
	assert!(refused, "n2 still reached after the file stopped naming it");
	// A file that does not parse changes nothing.
	std::fs::write(&targets, "relay nowhere\n").expect("targets");
	tokio::time::sleep(Duration::from_millis(1500)).await;
	client
		.query_one("select 1", &[])
		.await
		.expect("the home, after a bad file");
	assert!(
		!followed.is_finished(),
		"the copy's router (targets file) stopped"
	);
	followed.abort();
	drop(client);
	drop(db);
	drop(n2);
	let _ = std::fs::remove_dir_all(&dir);
	for sql in [
		format!("drop database if exists {ROUTE_DB} with (force)"),
		format!("drop database if exists {ROUTE_N2} with (force)"),
		format!("drop role if exists {ROUTE_ROUTER}"),
		format!("drop role if exists {ROUTE_USER}"),
	] {
		root.batch_execute(&sql).await.expect(&sql);
	}
}
