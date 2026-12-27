//! Transaction pooling (`pool_mode` = `transaction`) and routing by a JWT claim
//! (`route_claim`), through the router on a real three-node cluster.
//!
//! Needs `LEPIS_IT_HOME`, `LEPIS_IT_DATA_NODES` and `LEPIS_ORACLE_REFERENCE`; `scripts/it.sh`
//! provides them (`LEPIS_IT_ONLY=cluster_pool`). Skips without.

#[macro_use]
mod common;

use common::*;

/// Sets one cluster setting (a JSON value) and waits until a router would have read it.
async fn setting(b: &Bed, name: &str, value: &str) {
	connect(&b.home, "postgres", "x")
		.await
		.execute(
			"update lepis.cluster set settings = settings || jsonb_build_object($1::text, ($2::text)::jsonb) where id = 1",
			&[&name, &value],
		)
		.await
		.unwrap();
	tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
}

/// A cluster with no setting pools by transaction; `session` keeps what a client's session holds.
#[tokio::test]
async fn transaction_pooling_is_the_default_and_session_is_a_choice() {
	let b = need_bed!();
	clear_settings(&b).await;
	let lepis = start_lepis(&b).await;
	let a = connect_as(&lepis, "default-mode").await;
	assert_eq!(
		code(&a, "listen somewhere").await,
		"0A000",
		"LISTEN under the default"
	);

	// A statement that names no table, in one batch with its BEGIN, is run and answered.
	assert_eq!(one(&a, "begin; select 'answered'").await, "answered");
	a.batch_execute("rollback").await.unwrap();

	// A role that keeps its session whatever the setting: the data API's, which LISTENs, by either name.
	for role in ["authenticator", "snout_gate"] {
		connect(&b.home, "postgres", "x")
			.await
			.batch_execute(&format!("drop role if exists {role}; create role {role} login password 'app-pw'; grant usage on schema oracle to {role}"))
			.await
			.unwrap();
		connect(&lepis, role, "app-pw")
			.await
			.batch_execute("listen pgrst")
			.await
			.unwrap();
	}

	setting(&b, "pool_mode", "\"session\"").await;
	let a = connect_as(&lepis, "session-mode").await;
	a.batch_execute("listen somewhere").await.unwrap();
	a.batch_execute("select pg_advisory_lock(42)")
		.await
		.unwrap();
	a.batch_execute("create temp table kept (x int); insert into kept values (1)")
		.await
		.unwrap();
	assert_eq!(one(&a, "select count(*)::text from kept").await, "1");
	clear_settings(&b).await;
}

/// A router gone for an hour leaves `lepis.router`; one gone for less stays, to be shown as not
/// heard from, and the running router keeps its own row.
#[tokio::test]
async fn a_router_long_gone_leaves_the_list() {
	let b = need_bed!();
	let home = connect(&b.home, "postgres", "x").await;
	home.batch_execute(
		"insert into lepis.router (id, epoch, seen_at) values
			('gone-for-two-hours', 1, now() - interval '2 hours'),
			('gone-for-five-minutes', 1, now() - interval '5 minutes')
		on conflict (id) do update set seen_at = excluded.seen_at",
	)
	.await
	.unwrap();
	let _lepis = start_lepis(&b).await;
	tokio::time::sleep(std::time::Duration::from_secs(3)).await;
	let ids: Vec<String> = home
		.query("select id from lepis.router", &[])
		.await
		.unwrap()
		.iter()
		.map(|r| r.get(0))
		.collect();
	assert!(!ids.iter().any(|i| i == "gone-for-two-hours"), "{ids:?}");
	assert!(ids.iter().any(|i| i == "gone-for-five-minutes"), "{ids:?}");
	assert!(ids.iter().any(|i| !i.starts_with("gone-")), "{ids:?}");
	home.batch_execute("delete from lepis.router where id = 'gone-for-five-minutes'")
		.await
		.unwrap();
}

/// A heartbeat that cannot take its row keeps the router routing: the home still answers, and the
/// epoch is read without the row. Live (the autoscale drill, 2026-12-10) a heartbeat whose commit
/// waited on a standby held its row 35 s; every heartbeat after it queued, and the router refused
/// statements as out of date while the home answered. Here a transaction holds the rows for longer
/// than the catalog's maximum age, and a routed statement is answered every second throughout.
#[tokio::test]
async fn a_heartbeat_held_up_by_its_row_lock_does_not_make_the_catalog_stale() {
	let b = need_bed!();
	clear_settings(&b).await;
	let lepis = start_lepis(&b).await;
	let a = connect_as(&lepis, "held-heartbeat").await;
	a.simple_query("select count(*) from oracle.orders")
		.await
		.unwrap();
	let home = connect(&b.home, "postgres", "x").await;
	home.batch_execute("begin; select 1 from lepis.router for update")
		.await
		.unwrap();
	let held = std::time::Instant::now();
	while held.elapsed() < std::time::Duration::from_secs(25) {
		if let Err(e) = a.simple_query("select count(*) from oracle.orders").await {
			panic!("refused {} s into the hold: {e}", held.elapsed().as_secs());
		}
		tokio::time::sleep(std::time::Duration::from_secs(1)).await;
	}
	home.batch_execute("rollback").await.unwrap();
}

async fn clear_settings(b: &Bed) {
	connect(&b.home, "postgres", "x")
		.await
		.batch_execute("update lepis.cluster set settings = '{}' where id = 1")
		.await
		.unwrap();
	tokio::time::sleep(std::time::Duration::from_millis(2100)).await;
}

async fn one(c: &Client, sql: &str) -> String {
	let rows = c.simple_query(sql).await.unwrap();
	rows.iter()
		.find_map(|m| match m {
			SimpleQueryMessage::Row(r) => r.get(0).map(str::to_string),
			_ => None,
		})
		.unwrap()
}

async fn code(c: &Client, sql: &str) -> String {
	let e = c.simple_query(sql).await.unwrap_err();
	e.as_db_error()
		.map(|d| d.code().code().to_string())
		.unwrap_or_else(|| e.to_string())
}

async fn connect_as(address: &str, app: &str) -> Client {
	let (host, port) = address.rsplit_once(':').unwrap();
	let (c, conn) = tokio_postgres::Config::new()
		.host(host)
		.port(port.parse().unwrap())
		.user("lepis_app")
		.password("app-pw")
		.dbname("postgres")
		.application_name(app)
		.connect(NoTls)
		.await
		.unwrap();
	tokio::spawn(conn);
	c
}

#[tokio::test]
async fn transaction_pooling_shares_backends_and_keeps_each_session_its_own() {
	let b = need_bed!();
	setting(&b, "pool_mode", "\"transaction\"").await;
	let lepis = start_lepis(&b).await;

	// A tenant on a node other than home, which neither client has a session to yet.
	let ids: Vec<NodeId> = node_ids(&b).iter().map(|(i, _)| *i).collect();
	let ks = keyspace("tenant", KeyType::Int8, TENANT_SEED, &ids);
	let far = (1..500i64)
		.find(|t| {
			ks.owner_of_hash(
				KeyType::Int8
					.hash_text_value(&t.to_string(), ks.seed)
					.unwrap(),
			) != ids[0]
		})
		.unwrap();
	let there = format!(
		"select pg_backend_pid()::text || ' ' || current_setting('TimeZone') || ' ' || current_setting('application_name') from oracle.tenants where tenant_id = {far}"
	);
	let a = connect_as(&lepis, "app-a").await;
	let bee = connect_as(&lepis, "app-b").await;
	a.batch_execute("set timezone = 'Asia/Tokyo'")
		.await
		.unwrap();
	let a_there = one(&a, &there).await;
	// B is handed the backend A gave back (once A has been idle a moment): it is B's session
	// there, not A's.
	tokio::time::sleep(std::time::Duration::from_millis(200)).await;
	let b_there = one(&bee, &there).await;
	let (a_pid, b_pid) = (
		a_there.split(' ').next().unwrap(),
		b_there.split(' ').next().unwrap(),
	);
	assert_eq!(
		b_pid, a_pid,
		"the backend went back to the pool and was reused"
	);
	assert!(a_there.ends_with("Asia/Tokyo app-a"), "{a_there}");
	assert!(b_there.ends_with("Etc/UTC app-b"), "{b_there}");
	// A's own settings follow it to whatever backend it is given.
	assert!(one(&a, &there).await.ends_with("Asia/Tokyo app-a"));
	assert_eq!(one(&a, "show timezone").await, "Asia/Tokyo");

	// A prepared statement is parsed again where it is missing.
	let stmt = a
		.prepare("select count(*) from oracle.orders where tenant_id = $1")
		.await
		.unwrap();
	for _ in 0..3 {
		let n: i64 = a.query_one(&stmt, &[&1i64]).await.unwrap().get(0);
		assert!(n > 0);
		one(&bee, "select 1").await;
	}
	// A transaction keeps its backend to the end.
	a.batch_execute("begin").await.unwrap();
	let p1 = one(&a, "select pg_backend_pid()").await;
	one(&bee, "select pg_backend_pid()").await;
	let p2 = one(&a, "select pg_backend_pid()").await;
	a.batch_execute("commit").await.unwrap();
	assert_eq!(p1, p2);

	// What would outlive the transaction is refused, with the setting named.
	for sql in [
		"listen somewhere",
		"create temp table t (x int)",
		"prepare p as select 1",
		"select pg_advisory_lock(42)",
	] {
		assert_eq!(code(&a, sql).await, "0A000", "{sql}");
	}
	// … but not what ends with it.
	a.batch_execute(
		"begin; select pg_advisory_xact_lock(42); create temp table t (x int) on commit drop; commit",
	)
	.await
	.unwrap();

	// The oracle corpus through one pooled session answers as one Postgres.
	a.batch_execute("reset timezone").await.unwrap();
	let reference = connect(&b.reference, "lepis_app", "app-pw").await;
	let mut wrong = Vec::new();
	let mut name = String::new();
	let mut ordered = false;
	let mut sql = String::new();
	let mut queries = Vec::new();
	for line in QUERIES.lines().chain(std::iter::once("-- name: end")) {
		if let Some(h) = line.strip_prefix("-- name: ") {
			if !name.is_empty() {
				queries.push((name.clone(), ordered, sql.clone()));
			}
			let mut w = h.split_whitespace();
			name = w.next().unwrap().to_string();
			ordered = w.any(|x| x == "ordered");
			sql.clear();
		} else if !line.starts_with("--") {
			sql.push_str(line);
			sql.push('\n');
		}
	}
	for (name, ordered, sql) in &queries {
		let want = answer(&reference, sql, *ordered).await;
		let got = answer(&a, sql, *ordered).await;
		if got != want && !matches!(&got, Err((c, _)) if c == "0A000") {
			wrong.push(format!("{name}: {want:?} / {got:?}"));
		}
	}
	assert!(wrong.is_empty(), "{wrong:#?}");
	clear_settings(&b).await;
}

#[tokio::test]
async fn a_jwt_claim_routes_the_transaction_to_its_tenants_node() {
	let b = need_bed!();
	setting(&b, "route_claim", "\"tenant_id\"").await;
	setting(&b, "route_claim_keyspace", "\"tenant\"").await;
	let lepis = start_lepis(&b).await;
	let c = connect(&lepis, "lepis_app", "app-pw").await;
	let nodes = node_ids(&b);
	let ids: Vec<NodeId> = nodes.iter().map(|(i, _)| *i).collect();
	let ks = keyspace("tenant", KeyType::Int8, TENANT_SEED, &ids);
	let owner = |t: i64| {
		ks.owner_of_hash(
			KeyType::Int8
				.hash_text_value(&t.to_string(), ks.seed)
				.unwrap(),
		)
	};
	let far = (1..500i64).find(|t| owner(*t) != ids[0]).unwrap();
	let other = (1..500i64).find(|t| owner(*t) != owner(far)).unwrap();
	let (_, address) = nodes.iter().find(|(i, _)| *i == owner(far)).unwrap();
	let on_node: i64 = connect(address, "postgres", "x")
		.await
		.query_one("select count(*) from oracle.orders", &[])
		.await
		.unwrap()
		.get(0);
	let claims = format!("{{\"tenant_id\": {far}, \"role\": \"authenticated\"}}");

	for prepared in [false, true] {
		c.batch_execute("begin").await.unwrap();
		if prepared {
			// As the data API sends it: a parameter, among other set_config calls.
			c.query(
				"select set_config('search_path', 'public', true), set_config('request.jwt.claims', $1, true)",
				&[&claims],
			)
			.await
			.unwrap();
		} else {
			c.batch_execute(&format!(
				"select set_config('request.jwt.claims', '{claims}', true)"
			))
			.await
			.unwrap();
		}
		// No key: the tenant's node alone answers, and it has the claims.
		let row = c
			.query_one(
				"select count(*), current_setting('request.jwt.claims', true) from oracle.orders",
				&[],
			)
			.await
			.unwrap();
		assert_eq!(row.get::<_, i64>(0), on_node, "prepared {prepared}");
		assert_eq!(
			row.get::<_, Option<String>>(1).as_deref(),
			Some(claims.as_str())
		);
		c.query("select * from oracle.orders where tenant_id = $1", &[&far])
			.await
			.unwrap();
		// Another tenant's key is refused.
		let e = c
			.query(
				"select * from oracle.orders where tenant_id = $1",
				&[&other],
			)
			.await
			.unwrap_err();
		assert_eq!(e.as_db_error().unwrap().code().code(), "42501");
		c.batch_execute("rollback").await.unwrap();
	}
	// Without the claim, the same read is across every node again.
	let all: i64 = c
		.query_one("select count(*) from oracle.orders", &[])
		.await
		.unwrap()
		.get(0);
	assert!(all > on_node);
	// One behind an error in its transaction never ran: it routes nothing.
	let claim = format!("select set_config('request.jwt.claims', '{claims}', false)");
	let (begin, fails, behind, end) = tokio::join!(
		c.batch_execute("begin"),
		c.batch_execute("select 1/0"),
		c.batch_execute(&claim),
		c.batch_execute("rollback"),
	);
	assert!(begin.is_ok() && fails.is_err() && behind.is_err() && end.is_ok());
	let after = c.query_one("select count(*) from oracle.orders", &[]);
	assert_eq!(after.await.unwrap().get::<_, i64>(0), all);
	clear_settings(&b).await;
}

/// A login opens a connection of its own, so a client that signs in again for each statement must not
/// leave one idle each time: a resize has three routers at once on one home, and 64 idle in each filled
/// it (2026-12-19).
#[tokio::test]
async fn one_client_signing_in_again_and_again_holds_few_connections() {
	let b = need_bed!();
	let lepis = start_lepis(&b).await;
	for _ in 0..100 {
		let c = connect_as(&lepis, "again").await;
		assert_eq!(one(&c, "select '1'").await, "1");
	}
	tokio::time::sleep(std::time::Duration::from_millis(500)).await;
	let home = connect(&b.home, "postgres", "x").await;
	let held = one(
		&home,
		"select count(*) from pg_stat_activity where application_name = 'again'",
	)
	.await;
	eprintln!("HELD {held} after 100 logins in turn");
	assert!(
		held.parse::<u32>().unwrap() <= 5,
		"{held} connections held for one client"
	);
}

/// More clients than connections. One that a client is done with goes to who waits for it, at once: kept aside
/// for its client meanwhile, a full pool sleeps more than it works, and clients that never pause keep the others
/// out. One that nobody waits for stays with its client.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_full_pool_goes_round() {
	use std::time::{Duration, Instant};
	let b = need_bed!();
	clear_settings(&b).await;
	let lepis = start_lepis_with(&b, &[("LEPIS_POOL_SIZE", "2")]).await;
	const ASKS: &str = "select code from oracle.countries limit 1";
	let mut clients = Vec::new();
	for i in 0..12 {
		clients.push(connect_as(&lepis, &format!("round-{i}")).await);
	}

	// Each pauses after a statement, as an app does: 240 statements.
	let began = Instant::now();
	let mut tasks = Vec::new();
	for c in clients {
		tasks.push(tokio::spawn(async move {
			for _ in 0..20 {
				c.simple_query(ASKS).await.unwrap();
				tokio::time::sleep(Duration::from_millis(20)).await;
			}
			c
		}));
	}
	let mut clients = Vec::new();
	for t in tasks {
		clients.push(t.await.unwrap());
	}
	let paused = began.elapsed();

	// None pauses: how many statements each has in the same second, twelve for the two connections and two.
	let mut had = Vec::new();
	for busy in [12, 2] {
		let until = Instant::now() + Duration::from_secs(1);
		let mut tasks = Vec::new();
		for c in clients.drain(..busy) {
			tasks.push(tokio::spawn(async move {
				let mut n = 0;
				while Instant::now() < until {
					c.simple_query(ASKS).await.unwrap();
					n += 1;
				}
				(c, n)
			}));
		}
		let mut each = Vec::new();
		for t in tasks {
			let (c, n) = t.await.unwrap();
			clients.push(c);
			each.push(n);
		}
		each.sort_unstable();
		had.push(each);
	}
	let (alone, had) = (had[1].iter().sum::<i32>(), &had[0]);
	let all = had.iter().sum::<i32>();

	// Both connections are set aside, their clients idle, when a third asks.
	let mut waits = Vec::new();
	for _ in 0..15 {
		tokio::time::sleep(Duration::from_millis(70)).await;
		let (one, two) = tokio::join!(clients[0].simple_query(ASKS), clients[1].simple_query(ASKS));
		one.and(two).unwrap();
		let at = Instant::now();
		clients[2].simple_query(ASKS).await.unwrap();
		waits.push(at.elapsed());
	}
	waits.sort_unstable();

	// One of the two is in a transaction: it keeps its connection, however many wait, and they share the other.
	clients[4].simple_query("begin").await.unwrap();
	let held = one(
		&clients[4],
		"select set_config('round.held', 'mine', true) || pg_backend_pid()",
	)
	.await;
	let (kept, others) = tokio::join!(
		async {
			tokio::time::sleep(Duration::from_millis(200)).await;
			one(
				&clients[4],
				"select current_setting('round.held') || pg_backend_pid()",
			)
			.await
		},
		async {
			let at = Instant::now();
			for _ in 0..10 {
				for r in [
					tokio::join!(clients[5].simple_query(ASKS), clients[6].simple_query(ASKS)),
					tokio::join!(clients[7].simple_query(ASKS), clients[8].simple_query(ASKS)),
				] {
					r.0.and(r.1).unwrap();
				}
			}
			at.elapsed()
		}
	);
	clients[4].simple_query("commit").await.unwrap();

	// Nobody waits: the client has its own connection each time.
	let mut own = std::collections::BTreeSet::new();
	for _ in 0..20 {
		own.insert(one(&clients[3], "select pg_backend_pid()::text").await);
		tokio::time::sleep(Duration::from_millis(5)).await;
	}
	println!(
		"with pauses {paused:.2?}, without {had:?}, {all} for all and {alone} for two alone, beside a transaction {others:.2?}, a third waited {:.1?} (middle), {:.1?} (most), {} own",
		waits[7],
		waits[14],
		own.len()
	);
	assert!(paused < Duration::from_secs(2), "{paused:?}");
	assert!(had[0] * 3 > had[11], "some had hardly a turn: {had:?}");
	assert!(
		all * 2 > alone,
		"the changes of hands cost more than half: {all} of {alone}"
	);
	assert!(waits[7] < Duration::from_millis(20), "{waits:?}");
	assert!(
		waits[14] < Duration::from_millis(45),
		"one waited its 50 ms out: {waits:?}"
	);
	assert_eq!(held, kept, "the transaction kept its connection");
	assert!(others < Duration::from_millis(600), "{others:?}");
	assert_eq!(own.len(), 1);
}
