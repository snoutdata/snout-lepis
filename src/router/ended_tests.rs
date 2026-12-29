//! What a client is told of a statement that was cancelled (`router/ended.rs`).

use super::*;
use crate::config::Config;
use std::time::{Duration, Instant};

/// A session that planned by the catalog of epoch 1, on a router that has known the one of `now` for long.
fn session(now: i64, cancel_pid: i32) -> Router {
	let config: HashMap<String, String> = [
		("LEPIS_HOME", "127.0.0.1:1"),
		("LEPIS_HOME_SSLMODE", "disable"),
		("LEPIS_SERVICE_USER", "postgres"),
		("LEPIS_SERVICE_PASSWORD", "x"),
	]
	.into_iter()
	.map(|(k, v)| (k.to_string(), v.to_string()))
	.collect();
	let app = App::new(Config::from_map(&config).unwrap()).unwrap();
	let of = |epoch| Catalog {
		epoch,
		..Default::default()
	};
	app.set_catalog(Some(of(now)));
	app.catalog_came_at(Instant::now() - Duration::from_secs(300));
	let (_, client) = tokio::io::duplex(1 << 16);
	let (node, _) = tokio::io::duplex(1 << 16);
	let home = Backend {
		stream: Box::new(node),
		pid: 7,
		key: vec![0; 4],
		minor: 0,
		opening: Vec::new(),
		ready: Body::new().byte(b'I').message(b'Z'),
	};
	Router::new(
		app,
		Arc::new(of(1)),
		crate::scram::ClientSecret::from_password("x", b"salt", 4096),
		vec![("user".into(), "app".into())],
		Box::new(client),
		home,
		None,
		NodeId(1),
		cancel_pid,
		vec![0; 4],
	)
}

/// A server's error with this code.
fn error(code: &'static str, text: &str) -> Message {
	ErrorFields::error(code, text).message()
}

/// The code the client is told for `m`, and whether the statement runs again.
fn told(r: &Router, m: &Message, by: EndedBy) -> (String, bool) {
	let (one, again) = r.moved_refusal(m.clone(), by);
	(ended::code_of(&one).unwrap_or_default(), again)
}

fn is(code: &str, again: bool) -> (String, bool) {
	(code.to_string(), again)
}

/// What a server says of a cancel, in two languages: no word of it is read.
const CANCELLED: [&str; 3] = [
	"canceling statement due to user request",
	"canceling statement due to statement timeout",
	"storniere Anfrage wegen Zeitüberschreitung der Anfrage",
];

#[tokio::test]
async fn only_what_a_switch_cancelled_is_told_as_a_retry() {
	for text in CANCELLED {
		let m = error("57014", text);
		let r = &mut session(2, 910_001);
		assert_eq!(told(r, &m, EndedBy::Switch), is("40001", true));
		assert_eq!(told(r, &m, EndedBy::Unknown), is("40001", false));
		assert_eq!(told(r, &m, EndedBy::Other), is("57014", false));
	}
	// The app's own CHECK stays its own.
	let own = error("23514", "violates check constraint \"price_positive\"");
	let r = &mut session(2, 910_002);
	assert_eq!(told(r, &own, EndedBy::Other), is("23514", false));
}

/// A router's session on a catalog of two servers, neither of which answers.
pub(super) fn on_two_servers(now: i64, cancel_pid: i32) -> Router {
	let mut r = session(now, cancel_pid);
	let mut c = Catalog {
		epoch: 1,
		..Default::default()
	};
	for id in [1, 2] {
		let node = crate::catalog::Node {
			id: NodeId(id),
			name: format!("n{id}"),
			host: "127.0.0.1".into(),
			port: 1,
			dbname: "postgres".into(),
			sslmode: crate::config::SslMode::Disable,
			home: id == 1,
			state: crate::catalog::NodeState::Active,
			server_version_num: None,
			pod: None,
		};
		c.nodes.insert(node.id, node);
	}
	r.catalog = Arc::new(c);
	r
}

#[tokio::test]
async fn a_server_that_cannot_say_who_cancelled_is_not_taken_for_a_switch() {
	let since = Instant::now();
	for text in CANCELLED {
		let m = error("57014", text);
		// The catalog has changed since: a retry, and nothing runs again by itself.
		let r = &mut on_two_servers(2, 910_003);
		assert_eq!(r.ended_by(&m, r.home(), since).await, EndedBy::Unknown);
		// Nothing has changed: as the server says it.
		let r = &mut on_two_servers(1, 910_004);
		assert_eq!(r.ended_by(&m, r.home(), since).await, EndedBy::Other);
		// One server alone: nobody is asked.
		let r = &mut session(2, 910_005);
		assert_eq!(r.ended_by(&m, r.home(), since).await, EndedBy::Other);
	}
	let other = error("40001", "could not serialize access");
	let r = &mut on_two_servers(2, 910_006);
	assert_eq!(r.ended_by(&other, r.home(), since).await, EndedBy::Other);
}

/// A write to a table every server has is planned by the new catalog too, and waits for the switch that made it.
#[tokio::test]
async fn a_cancel_soon_after_the_catalog_came_can_be_its_switchs_and_later_nobody_is_asked() {
	let m = error("57014", CANCELLED[0]);
	let r = &mut on_two_servers(1, 910_009);
	let since = Instant::now();
	let ago = |secs| Instant::now() - Duration::from_secs(secs);
	// 2 s that a switch waits for the routers, and 28 more.
	for (secs, by) in [
		(0, EndedBy::Unknown),
		(29, EndedBy::Unknown),
		(31, EndedBy::Other),
	] {
		r.app.catalog_came_at(ago(secs));
		assert_eq!(r.ended_by(&m, r.home(), since).await, by, "{secs} s");
	}
	// The owner lets a switch wait for longer.
	r.settings = Arc::new(Settings::from_json(r#"{"ack_timeout_ms": 60000}"#));
	assert_eq!(r.ended_by(&m, r.home(), since).await, EndedBy::Unknown);
	// Told as a retry, and not as its client's cancel.
	let (told, _) = r.moved_refusal(error("57014", CANCELLED[0]), EndedBy::Switch);
	assert_eq!(ended::code_of(&told).as_deref(), Some("40001"));
	// What its client did cancel stays the client's.
	crate::cancel::note(910_009);
	assert_eq!(r.ended_by(&m, r.home(), since).await, EndedBy::Other);
}

/// A router that stood still has the cancel before the catalog. Planned by the old one a write would miss a server.
#[tokio::test]
async fn a_statement_a_switch_cancelled_waits_for_that_switchs_catalog_or_does_not_run_again() {
	let r = &on_two_servers(4, 910_010);
	let soon = |ms| tokio::time::Instant::now() + Duration::from_millis(ms);
	// Newer than the one it was planned by (1), and not the newest.
	let by = ended::by_switch(&r.app, 5, soon(50)).await;
	assert_eq!(by, EndedBy::Unknown);
	let cancelled = error("57014", CANCELLED[0]);
	assert_eq!(told(r, &cancelled, by), is("40001", false));
	assert_eq!(ended::by_switch(&r.app, 4, soon(0)).await, EndedBy::Switch);
	// It comes while the statement waits.
	let app = r.app.clone();
	let wait = tokio::spawn(async move { ended::by_switch(&app, 5, soon(5_000)).await });
	tokio::time::sleep(Duration::from_millis(50)).await;
	assert!(!wait.is_finished());
	r.app.set_catalog(Some(Catalog {
		epoch: 5,
		..Default::default()
	}));
	assert_eq!(wait.await.unwrap(), EndedBy::Switch);
}

#[tokio::test]
async fn what_its_client_cancelled_is_the_clients_whatever_moved_meanwhile() {
	let m = error("57014", CANCELLED[0]);
	let r = &mut on_two_servers(2, 910_007);
	let since = Instant::now();
	crate::cancel::note(910_007);
	assert_eq!(r.ended_by(&m, r.home(), since).await, EndedBy::Other);
	// That cancel was for the statement before this one.
	let later = Instant::now() + Duration::from_millis(1);
	assert_eq!(r.ended_by(&m, r.home(), later).await, EndedBy::Unknown);
}

/// A catalog with a home, as every router that serves has one.
fn with_home(epoch: i64) -> Catalog {
	let mut c = crate::ops::tests::cat(1, 1);
	c.epoch = epoch;
	c
}

#[tokio::test]
async fn what_has_not_run_is_planned_again_by_the_newer_catalog_and_not_for_ever() {
	let mut r = session(1, 41);
	assert!(!r.planned_by_old());
	r.app.set_catalog(Some(Catalog {
		epoch: 2,
		..Default::default()
	}));
	assert!(
		!r.planned_by_old(),
		"a catalog without a home plans nothing"
	);
	r.app.set_catalog(Some(with_home(2)));
	assert!(r.planned_by_old());
	let batch = vec![Message::new(b'Q', b"insert into t values (1)\0".to_vec())];
	let since = Instant::now();
	r.out.extend_from_slice(b"the answer before");
	let heard = r.out.len();
	for n in 1..=REPLAN_TRIES {
		// A notice of a try that is undone.
		put_message(&mut r.out, &Message::new(b'N', b"SNOTICE\0\0".to_vec()));
		assert!(r.turn_back(&batch, since, heard));
		assert_eq!((r.turned.times, r.queued.len()), (n, 1));
		assert_eq!(r.queued.pop_front().unwrap()[0].body, batch[0].body);
		assert_eq!(r.out, b"the answer before");
	}
	assert!(!r.turn_back(&batch, since, heard));
	assert!(r.queued.is_empty(), "its client hears that it should retry");
}

#[tokio::test]
async fn what_its_client_cancelled_between_two_tries_does_not_run_again() {
	let mut r = session(1, 910_008);
	let since = Instant::now();
	assert!(r.turn_back(&[], since, 0));
	crate::cancel::note(910_008);
	let e = r.begin_sql().await.unwrap().unwrap_err();
	assert_eq!(ended::code_of(&e).as_deref(), Some("57014"));
}
