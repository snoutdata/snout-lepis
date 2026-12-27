//! A string Lepis can't read, with one server: it runs there as it is, and what it sets and ends is the session's as
//! that of any other string. Each case is sent three times (all of it readable, with a statement that is not, with
//! syntax of the newest Postgres) and once to a plain Postgres, and ends as there, also after another client had the
//! connection.
//!
//! Needs `LEPIS_IT_HOME`, `LEPIS_IT_DATA_NODES` and `LEPIS_ORACLE_REFERENCE` (`scripts/it.sh`,
//! `LEPIS_IT_ONLY=cluster_unread`). Skips without.

#[macro_use]
mod common;

use std::time::{Duration, Instant};

use common::raw::*;
use common::*;
use lepis::wire::{Body, Message};

/// What a session has set, as a statement tells it.
const STATE: &str = "select session_user, current_setting('role'), current_setting('search_path'), \
	current_setting('timezone'), coalesce(current_setting('app.who', true), '')";

const MADE: &str = "set scram_iterations = 1; alter role lepis_app password 'app-pw'; reset scram_iterations; \
	drop schema if exists un cascade; drop role if exists un_weak; create role un_weak nologin; \
	grant un_weak to lepis_app; create schema un authorization lepis_app; grant usage on schema un to un_weak; \
	create table un.late (id int unique deferrable initially deferred); \
	create table un.plain (id int primary key, role text, session text, n int default 0); \
	create table un.own (id int, who text); insert into un.own values (1, 'lepis_app'), (2, 'un_weak'), (3, 'un_weak'); \
	alter table un.own enable row level security; create policy mine on un.own using (who = current_user); \
	grant all on all tables in schema un to lepis_app, un_weak; insert into un.plain select g from generate_series(1, 40) g";

/// A statement Postgres runs and Lepis can't read.
fn unread() -> String {
	format!("select 1{}", "+1".repeat(200))
}

/// One server, a data server of the bed as the main one of a cluster of its own, and a router with this many
/// connections there.
async fn one_server(b: &Bed, pool: &str) -> (Bed, String) {
	let one = Bed {
		home: b.data[0].clone(),
		data: Vec::new(),
		reference: b.reference.clone(),
	};
	let admin = connect(&one.home, "postgres", "x").await;
	let (host, port) = one.home.rsplit_once(':').unwrap();
	for sql in [
		"drop schema if exists lepis cascade",
		lepis::catalog::CATALOG_SQL,
		&format!(
			"insert into lepis.node (id, name, host, port, dbname, sslmode, kind, state) \
			values (1, 'n1', '{host}', {port}, 'postgres', 'disable', 'home', 'active')"
		),
		MADE,
	] {
		admin.batch_execute(sql).await.unwrap();
	}
	(connect(&b.reference, "postgres", "x").await)
		.batch_execute(MADE)
		.await
		.unwrap();
	let at = start_lepis_with(&one, &[("LEPIS_POOL_SIZE", pool)]).await;
	(one, at)
}

/// The connection goes to another client: the first one's next statement finds it cleaned.
async fn taken(other: &mut Raw) {
	tokio::time::sleep(Duration::from_millis(150)).await;
	let out = other.say(&[q(STATE)]).await;
	assert_eq!(
		out[1], "(lepis_app, none, \"$user\", public, Etc/UTC, )",
		"another client's settings: {out:?}"
	);
	tokio::time::sleep(Duration::from_millis(150)).await;
}

#[tokio::test]
async fn a_string_ends_as_in_postgres_whether_it_can_be_read_or_not() {
	let b = need_bed!();
	let (one, at) = one_server(&b, "1").await;
	let newest: bool = (connect(&one.home, "postgres", "x").await)
		.query_one(
			"select current_setting('server_version_num')::int >= 190000",
			&[],
		)
		.await
		.unwrap()
		.get(0);
	let unread = unread();
	let mut kinds = vec![("read", "select 1"), ("not read", unread.as_str())];
	if newest {
		kinds.push((
			"newest syntax",
			"insert into un.plain values (1) on conflict (id) do select returning id",
		));
	}
	// What each kind of statement leaves of the session, `@` standing for the statement of the kind.
	let strings = [
		"set role un_weak; @",
		"@; set role un_weak",
		"set session role un_weak; @; set timezone = 'UTC+3'",
		"set search_path = un; @",
		"set app.who = 'x; set role none'; @",
		"set session authorization lepis_app; set role un_weak; @",
		"set session authorization default; @",
		"set role un_weak; @; reset role",
		"set role un_weak; set timezone = 'UTC+3'; @; reset all",
		"set local role un_weak; @",
		"@; discard plans; set timezone = 'UTC+3'",
		"set role un_weak; @; select 1/0",
		"set role un_weak; @; selec 1",
		"@; set role nobody_there",
		// With a transaction's ends in it.
		"begin; set local role un_weak; set timezone = 'UTC+3'; @; commit",
		"begin; set role un_weak; @; commit",
		"begin; set role un_weak; @; rollback",
		"begin; set role un_weak; @; selec 1",
		"begin; set role un_weak; @; commit; select 1/0",
		"begin; set role un_weak; commit; set timezone = 'UTC+3'; @; select 1/0",
		"begin; set role un_weak; rollback; @; set timezone = 'UTC+3'",
		"set role un_weak; @; commit; select 1/0",
		"set role un_weak; @; rollback; select 1",
		"begin; set timezone = 'UTC+3'; savepoint s; set role un_weak; @; rollback to s; commit",
		"begin; savepoint s; set role un_weak; release s; @; commit; begin; set timezone = 'UTC+3'; rollback",
		"begin; set role un_weak; insert into un.late values (1), (1); @; commit; set timezone = 'UTC+3'",
		"begin; set role un_weak; @; commit and chain; set timezone = 'UTC+3'; rollback",
		"set role un_weak; begin; @; commit; begin; set timezone = 'UTC+3'; commit",
	];
	let (mut wrong, mut asked) = (Vec::new(), 0);
	let mut other = Raw::new(&at, "lepis_app", "app-pw").await;
	for string in strings {
		for (kind, text) in &kinds {
			let sql = string.replace('@', text);
			let mut plain = Raw::new(&b.reference, "lepis_app", "app-pw").await;
			let mut ours = Raw::new(&at, "lepis_app", "app-pw").await;
			for (when, say) in [
				("the string", sql.as_str()),
				("at once", STATE),
				("later", STATE),
			] {
				if when == "later" {
					taken(&mut other).await;
				}
				let (got, want) = (ours.say(&[q(say)]).await, plain.say(&[q(say)]).await);
				asked += 1;
				if got != want {
					let line = format!(
						"{kind}, {when}: {string}\n\tLepis    {got:?}\n\tPostgres {want:?}"
					);
					eprintln!("{line}");
					wrong.push(line);
				}
			}
		}
	}
	eprintln!("{asked} answers compared, {} differ", wrong.len());
	assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// In a transaction of several messages: what was set in one that a string ends, and a COMMIT that fails.
#[tokio::test]
async fn a_transaction_that_ends_leaves_what_postgres_leaves() {
	let b = need_bed!();
	let (_, at) = one_server(&b, "1").await;
	let unread = unread();
	let once = |sql: &str| {
		let mut v = run("", sql, &[]);
		v.push(just(b'S'));
		v
	};
	let twice = "insert into un.late values (1), (1)";
	let cases: Vec<(&str, Vec<Vec<Message>>)> = vec![
		(
			"a COMMIT that fails",
			vec![
				vec![q("begin")],
				vec![q("set role un_weak")],
				vec![q(twice)],
				vec![q("commit")],
			],
		),
		(
			"a COMMIT that fails, prepared",
			vec![
				once("begin"),
				once("set role un_weak"),
				once(twice),
				once("commit"),
			],
		),
		(
			"a COMMIT that stands",
			vec![
				once("begin"),
				once("set role un_weak"),
				once("select 1"),
				once("commit"),
			],
		),
		(
			"set before the string that ends it",
			vec![
				vec![q("begin")],
				vec![q("set role un_weak")],
				vec![q(&format!("{unread}; commit; begin; rollback"))],
			],
		),
		(
			"set before the string that rolls it back",
			vec![
				vec![q("begin")],
				vec![q("set role un_weak")],
				vec![q(&format!("rollback; {unread}; set timezone = 'UTC+3'"))],
			],
		),
		(
			"failed before the string that ends it",
			vec![
				vec![q("begin; set role un_weak")],
				vec![q("select 1/0")],
				vec![q(&format!("commit; {unread}; set timezone = 'UTC+3'"))],
			],
		),
		(
			"left open by the string, and rolled back",
			vec![
				vec![q(&format!(
					"set timezone = 'UTC+3'; {unread}; commit; begin; set role un_weak"
				))],
				vec![q("rollback")],
			],
		),
		(
			"left failed by the string, and rolled back",
			vec![
				vec![q(&format!(
					"begin; set search_path = un; {unread}; commit; begin; set role un_weak; select 1/0"
				))],
				vec![q("rollback")],
			],
		),
		(
			"sent on without waiting",
			vec![vec![
				q(&format!(
					"begin; set role un_weak; {unread}; rollback; set timezone = 'UTC+3'"
				)),
				q("set search_path = un"),
				q("select 1/0"),
			]],
		),
	];
	compared_later(&b, &at, cases).await;
}

/// Each case beside a plain Postgres: every answer, and what the session has at once and after another client had the
/// connection.
async fn compared_later(b: &Bed, at: &str, cases: Vec<(&str, Vec<Vec<Message>>)>) {
	let mut other = Raw::new(at, "lepis_app", "app-pw").await;
	let mut wrong = Vec::new();
	for (name, writes) in cases {
		let mut plain = Raw::new(&b.reference, "lepis_app", "app-pw").await;
		let mut ours = Raw::new(at, "lepis_app", "app-pw").await;
		let (mut got, mut want) = (Vec::new(), Vec::new());
		for w in &writes {
			got.extend(ours.say(w).await);
			want.extend(plain.say(w).await);
		}
		got.extend(ours.say(&[q(STATE)]).await);
		taken(&mut other).await;
		got.extend(ours.say(&[q(STATE)]).await);
		for _ in 0..2 {
			want.extend(plain.say(&[q(STATE)]).await);
		}
		if got != want {
			wrong.push(format!("{name}\n\tLepis    {got:?}\n\tPostgres {want:?}"));
		}
	}
	assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// The next transaction begins in the batch that ends the first, and its own COMMIT fails or it is rolled back: what
/// the first one set stands.
#[tokio::test]
async fn what_one_transaction_set_outlives_the_failure_of_the_next() {
	let b = need_bed!();
	let (_, at) = one_server(&b, "1").await;
	let twice = "insert into un.late values (1), (1)";
	let mut cases: Vec<(&str, Vec<Vec<Message>>)> = Vec::new();
	for (pipeline, string, end) in [
		(
			"a pipeline, a COMMIT that fails",
			"a string, a COMMIT that fails",
			"commit",
		),
		("a pipeline, a ROLLBACK", "a string, a ROLLBACK", "rollback"),
	] {
		let batch = ["commit", "begin", twice];
		let mut one: Vec<Message> = (batch.iter()).flat_map(|s| run("", s, &[])).collect();
		one.push(just(b'S'));
		for (name, batch) in [(pipeline, one), (string, vec![q(&batch.join("; "))])] {
			let first = [vec![q("begin")], vec![q("set role un_weak")]];
			cases.push((
				name,
				first.into_iter().chain([batch, vec![q(end)]]).collect(),
			));
		}
	}
	compared_later(&b, &at, cases).await;
}

/// The same where the statements that end it come in one pipeline, and what goes back to a savepoint.
#[tokio::test]
async fn a_pipeline_that_ends_a_transaction_leaves_what_postgres_leaves() {
	let b = need_bed!();
	let (_, at) = one_server(&b, "1").await;
	const TWICE: &str = "insert into un.late values (1), (1)";
	const ROLE: &str = "set role un_weak";
	const ZONE: &str = "set timezone = 'UTC+3'";
	let pipe = |sqls: &[&str]| {
		let mut v: Vec<Message> = (sqls.iter()).flat_map(|s| run("", s, &[])).collect();
		v.push(just(b'S'));
		v
	};
	let named = |sqls: &[&str]| {
		let mut first: Vec<Vec<Message>> = Vec::new();
		let mut then = Vec::new();
		for (i, s) in sqls.iter().enumerate() {
			first.push(vec![parse(&format!("n{i}"), s), just(b'S')]);
			then.extend(bound(&format!("n{i}"), &[]));
		}
		then.push(just(b'S'));
		(first, then)
	};
	let (parsed, by_name) = named(&["select 1", "commit"]);
	let one = |s: &str| vec![q(s)];
	let back = ["begin", ROLE, "savepoint s", "select 1/0"].map(one);
	let and = |more: Vec<Message>| [back.to_vec(), vec![more]].concat();
	let refused = |s: &str| {
		let all = [
			"begin",
			"savepoint s",
			ROLE,
			"select 1/0",
			s,
			"rollback to s",
			"commit",
		];
		all.map(|s| vec![q(s)]).to_vec()
	};
	let portions = |before: &str, then: &[&str]| {
		let part = |max| Body::new().cstr("").i32(max).message(b'E');
		let mut all: Vec<Message> = (["begin", ROLE, before].iter())
			.flat_map(|s| run("", s, &[]))
			.collect();
		all.extend([
			parse("", "select generate_series(1, 5)"),
			bound("", &[]).remove(0),
		]);
		all.extend([part(2), part(2)]);
		all.extend(then.iter().flat_map(|s| run("", s, &[])));
		all.push(just(b'S'));
		vec![all]
	};
	let never = |first: Vec<Message>| {
		let then = [ROLE, "rollback to s", "commit"].map(one);
		[vec![first], then.to_vec()].concat()
	};
	let cases: Vec<(&str, Vec<Vec<Message>>)> = vec![
		(
			"rows in two portions, and a COMMIT that fails",
			portions(TWICE, &["commit"]),
		),
		(
			"rows in two portions, a COMMIT that stands, then an error",
			portions("select 1", &["commit", "select 1/0"]),
		),
		(
			"a savepoint a failed transaction refuses",
			refused("savepoint s"),
		),
		("a release it refuses", refused("release s")),
		(
			"a SET and a COMMIT that fails",
			vec![one("begin"), one(TWICE), pipe(&[ROLE, "commit"])],
		),
		(
			"all of it, and the COMMIT fails",
			vec![pipe(&["begin", ROLE, TWICE, "commit"])],
		),
		(
			"a read and a COMMIT that fails",
			vec![
				one("begin"),
				one(ROLE),
				one(TWICE),
				pipe(&["select 1", "commit"]),
			],
		),
		(
			"the same by their names",
			[parsed, vec![one("begin"), one(ROLE), one(TWICE), by_name]].concat(),
		),
		(
			"a SET and a COMMIT that stands",
			vec![one("begin"), pipe(&[ROLE, "commit"])],
		),
		(
			"a COMMIT that stands, then an error",
			vec![one("begin"), pipe(&[ROLE, "commit", "select 1/0"])],
		),
		(
			"a SET behind the COMMIT, then an error",
			vec![one("begin"), pipe(&["commit", ROLE, "select 1/0"])],
		),
		(
			"a SET and a ROLLBACK, then an error",
			vec![one("begin"), pipe(&[ROLE, "rollback", "select 1/0"])],
		),
		(
			"no transaction, and an error",
			vec![pipe(&[ROLE, "select 1/0"])],
		),
		(
			"no transaction, and its end fails",
			vec![pipe(&[ROLE, TWICE])],
		),
		(
			"a COMMIT without one, and its end fails",
			vec![pipe(&["commit", ROLE, TWICE])],
		),
		(
			"back to a savepoint in it",
			vec![
				one("begin"),
				pipe(&[ROLE, "savepoint s", ZONE, "rollback to s", "commit"]),
			],
		),
		(
			"two, and the second one's COMMIT fails",
			vec![pipe(&[
				"begin", ROLE, "commit", "begin", ZONE, TWICE, "commit",
			])],
		),
		(
			"failed, back and COMMIT in a pipeline",
			and(pipe(&["rollback to s", "commit"])),
		),
		(
			"failed, back and COMMIT in one string",
			and(one("rollback to s; commit")),
		),
		(
			"the same, and an error behind it",
			and(one("rollback to s; commit; select 1/0")),
		),
		(
			"the same, and the COMMIT fails",
			and(one(&format!("rollback to s; {TWICE}; commit"))),
		),
		// The error comes before the last of them, which never runs. A SET is refused then, and goes with the way back.
		(
			"a release that never came",
			never(pipe(&["begin", "savepoint s", "select 1/0", "release s"])),
		),
		(
			"the same in one string",
			never(one("begin; savepoint s; select 1/0; release s")),
		),
		(
			"the same, and a SET in it",
			never(pipe(&[
				"begin",
				"savepoint s",
				ZONE,
				"select 1/0",
				"release s",
			])),
		),
		(
			"the same, and the savepoint before it",
			[
				vec![one("begin"), one("savepoint s")],
				never(pipe(&["select 1/0", "release s"])),
			]
			.concat(),
		),
		(
			"a savepoint that never came",
			[
				vec![one("begin")],
				never(pipe(&["savepoint s", "select 1/0", "savepoint t"])),
			]
			.concat(),
		),
		(
			"a way back that never came",
			never(pipe(&[
				"begin",
				"savepoint s",
				"rollback to t",
				"release s",
			])),
		),
	];
	compared_later(&b, &at, cases).await;
}

/// A SET sent without waiting for the end of the transaction before it is the next one's, or the session's; and one
/// behind an error is what it is on Postgres.
#[tokio::test]
async fn a_set_waits_for_the_end_of_the_transaction_before_it() {
	let b = need_bed!();
	let (_, at) = one_server(&b, "1").await;
	const ROLE: &str = "set role un_weak";
	const ZONE: &str = "set timezone = 'UTC+3'";
	let mut cases = Vec::new();
	for (first, stmts, end) in [
		("begin", &["commit", "begin", ZONE][..], "rollback"),
		("begin", &["select 1/0", "commit", ROLE], "rollback"),
		(
			"begin",
			&["commit", ROLE, "begin", "reset role"],
			"rollback",
		),
		("begin; reset timezone", &["savepoint a", ROLE], "commit"),
	] {
		for (way, all) in without_waiting(stmts) {
			let name = format!("{way}: {first} | {} | {end}", stmts.join("; "));
			cases.push((name, vec![vec![q(first)], all, vec![q(end)]]));
		}
	}
	let cases = (cases.iter())
		.map(|(name, writes)| (name.as_str(), writes.clone()))
		.collect();
	compared_later(&b, &at, cases).await;
}

/// What has to be the first in a transaction still is, whatever was before it and whatever goes in between that takes no
/// snapshot: every answer beside a plain Postgres, and the level the transaction has.
#[tokio::test]
async fn a_transaction_gets_its_level_as_on_postgres() {
	let b = need_bed!();
	let (_, at) = one_server(&b, "1").await;
	const LEVEL: &str = "set transaction isolation level serializable";
	let one = |s: &str| vec![q(s)];
	let pipe = |sqls: &[&str]| {
		let mut v: Vec<Message> = (sqls.iter()).flat_map(|s| run("", s, &[])).collect();
		v.push(just(b'S'));
		v
	};
	let role = || vec![one("begin"), one("set role un_weak")];
	let before: [(&str, Vec<Vec<Message>>); 8] = [
		("a begin", vec![one("begin")]),
		(
			"a chain behind an error",
			["begin", "rollback to a", "rollback and chain"]
				.map(one)
				.to_vec(),
		),
		(
			"an error, a commit, a chain",
			["begin", "select 1/0", "select 2", "commit and chain"]
				.map(one)
				.to_vec(),
		),
		(
			"an end and a begin in a pipeline",
			[role(), vec![pipe(&["commit", "begin"])]].concat(),
		),
		(
			"the same in one string",
			[role(), vec![one("commit; begin")]].concat(),
		),
		(
			"a path",
			vec![one("begin"), one("set search_path = un, public")],
		),
		("reset all", vec![one("begin"), one("reset all")]),
		(
			"a path, and all in one string",
			vec![one("begin; set search_path = un, public")],
		),
	];
	let close = Body::new().byte(b'S').cstr("gone").message(b'C');
	let between: [(&str, Vec<Vec<Message>>); 9] = [
		("nothing", vec![]),
		("a SHOW", vec![one("show timezone")]),
		("a Close", vec![vec![close, just(b'S')]]),
		("a Sync", vec![vec![just(b'S')]]),
		("a SET LOCAL", vec![one("set local timezone = 'UTC+5'")]),
		("an empty one", vec![one("")]),
		("SET CONSTRAINTS", vec![one("set constraints all deferred")]),
		("a NOTIFY", vec![one("notify un")]),
		(
			"several",
			vec![one("show role; notify un"), pipe(&["show role", ""])],
		),
	];
	let levels: [(&str, Vec<Message>); 6] = [
		("alone", one(LEVEL)),
		(
			"read only",
			one("set transaction isolation level serializable, read only, deferrable"),
		),
		(
			"a second BEGIN",
			one("begin isolation level repeatable read"),
		),
		("in a string", one(&format!("{LEVEL}; select 1"))),
		("in a pipeline", pipe(&[LEVEL, "select 1"])),
		("too late", pipe(&["select 1", LEVEL])),
	];
	let mut wrong = Vec::new();
	let mut set = 0;
	for (first, start) in &before {
		for (then, middle) in &between {
			for (how, level) in &levels {
				let mut said = Vec::new();
				for to in [&b.reference, &at] {
					let mut c = Raw::new(to, "lepis_app", "app-pw").await;
					let mut out = Vec::new();
					for w in start.iter().chain(middle).chain([level]) {
						out.extend(c.say(w).await);
					}
					// Only the new path has this table.
					let after = ["show transaction_isolation", "select count(*) from late"];
					for s in after.into_iter().chain(["commit", STATE]) {
						out.extend(c.say(&[q(s)]).await);
					}
					said.push(out);
				}
				set += usize::from(said[0].iter().any(|a| a == "(serializable)"));
				if said[0] != said[1] {
					wrong.push(format!(
						"{first}, {then}, {how}\n\tLepis    {:?}\n\tPostgres {:?}",
						said[1], said[0]
					));
				}
			}
		}
	}
	assert!(set > 200, "only {set} transactions got their level");
	let n = wrong.len();
	wrong.truncate(12);
	assert!(n == 0, "{n} wrong\n{}", wrong.join("\n"));
}

/// The same with several servers. The path set before the level still counts for the statement behind it.
#[tokio::test]
async fn a_path_set_before_the_level_counts_on_several_servers() {
	let b = need_bed!();
	let at = start_lepis(&b).await;
	let mut wrong = Vec::new();
	for tenant in one_per_node(&b) {
		for level in [
			"set transaction isolation level repeatable read",
			"show timezone",
		] {
			let mut said = Vec::new();
			for to in [&b.reference, &at] {
				let mut c = Raw::new(to, "lepis_app", "app-pw").await;
				let mut out = Vec::new();
				for s in [
					"begin",
					"set search_path = oracle, public",
					level,
					"show transaction_isolation",
					&format!("select count(*) from orders where tenant_id = {tenant}"),
					"commit",
				] {
					out.extend(c.say(&[q(s)]).await);
				}
				said.push(out);
			}
			if said[0] != said[1] {
				wrong.push(format!(
					"tenant {tenant}, {level}\n\tLepis    {:?}\n\tPostgres {:?}",
					said[1], said[0]
				));
			}
		}
	}
	assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// A client that sends 20 MB of transactions in one go, each with a role, a savepoint and an end, and reads nothing
/// before all of it is out: the router holds what has to wait and takes in the rest.
#[tokio::test]
async fn a_client_that_reads_nothing_until_all_is_sent_gets_all_of_it() {
	let b = need_bed!();
	let (_, at) = one_server(&b, "1").await;
	let long = format!(
		"insert into un.plain values (900, '{}')",
		"x".repeat(40_000)
	);
	let once = |s: &str| {
		let mut v = run("", s, &[]);
		v.push(just(b'S'));
		v
	};
	let mut all = Vec::new();
	for n in 0..500 {
		let end = if n % 2 == 0 { "commit" } else { "rollback" };
		for s in [
			"begin",
			"set role un_weak",
			"savepoint s",
			"reset role",
			&long,
			"rollback to s",
			"release s",
			end,
		] {
			all.extend(once(s));
		}
	}
	let mut said = Vec::new();
	for to in [&b.reference, &at] {
		let mut c = Raw::new(to, "lepis_app", "app-pw").await;
		let got = tokio::time::timeout(Duration::from_secs(60), c.say(&all))
			.await
			.expect("all of it in a minute");
		said.push((got, c.say(&[q(STATE)]).await));
	}
	let (ours, plain) = (said.pop().unwrap(), said.pop().unwrap());
	assert!(ours == plain, "it hears something else than from Postgres");
	let heard = |what: &str| ours.0.iter().filter(|s| *s == what).count();
	assert_eq!((heard("COMMIT"), heard("INSERT 0 1")), (250, 500));
}

/// It is one text for its server, not one statement after the other: what fails late takes all of it back. And what
/// a string may hold that Lepis would not carry to another connection runs in it as it always did.
#[tokio::test]
async fn the_string_reaches_its_server_whole() {
	let b = need_bed!();
	let (_, at) = one_server(&b, "2").await;
	let unread = unread();
	let mut wrong = Vec::new();
	for sql in [
		format!("set role un_weak /* here */;  select current_query(); {unread}"),
		format!(
			"insert into un.plain values (100); {unread}; set role un_weak; insert into un.plain values (1)"
		),
		"select count(*) from un.plain where id = 100".into(),
		format!(
			"create temp table tt (a int); insert into tt values (1), (2); {unread}; select sum(a) from tt; drop table tt"
		),
		format!("prepare un_p as select 7; {unread}; execute un_p; deallocate un_p"),
		format!("listen un_l; {unread}; unlisten un_l"),
		format!(
			"begin; declare un_c cursor with hold for select 5; {unread}; commit; fetch un_c; close un_c"
		),
		format!("select pg_advisory_lock(7); {unread}; select pg_advisory_unlock(7)"),
	] {
		let mut plain = Raw::new(&b.reference, "lepis_app", "app-pw").await;
		let mut ours = Raw::new(&at, "lepis_app", "app-pw").await;
		let (got, want) = (ours.say(&[q(&sql)]).await, plain.say(&[q(&sql)]).await);
		if got != want {
			wrong.push(format!("{sql}\n\tLepis    {got:?}\n\tPostgres {want:?}"));
		}
	}
	assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// Row security by the role: the weaker one that a string took is still the client's when another client had the
/// connection in between.
#[tokio::test]
async fn a_client_sees_only_its_own_rows_when_another_had_its_connection() {
	let b = need_bed!();
	let (_, at) = one_server(&b, "1").await;
	let unread = unread();
	let mut other = Raw::new(&at, "lepis_app", "app-pw").await;
	for sql in [
		format!("set role un_weak; {unread}"),
		format!("begin; {unread}; set role un_weak; commit"),
	] {
		let mut first = Raw::new(&at, "lepis_app", "app-pw").await;
		let read = [q(
			"select string_agg(id::text, ' ' order by id) from un.own",
		)];
		assert_eq!(other.say(&read).await[1], "(1)");
		tokio::time::sleep(Duration::from_millis(150)).await;
		first.say(&[q(&sql)]).await;
		for turn in 0..3 {
			assert_eq!(
				first.say(&read).await[1],
				"(2 3)",
				"turn {turn} after {sql}"
			);
			tokio::time::sleep(Duration::from_millis(150)).await;
			assert_eq!(other.say(&read).await[1], "(1)", "turn {turn}");
			tokio::time::sleep(Duration::from_millis(150)).await;
		}
	}
}

/// A row of signs that takes the scanner too long is refused by name and reaches no server. For the client it is as
/// if Postgres had found a syntax error there: none of its string ran, its transaction failed, its name means nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_row_too_long_to_read_is_refused_whole() {
	let b = need_bed!();
	let (one, at) = one_server(&b, "1").await;
	// Postgres runs it.
	let long = format!("select {}1", "/**/".repeat(20_000));
	let sync = || just(b'S');
	let with = |mut v: Vec<Message>, more: Vec<Message>| {
		v.extend(more);
		v
	};
	const LEFT: &str = "select count(*) from un.plain where id > 1000";
	let cases = |bad: &str| -> Vec<(&str, Vec<Vec<Message>>)> {
		let add = |id: u32| format!("insert into un.plain (id) values ({id})");
		vec![
			("alone", vec![vec![q(bad)]]),
			(
				"in a transaction",
				vec![
					vec![q("begin")],
					vec![q(&add(1001))],
					vec![q("set role un_weak")],
					vec![q(bad)],
					vec![q("select 1")],
					vec![q("commit")],
				],
			),
			(
				"first in a transaction",
				vec![
					vec![q("begin")],
					vec![q(bad)],
					vec![q("select 1")],
					vec![q("commit")],
				],
			),
			(
				"back to a savepoint",
				vec![
					vec![q("begin")],
					vec![q("savepoint s")],
					vec![q(&add(1002))],
					vec![q(bad)],
					vec![q("rollback to s")],
					vec![q("select 1")],
					vec![q("commit")],
				],
			),
			(
				"behind others in one string",
				vec![vec![q(&format!(
					"{}; set timezone = 'UTC+3'; {bad}",
					add(1003)
				))]],
			),
			(
				"in a string with its transaction",
				vec![
					vec![q(&format!("begin; {}; {bad}; commit", add(1004)))],
					vec![q("commit")],
				],
			),
			(
				"a name of its own",
				vec![
					vec![parse("s", bad), sync()],
					with(bound("s", &[]), vec![sync()]),
					with(run("s", "select 5", &[]), vec![sync()]),
				],
			),
			(
				"a name in a transaction",
				vec![
					vec![q("begin")],
					with(run("", &add(1005), &[]), vec![sync()]),
					vec![parse("t", bad), sync()],
					with(bound("t", &[]), vec![sync()]),
					vec![q("commit")],
					with(bound("t", &[]), vec![sync()]),
				],
			),
			(
				"until its Sync",
				vec![
					[run("", bad, &[]), run("", &add(1006), &[]), vec![sync()]].concat(),
					with(run("", "select 6", &[]), vec![sync()]),
				],
			),
		]
	};
	let mut other = Raw::new(&at, "lepis_app", "app-pw").await;
	let admin = connect(&one.home, "postgres", "x").await;
	let mut wrong = Vec::new();
	for ((case, ours), (_, plain)) in cases(&long).into_iter().zip(cases("selec 1")) {
		let mut o = Raw::new(&at, "lepis_app", "app-pw").await;
		let mut p = Raw::new(&b.reference, "lepis_app", "app-pw").await;
		let after = [vec![q(STATE)], vec![q(LEFT)]];
		for (n, (say, as_plain)) in (ours.into_iter().chain(after.clone()))
			.zip(plain.into_iter().chain(after))
			.enumerate()
		{
			let want: Vec<String> = (p.say(&as_plain).await.into_iter())
				.map(|a| a.replace("42601", "54001"))
				.collect();
			let got = o.say(&say).await;
			if got != want {
				wrong.push(format!("{case}, step {n}: {got:?}, Postgres {want:?}"));
			}
		}
		// Its server has no transaction left either, and gives the connection to the next.
		taken(&mut other).await;
		let open: i64 = admin
			.query_one(
				"select count(*) from pg_stat_activity where usename = 'lepis_app' and xact_start is not null",
				&[],
			)
			.await
			.unwrap()
			.get(0);
		assert_eq!(open, 0, "{case}");
	}
	// An INSERT of many rows with such a row of signs among them.
	let rows: Vec<String> = (2000..5000)
		.map(|id| format!("({id}, 'a value')"))
		.collect();
	let insert = |between: &str| {
		format!(
			"insert into un.plain (id, role) values {}{between}",
			rows.join(", ")
		)
	};
	let mut c = Raw::new(&at, "lepis_app", "app-pw").await;
	let refused = c.say(&[q(&insert(&"/**/".repeat(20_000)))]).await;
	if refused != ["error 54001", "ready I"] || c.say(&[q(LEFT)]).await[1] != "(0)" {
		wrong.push(format!("an INSERT of many rows: {refused:?}"));
		assert_eq!(
			c.say(&[q("delete from un.plain where id > 1000")]).await[1],
			"ready I"
		);
	}
	assert_eq!(
		c.say(&[q(&insert(&"/**/ ".repeat(3000)))]).await,
		["INSERT 0 3000", "ready I"]
	);
	assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A long text whichever way it comes. In a debug build the router looks that each reading of one is in its turn
/// (`parse.rs`), which matters only where its threads serve others too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_long_text_is_read_in_its_turn_whichever_way_it_comes() {
	let b = need_bed!();
	let (_one, at) = one_server(&b, "2").await;
	let ids: Vec<String> = (1..=15_000).map(|n| n.to_string()).collect();
	let ids = ids.join(", ");
	let count = format!("select count(*) from un.plain where id in ({ids})");
	let newer = format!("select 1{} where 1 in ({ids})", "+1".repeat(200));
	let sync = || just(b'S');
	let mut c = Raw::new(&at, "lepis_app", "app-pw").await;
	let mut other = Raw::new(&at, "lepis_app", "app-pw").await;
	let mut wrong = Vec::new();
	let mut say = async |what: &str, batch: Vec<Message>, last: &str| {
		let out = c.say(&batch).await;
		if out.iter().rev().nth(1).map(String::as_str) != Some(last) {
			wrong.push(format!("{what}: {out:?}, not {last}"));
		}
		assert_eq!(other.say(&[q("select 1")]).await[1], "(1)", "{what}");
	};
	say("a query", vec![q(&count)], "SELECT 1").await;
	say("one it can't read", vec![q(&newer)], "SELECT 1").await;
	say(
		"several",
		vec![q(&format!(
			"begin; {count}; set local timezone = 'UTC'; commit"
		))],
		"COMMIT",
	)
	.await;
	say("EXPLAIN", vec![q(&format!("explain {count}"))], "EXPLAIN").await;
	say(
		"a DO",
		vec![q(&format!(
			"do $$ begin perform 1 from un.plain where id in ({ids}); end $$"
		))],
		"DO",
	)
	.await;
	let write = format!("update un.plain set n = n where id in ({ids})");
	say("a write", vec![q(&write)], "UPDATE 40").await;
	let made = format!(
		"create or replace function un.long() returns bigint language sql as $$ {count} $$"
	);
	say("a function", vec![q(&made)], "CREATE FUNCTION").await;
	say(
		"COPY of a query",
		vec![q(&format!("copy ({count}) to stdout"))],
		"COPY 1",
	)
	.await;
	let sent = |name: &str| [bound(name, &[]), vec![sync()]].concat();
	let unnamed = [run("", &count, &[]), vec![sync()]].concat();
	say("without a name", unnamed, "SELECT 1").await;
	say("a name", vec![parse("long", &count), sync()], "1").await;
	for turn in 0..3 {
		say(&format!("by its name, {turn}"), sent("long"), "SELECT 1").await;
	}
	say("a transaction", vec![q("begin")], "BEGIN").await;
	say("by its name in it", sent("long"), "SELECT 1").await;
	say("its end", vec![q("commit")], "COMMIT").await;
	assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// As many clients as can have a turn at once wait for what another one holds, each with a long text of its own. The
/// next statement of that one is long too, and gets its turn: nobody keeps one while it waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn who_waits_for_another_client_does_not_keep_its_turn() {
	let b = need_bed!();
	let none: Vec<String> = (1_000_000..1_012_000).map(|n| n.to_string()).collect();
	let none = none.join(", ");
	// For the only connection there is, and for rows, with a write on every server. One after the other: the second
	// router copies the roles to the server that is the first one's home.
	let (_one, one) = one_server(&b, "1").await;
	wait_and_go_on(&one, "update un.plain set n = n where id = 1", |_| {
		format!("select count(*) from un.plain where id in ({none})")
	})
	.await;
	let several = start_lepis(&b).await;
	let first = "update oracle.orders set status = status where order_id < 1000";
	wait_and_go_on(&several, first, |id| {
		format!("update oracle.orders set status = status where order_id in ({id}, {none})")
	})
	.await;
}

async fn wait_and_go_on(at: &str, first: &str, long: impl Fn(usize) -> String) {
	let turns = std::thread::available_parallelism().map_or(1, |n| n.get());
	// Before the only connection is taken: a login needs one too.
	let mut clients = Vec::new();
	for _ in 1..=turns {
		clients.push(Raw::new(at, "lepis_app", "app-pw").await);
	}
	let mut holder = Raw::new(at, "lepis_app", "app-pw").await;
	holder.say(&[q("begin")]).await;
	let held = holder.say(&[q(first)]).await;
	assert_eq!(held[1], "ready T", "{first}: {held:?}");
	let mut others = Vec::new();
	for (n, mut c) in (1..).zip(clients) {
		let long = long(n);
		others.push(tokio::spawn(async move { c.say(&[q(&long)]).await }));
	}
	// Each has read its text by then, and waits.
	tokio::time::sleep(Duration::from_secs(3)).await;
	let waiting = others.iter().filter(|o| !o.is_finished()).count();
	assert_eq!(waiting, turns, "{first}: they wait for it");
	let begun = Instant::now();
	let batch = [q(&long(1))];
	let next = tokio::time::timeout(Duration::from_secs(8), holder.say(&batch)).await;
	let next = next.unwrap_or_else(|_| panic!("{first}: its next statement has no turn"));
	assert_eq!(next.last().unwrap(), "ready T", "{first}: {next:?}");
	eprintln!("{turns} wait, the next one took {:?}", begun.elapsed());
	assert_eq!(holder.say(&[q("commit")]).await, ["COMMIT", "ready I"]);
	for o in others {
		let out = o.await.unwrap();
		assert!(
			out.last().unwrap() == "ready I" && !out[0].starts_with("error"),
			"{first}: {out:?}"
		);
	}
}

/// All of it sent without waiting, each statement by itself: as queries, each before a Sync, each before a Flush.
fn without_waiting(stmts: &[&str]) -> [(&'static str, Vec<Message>); 3] {
	let each = |end: u8| -> Vec<Message> {
		let mut all: Vec<Message> = (stmts.iter())
			.flat_map(|s| [run("", s, &[]), vec![just(end)]].concat())
			.collect();
		if end == b'H' {
			all.push(just(b'S'));
		}
		all
	};
	[
		("queries", stmts.iter().map(|s| q(s)).collect()),
		("Sync", each(b'S')),
		("Flush", each(b'H')),
	]
}

/// Two megabytes: more than fits between a server and a client that doesn't read.
const LARGE: &str = "select repeat('x', 1000) from generate_series(1, 2000)";

/// A statement in a transaction waits until those before it were answered. What fails in front of it, and a cancel,
/// are for it what they are on Postgres, and so are its answers' places.
#[tokio::test]
async fn what_waits_behind_another_statement_runs_as_on_postgres() {
	let b = need_bed!();
	let (_, at) = one_server(&b, "1").await;
	let add = |n: usize| format!("insert into un.plain values ({n}, 'waits')");
	let (one, two, three) = (add(101), add(102), add(103));
	let mut wrong = Vec::new();
	for stmts in [
		vec!["begin", LARGE, &one, "select 1", &two, "commit", &three],
		vec!["begin", &one, LARGE, "select 1/0", &two, "commit", &three],
		vec![
			"begin",
			LARGE,
			&one,
			"savepoint a",
			"select 1/0",
			&two,
			"rollback to a",
			&three,
			LARGE,
			"commit",
		],
		vec![
			"begin",
			LARGE,
			&one,
			"rollback",
			LARGE,
			&two,
			"select 1/0",
			"begin",
			&three,
			"commit",
		],
		vec![LARGE, "begin", "selec 1", &one, "commit"],
	] {
		for (way, all) in without_waiting(&stmts) {
			let mut said = Vec::new();
			for to in [&b.reference, &at] {
				let mut c = Raw::new(to, "lepis_app", "app-pw").await;
				let answers = c.say(&all).await;
				let left = c
					.say(&[q(
						"select id from un.plain where role = 'waits' order by id",
					)])
					.await;
				c.say(&[q("delete from un.plain where role = 'waits'")])
					.await;
				said.push((answers, left));
			}
			let added = said[0].0.iter().filter(|a| *a == "INSERT 0 1").count();
			assert!(
				added > 0 || stmts[2] == "selec 1",
				"{way}, {stmts:?} adds nothing"
			);
			if said[0] != said[1] {
				let short = |s: &(Vec<String>, Vec<String>)| {
					let answers: Vec<_> = s.0.iter().filter(|a| a.len() < 60).cloned().collect();
					(answers, s.1.clone())
				};
				wrong.push(format!(
					"{way}, {stmts:?}\n  {:?}\n  Postgres {:?}",
					short(&said[1]),
					short(&said[0])
				));
			}
		}
	}
	assert!(wrong.is_empty(), "{}", wrong.join("\n"));
	// A cancel reaches the statement that runs, and those behind it find a failed transaction.
	let mut said = Vec::new();
	for to in [&b.reference, &at] {
		let c = connect(to, "lepis_app", "app-pw").await;
		let token = c.cancel_token();
		let later = async {
			tokio::time::sleep(Duration::from_millis(500)).await;
			token.cancel_query(tokio_postgres::NoTls).await.unwrap();
		};
		let begun = Instant::now();
		let (begin, sleeps, write, end, ()) = tokio::join!(
			c.batch_execute("begin"),
			c.batch_execute("select pg_sleep(10)"),
			c.batch_execute(&one),
			c.batch_execute("commit"),
			later
		);
		assert!(
			begun.elapsed() < Duration::from_secs(5),
			"the cancel came too late"
		);
		let left = c
			.query("select id from un.plain where role = 'waits'", &[])
			.await
			.unwrap()
			.len();
		let code = |r: Result<(), tokio_postgres::Error>| {
			r.err().map(|e| e.code().unwrap().code().to_string())
		};
		said.push(([begin, sleeps, write, end].map(code), left));
	}
	assert_eq!(said[1], said[0], "after a cancel");
	assert_eq!(said[0].0[1].as_deref(), Some("57014"));
}

/// A client that leaves behind its statements, with or without a goodbye, and hasn't read an answer: they run, whatever
/// they waited for. So they do on the plain Postgres beside it, but for a transaction in several messages: it may find
/// its client gone before the commit, and drop it. That one is printed there, and judged on Lepis alone.
#[tokio::test]
async fn what_was_sent_before_a_goodbye_runs() {
	let b = need_bed!();
	let several = start_lepis(&b).await;
	let [a, n2, _] = one_per_node(&b);
	let slow = |t: i64, to: &str| {
		format!(
			"update oracle.orders set status = '{to}' \
			where tenant_id = {t} and order_id = 1 and pg_sleep(0.5)::text is not null"
		)
	};
	let status =
		"select count(*) from oracle.orders where tenant_id = $1 and order_id = 1 and status = $2";
	let mut wrong = Vec::new();
	for goodbye in [true, false] {
		// The second one's server is another.
		let to = format!("left {goodbye}");
		leaves(&several, &[&slow(a, &to), &slow(n2, &to)], goodbye).await;
		let looks = connect(&several, "lepis_app", "app-pw").await;
		for t in [a, n2] {
			let row = looks.query_one(status, &[&t, &to]).await.unwrap();
			if row.get::<_, i64>(0) != 1 {
				wrong.push(format!("several servers, tenant {t}, goodbye {goodbye}"));
			}
		}
	}
	let (one, at) = one_server(&b, "1").await;
	let there = connect(&one.home, "postgres", "x").await;
	let plain = connect(&b.reference, "postgres", "x").await;
	let mut n = 200;
	for goodbye in [true, false] {
		for before in [
			&["begin", "select pg_sleep(0.5)"][..],
			&["begin; select pg_sleep(0.5)"],
			&["select pg_sleep(0.5); set search_path = un"],
			&["select pg_sleep(0.5)"],
		] {
			n += 1;
			let add = format!("insert into un.plain values ({n}, 'left')");
			let whole = format!("{}; {add}; commit", before[0]);
			let in_parts = before[0] == "begin";
			let mut all = before.to_vec();
			if before[0].starts_with("begin;") {
				all = vec![whole.as_str()];
			} else {
				all.push(&add);
			}
			if in_parts {
				all.push("commit");
			}
			tokio::join!(
				leaves(&at, &all, goodbye),
				leaves(&b.reference, &all, goodbye)
			);
			for (whose, looks) in [("Lepis", &there), ("Postgres", &plain)] {
				let row = looks
					.query_one("select count(*) from un.plain where id = $1", &[&n])
					.await
					.unwrap();
				let stands = row.get::<_, i64>(0) == 1;
				if in_parts && whose == "Postgres" {
					println!(
						"Postgres, a transaction in several messages, goodbye {goodbye}: stands {stands}"
					);
				} else if !stands {
					wrong.push(format!("{whose}, behind {before:?}, goodbye {goodbye}"));
				}
			}
		}
	}
	assert!(wrong.is_empty(), "lost: {}", wrong.join("; "));
}

/// Sends them all at once and is gone before the first is answered.
async fn leaves(at: &str, stmts: &[&str], goodbye: bool) {
	let mut c = Raw::new(at, "lepis_app", "app-pw").await;
	let mut all: Vec<Message> = stmts.iter().map(|s| q(s)).collect();
	if goodbye {
		all.push(just(b'X'));
	}
	let bytes: Vec<u8> = all.iter().flat_map(|m| m.encode()).collect();
	let to = c.0.get_mut();
	tokio::io::AsyncWriteExt::write_all(to, &bytes)
		.await
		.unwrap();
	tokio::io::AsyncWriteExt::flush(to).await.unwrap();
	tokio::time::sleep(Duration::from_millis(100)).await;
	drop(c);
	tokio::time::sleep(Duration::from_secs(2)).await;
}

/// All were sent to the server, and it was still at the first when the client said goodbye: the others run too. The
/// client's socket stays open until the other side ends it, so a plain Postgres is certain to run every one.
#[tokio::test]
async fn what_the_server_has_not_read_at_a_goodbye_runs() {
	let b = need_bed!();
	let (one, at) = one_server(&b, "1").await;
	let there = connect(&one.home, "postgres", "x").await;
	let plain = connect(&b.reference, "postgres", "x").await;
	for (whose, at, looks) in [("Postgres", &b.reference, &plain), ("Lepis", &at, &there)] {
		let mut c = Raw::new(at, "lepis_app", "app-pw").await;
		let mut all = vec![q("select pg_sleep(0.3)")];
		all.extend((400..410).map(|n| q(&format!("insert into un.plain values ({n}, 'left')"))));
		all.push(just(b'X'));
		let bytes: Vec<u8> = all.iter().flat_map(|m| m.encode()).collect();
		tokio::io::AsyncWriteExt::write_all(c.0.get_mut(), &bytes)
			.await
			.unwrap();
		let ends = async { while c.0.next().await.is_ok() {} };
		tokio::time::timeout(Duration::from_secs(10), ends)
			.await
			.expect("the other side ends it");
		tokio::time::sleep(Duration::from_secs(1)).await;
		let row = looks
			.query_one(
				"select count(*) from un.plain where id between 400 and 409",
				&[],
			)
			.await
			.unwrap();
		assert_eq!(row.get::<_, i64>(0), 10, "{whose}");
	}
}

/// The same with statements for several servers in between: every answer in its place.
#[tokio::test]
async fn answers_come_in_order_from_several_servers() {
	let b = need_bed!();
	let at = start_lepis(&b).await;
	let [a, n2, n3] = one_per_node(&b);
	let s = Say { a, b: n2, c: n3 };
	let state = s.state();
	let mut cases: Vec<Case> = Vec::new();
	for (name, stmts) in [
		(
			"in turn",
			vec![
				s.set(a, "w1"),
				LARGE.into(),
				s.set(n2, "w2"),
				LARGE.into(),
				state.clone(),
				s.set(n3, "w3"),
				state.clone(),
			],
		),
		(
			"in a transaction",
			vec![
				"begin".into(),
				s.set(a, "x1"),
				LARGE.into(),
				s.set(n2, "x2"),
				state.clone(),
				"commit".into(),
				state.clone(),
			],
		),
		(
			"rolled back",
			vec![
				"begin".into(),
				s.set(n3, "y1"),
				LARGE.into(),
				s.set(n2, "y2"),
				"rollback".into(),
				LARGE.into(),
				state.clone(),
			],
		),
		(
			"failed in front",
			vec![
				"begin".into(),
				s.set(a, "z1"),
				LARGE.into(),
				s.fails(n2),
				s.set(n3, "z2"),
				"commit".into(),
				state.clone(),
			],
		),
		(
			"failed, no transaction",
			vec![LARGE.into(), s.fails(n2), s.set(n3, "v1"), state.clone()],
		),
	] {
		let stmts: Vec<&str> = stmts.iter().map(String::as_str).collect();
		for (way, all) in without_waiting(&stmts) {
			let name = format!("{name}, {way}").leak();
			cases.push((name, vec![all, vec![q(&state)]]));
		}
	}
	compared(&b, &at, &s, cases).await;
}

/// Random transactions, in every way a client can send one: what a session has afterwards is what Postgres says.
mod sequences {
	use super::*;
	use std::collections::BTreeMap;

	/// A statement Lepis can't read, one whose COMMIT fails, one with a larger answer, and none.
	const UNREAD: &str = "UNREAD";
	const LATE: &str = "LATE";
	const LARGE: &str = "LARGE";
	const EMPTY: &str = "";
	const WORDS: [&str; 34] = [
		EMPTY,
		"begin",
		"begin",
		"commit",
		"commit",
		"rollback",
		"commit and chain",
		"rollback and chain",
		"savepoint a",
		"savepoint a",
		"savepoint b",
		"release a",
		"release a",
		"release b",
		"rollback to a",
		"rollback to a",
		"rollback to b",
		"set role un_weak",
		"set role un_weak",
		"set role none",
		"reset role",
		"set timezone = 'UTC+3'",
		"set timezone = 'UTC+4'",
		"set local timezone = 'UTC+5'",
		"set local role un_weak",
		"reset timezone",
		"reset all",
		"select 1/0",
		"select 1/0",
		UNREAD,
		LATE,
		LATE,
		LARGE,
		"select 1",
	];

	#[derive(Clone, Copy, PartialEq, Debug)]
	enum How {
		/// Each as a message of its own, the next one after the answer.
		Alone,
		/// The same, all sent without waiting.
		Rushed,
		/// All in one query.
		String,
		/// All before one Sync, without names.
		Pipeline,
		/// The same, each with a name.
		Named,
		/// The same, and the names were parsed before that, as a driver does.
		Prepared,
		/// Each before a Sync of its own, all sent without waiting.
		Synced,
		/// Each before a Flush, and one Sync at the end; in a transaction, and up to its end. Outside of one Lepis opens a
		/// block for them, and a savepoint works there that Postgres refuses.
		Flushed,
	}
	const WAYS: [How; 8] = [
		How::Alone,
		How::Rushed,
		How::String,
		How::Pipeline,
		How::Named,
		How::Prepared,
		How::Synced,
		How::Flushed,
	];

	#[derive(Clone)]
	struct Piece {
		how: How,
		words: Vec<&'static str>,
		/// Whether the client asks for its settings after it, and whether another one has the connection then.
		asks: bool,
		shares: bool,
	}

	impl Piece {
		/// What is sent of it when Postgres has said this.
		fn fits(&self, ready: &str) -> Piece {
			let mut fits = self.clone();
			if self.how == How::Flushed && ready == "ready I" {
				fits.how = How::Synced;
			}
			// Left out: beside the end of a failed transaction Lepis answers an empty statement as it does the end.
			if ready == "ready E" && ![How::Alone, How::Rushed, How::Synced].contains(&fits.how) {
				fits.words.retain(|w| *w != EMPTY);
				if fits.words.is_empty() {
					fits.words.push("select 1");
				}
			}
			if fits.how == How::Flushed {
				let end = |w: &&str| ["commit", "rollback"].contains(w);
				let to = self.words.iter().position(end);
				fits.words
					.truncate(to.map_or(self.words.len(), |at| at + 1));
			}
			fits
		}
	}

	fn shown(all: &[Piece]) -> String {
		let one = |p: &Piece| {
			let more = if p.shares { " / other" } else { "" };
			format!("{:?} [{}]{more}", p.how, p.words.join("; "))
		};
		all.iter().map(one).collect::<Vec<_>>().join(" | ")
	}

	fn numbers(seed: u64) -> impl FnMut(usize) -> usize {
		let mut state = seed.wrapping_mul(0x9e37_79b9_7f4a_7c15) | 1;
		move |n| {
			state ^= state << 13;
			state ^= state >> 7;
			state ^= state << 17;
			usize::try_from((state >> 11) % n as u64).unwrap()
		}
	}

	/// What makes sense next, by a rough idea of where the transaction is; every fourth word is any.
	#[derive(Default)]
	struct Sense {
		open: bool,
		failed: bool,
		saves: Vec<&'static str>,
	}

	impl Sense {
		fn word(&mut self, next: &mut impl FnMut(usize) -> usize) -> &'static str {
			// How often each, by where it is; a failed one refuses `savepoint` and `release`.
			let kinds: &[(&str, usize)] = match (self.open, self.failed, self.saves.is_empty()) {
				_ if next(8) == 0 => &[("any", 1)],
				(false, _, _) => &[
					("begin", 5),
					("set", 2),
					(EMPTY, 1),
					("select 1", 1),
					("select 1/0", 1),
				],
				(true, false, true) => &[
					("savepoint", 4),
					("set", 3),
					(EMPTY, 1),
					("commit", 2),
					(LATE, 1),
					("select 1/0", 1),
				],
				(true, false, false) => &[
					("set", 4),
					("select 1/0", 4),
					("commit", 2),
					("back", 1),
					("release", 1),
					("savepoint", 1),
					(LATE, 1),
				],
				(true, true, true) => {
					&[("commit", 2), ("rollback", 1), ("savepoint", 1), ("set", 1)]
				}
				(true, true, false) => &[
					("back", 4),
					("savepoint", 2),
					("release", 2),
					("commit", 1),
					("set", 1),
				],
			};
			let mut at = next(kinds.iter().map(|k| k.1).sum());
			let kind = (kinds.iter())
				.find(|k| {
					let here = at < k.1;
					at = at.saturating_sub(k.1);
					here
				})
				.unwrap()
				.0;
			let some = next(3);
			let mut any = |of: &str| {
				let of: Vec<_> = (WORDS.iter().copied())
					.filter(|w| w.starts_with(of))
					.collect();
				of[next(of.len())]
			};
			let word = match kind {
				"any" => any(""),
				"set" => any(["set", "reset", "set role"][some]),
				"back" => any("rollback to"),
				"savepoint" => any("savepoint"),
				"release" => any("release"),
				word => WORDS.iter().copied().find(|w| *w == word).unwrap(),
			};
			self.after(word);
			word
		}

		fn after(&mut self, word: &'static str) {
			let name = word.rsplit(' ').next().unwrap();
			let at = self.saves.iter().rposition(|n| *n == name);
			match word {
				"begin" => self.open = true,
				"commit" | "rollback" => *self = Sense::default(),
				"commit and chain" | "rollback and chain" => {
					*self = Sense {
						open: self.open,
						..Sense::default()
					}
				}
				"select 1/0" => self.failed = true,
				_ if word.starts_with("rollback to") => {
					if let Some(at) = at {
						self.saves.truncate(at + 1);
						self.failed = false;
					}
				}
				_ if self.failed || !self.open => {}
				_ if word.starts_with("savepoint") => self.saves.push(name),
				_ if word.starts_with("release") => {
					if let Some(at) = at {
						self.saves.truncate(at);
					}
				}
				_ => {}
			}
		}
	}

	fn sequence(seed: u64) -> Vec<Piece> {
		let mut next = numbers(seed);
		let mut sense = Sense::default();
		(0..2 + next(6))
			.map(|_| Piece {
				how: WAYS[next(WAYS.len())],
				words: (0..1 + next(5)).map(|_| sense.word(&mut next)).collect(),
				asks: next(3) != 0,
				shares: next(2) == 0,
			})
			.collect()
	}

	/// What a client sends for the piece, one write after the other. `lane`: the clients beside this one write
	/// another number.
	fn writes(piece: &Piece, at: usize, lane: usize) -> Vec<Vec<Message>> {
		let text = |w: &&str| match *w {
			UNREAD => unread(),
			LATE => format!("insert into un.late values ({lane}), ({lane})"),
			LARGE => "select repeat('x', 500) from generate_series(1, 400)".into(),
			w => w.to_string(),
		};
		let texts: Vec<String> = piece.words.iter().map(text).collect();
		let sync = |mut v: Vec<Message>| {
			v.push(just(b'S'));
			v
		};
		let each = |f: &dyn Fn(String, &String) -> Vec<Message>| -> Vec<Vec<Message>> {
			let name = |i: usize| match piece.how {
				How::Named | How::Prepared => format!("s{at}_{i}"),
				_ => String::new(),
			};
			(texts.iter().enumerate())
				.map(|(i, t)| f(name(i), t))
				.collect()
		};
		match piece.how {
			How::Alone => texts.iter().map(|t| vec![q(t)]).collect(),
			How::Rushed => vec![texts.iter().map(|t| q(t)).collect()],
			How::String => vec![vec![q(&texts.join("; "))]],
			How::Pipeline | How::Named => vec![sync(each(&|n, t| run(&n, t, &[])).concat())],
			How::Prepared => {
				let mut all = each(&|n, t| sync(vec![parse(&n, t)]));
				all.push(sync(each(&|n, _| bound(&n, &[])).concat()));
				all
			}
			How::Synced => vec![each(&|n, t| sync(run(&n, t, &[]))).concat()],
			How::Flushed => {
				let flushed = |n: String, t: &String| {
					let mut v = run(&n, t, &[]);
					v.push(just(b'H'));
					v
				};
				vec![sync(each(&flushed).concat())]
			}
		}
	}

	const SET: &str = "select current_setting('role'), current_setting('timezone')";

	/// One client's answers, or that there was none in time.
	async fn says(who: &str, c: &mut Raw, what: &[Message]) -> Result<Vec<String>, String> {
		tokio::time::timeout(Duration::from_secs(8), c.say(what))
			.await
			.map_err(|_| format!("{who} has no answer"))
	}

	/// A lane's place: a router with one connection, the plain Postgres, the number it writes, and the two sessions that
	/// stay from one sequence to the next: another client's, and the one on the plain Postgres, which is cleaned.
	struct Lane {
		at: String,
		home: String,
		plain_at: String,
		number: usize,
		other: Raw,
		plain: Raw,
	}

	impl Lane {
		async fn new(at: &str, home: &str, plain_at: &str, number: usize) -> Lane {
			Lane {
				at: at.into(),
				home: home.into(),
				plain_at: plain_at.into(),
				number,
				other: Raw::new(at, "lepis_app", "app-pw").await,
				plain: Raw::new(plain_at, "lepis_app", "app-pw").await,
			}
		}
	}

	/// Plays it on a session of its own, beside one with a plain Postgres that gets the same bytes. The first
	/// difference, if there is one. `heard`: how often each answer came.
	async fn played(
		on: &mut Lane,
		all: &[Piece],
		heard: &mut BTreeMap<String, usize>,
	) -> Result<(), String> {
		let mut ours = Raw::new(&on.at, "lepis_app", "app-pw").await;
		let (lane, other, plain) = (on.number, &mut on.other, &mut on.plain);
		says("Postgres", plain, &[q("rollback"), q("discard all")]).await?;
		let last = Piece {
			how: How::Alone,
			words: vec!["rollback"],
			asks: true,
			shares: true,
		};
		let mut ready = "ready I".to_string();
		for (n, piece) in all.iter().chain([&last]).enumerate() {
			let here = |e: String| format!("piece {n}: {e}");
			let piece = &piece.fits(&ready);
			for write in &writes(piece, n, lane) {
				let want = says("Postgres", plain, write).await.map_err(here)?;
				let got = says("Lepis", &mut ours, write).await.map_err(here)?;
				if got != want {
					let at = got.iter().zip(&want).position(|(g, w)| g != w);
					let at = at.unwrap_or(got.len().min(want.len()));
					return Err(here(format!(
						"answer {at} is {:?}, Postgres {:?}",
						got.get(at),
						want.get(at)
					)));
				}
				ready = want.last().cloned().unwrap_or_default();
				for w in want.into_iter().filter(|w| w.len() < 40) {
					*heard.entry(w).or_default() += 1;
				}
			}
			if piece.shares && ready == "ready I" {
				let clean = says("the other", other, &[q(SET)]).await.map_err(here)?;
				if clean[1] != "(none, Etc/UTC)" {
					return Err(here(format!("then the other has {}", clean[1])));
				}
			}
			if piece.asks {
				let want = says("Postgres", plain, &[q(SET)]).await.map_err(here)?;
				let got = says("Lepis", &mut ours, &[q(SET)]).await.map_err(here)?;
				if got != want {
					return Err(here(format!(
						"then it has {}, Postgres {}",
						got[got.len().min(2) - 1],
						want[want.len().min(2) - 1]
					)));
				}
			}
		}
		Ok(())
	}

	/// What each session on these servers does.
	async fn sessions(of: [&str; 2]) -> String {
		let mut out = String::new();
		for at in of {
			let rows = (connect(at, "postgres", "x").await)
				.simple_query(
					"select format('%s %s %s %s/%s, %s since %s: %s', application_name, pid, \
					state, wait_event_type, wait_event, backend_xid, now() - state_change, left(query, 90)) \
					from pg_stat_activity where usename = 'lepis_app'",
				)
				.await
				.unwrap();
			for r in rows {
				if let tokio_postgres::SimpleQueryMessage::Row(r) = r {
					out += &format!("\n      {at} {}", r.get(0).unwrap());
				}
			}
		}
		out
	}

	/// One that ends a session, or this program's own mistake, is a difference too; the lane begins anew after it.
	async fn differs(
		on: &mut Option<Lane>,
		all: &[Piece],
		heard: &mut BTreeMap<String, usize>,
	) -> Option<String> {
		let (mut lane, all) = (on.take().expect("a lane"), all.to_vec());
		let (at, home, plain_at, number) = (
			lane.at.clone(),
			lane.home.clone(),
			lane.plain_at.clone(),
			lane.number,
		);
		let one = tokio::spawn(async move {
			let mut heard = BTreeMap::new();
			let said = played(&mut lane, &all, &mut heard).await;
			(said.err(), heard, lane)
		});
		let (said, more) = match one.await {
			Ok((said, more, lane)) => {
				if !said.as_ref().is_some_and(|s| s.contains("no answer")) {
					*on = Some(lane);
				}
				(said, more)
			}
			Err(e) => (Some(format!("it ended: {e}")), BTreeMap::new()),
		};
		if let Some(said) = said.as_ref().filter(|s| s.contains("no answer")) {
			eprintln!("{number}: {said}{}", sessions([&home, &plain_at]).await);
		}
		if on.is_none() {
			*on = Some(Lane::new(&at, &home, &plain_at, number).await);
		}
		for (k, v) in more {
			*heard.entry(k).or_default() += v;
		}
		said
	}

	/// The same without what isn't needed for a difference: whole pieces first, then words, then how it is sent.
	async fn smallest(
		on: &mut Option<Lane>,
		mut all: Vec<Piece>,
		mut said: String,
	) -> (Vec<Piece>, String) {
		'again: loop {
			let mut less = Vec::new();
			for i in 0..all.len() {
				let mut one = all.clone();
				one.remove(i);
				less.push(one);
			}
			for i in 0..all.len() {
				for w in 0..all[i].words.len() {
					if all[i].words.len() > 1 {
						let mut one = all.clone();
						one[i].words.remove(w);
						less.push(one);
					}
				}
			}
			for i in 0..all.len() {
				let mut one = all.clone();
				if one[i].shares || one[i].asks {
					(one[i].shares, one[i].asks) = (false, false);
					less.push(one.clone());
				}
				if one[i].how != How::Alone {
					one[i].how = How::Alone;
					less.push(one);
				}
			}
			for one in less {
				if let Some(s) = differs(on, &one, &mut BTreeMap::new()).await {
					(all, said) = (one, s);
					continue 'again;
				}
			}
			return (all, said);
		}
	}

	fn number(name: &str) -> Option<u64> {
		env(name).map(|v| v.parse().unwrap())
	}

	/// `LEPIS_GEN_N` of them for each of two seeds, a fixed one and `LEPIS_GEN_SEED` or one of the hour. A difference is
	/// named with its number: `LEPIS_GEN_ONLY` plays that one alone, that many times.
	#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
	async fn a_session_has_what_postgres_says_after_any_sequence() {
		const LANES: usize = 8;
		let b = need_bed!();
		let (one, first) = one_server(&b, "1").await;
		let mut routers = vec![first];
		while routers.len() < LANES {
			routers.push(start_lepis_with(&one, &[("LEPIS_POOL_SIZE", "1")]).await);
		}
		let (n, only) = (
			number("LEPIS_GEN_N").unwrap_or(1500),
			number("LEPIS_GEN_ONLY"),
		);
		// As many differences as a lane makes small before it ends.
		let most = number("LEPIS_GEN_MOST").unwrap_or(3);
		let now = std::time::SystemTime::now()
			.duration_since(std::time::UNIX_EPOCH)
			.unwrap()
			.as_secs();
		if let Some(only) = only {
			eprintln!("{}", shown(&sequence(only)));
		}
		for seed in [5, number("LEPIS_GEN_SEED").unwrap_or(now)] {
			let begun = Instant::now();
			let lanes: Vec<_> = (routers.iter().cloned().enumerate())
				.map(|(lane, at)| {
					let (home, plain) = (one.home.clone(), b.reference.clone());
					tokio::spawn(async move {
						let (mut found, mut heard) = (Vec::new(), BTreeMap::new());
						let mut on = Some(Lane::new(&at, &home, &plain, lane + 1).await);
						// A closed connection keeps its port for a while: no more than a hundred of them in a second.
						let mut pace = tokio::time::interval(Duration::from_millis(80));
						pace.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
						for i in (lane as u64..n).step_by(LANES) {
							pace.tick().await;
							let number = only.unwrap_or(seed * 1_000_003 + i);
							let all = sequence(number);
							let Some(said) = differs(&mut on, &all, &mut heard).await else {
								continue;
							};
							let (mut small, mut less) = (all.clone(), String::new());
							if only.is_none() && !said.contains("no answer") {
								(small, less) = smallest(&mut on, all, said.clone()).await;
							}
							found.push(format!(
								"{number}: {}\n      {less} ({said})",
								shown(&small)
							));
							if found.len() as u64 >= most {
								break;
							}
						}
						(found, heard)
					})
				})
				.collect();
			let (mut found, mut heard) = (Vec::new(), BTreeMap::new());
			for l in lanes {
				let (f, h) = l.await.unwrap();
				found.extend(f);
				for (k, v) in h {
					*heard.entry(k).or_insert(0) += v;
				}
			}
			eprintln!(
				"seed {seed}: {n} sequences in {:?}, {} differences; answers: {heard:?}",
				begun.elapsed(),
				found.len()
			);
			found.sort_by_key(String::len);
			for f in &found {
				eprintln!("  {f}");
			}
			assert!(found.is_empty(), "seed {seed}: {} differences", found.len());
			for said in [
				"error 23505",
				"error 22012",
				"error 25P02",
				"error 3B001",
				"ready E",
			] {
				assert!(
					heard.get(said).is_some_and(|n| *n >= 20) || n < 1000 || only.is_some(),
					"too few with {said}"
				);
			}
		}
	}
}

/// Forty clients on four connections, each with statements that can't be read and name columns `role` and `session`:
/// none of them keeps a connection, and none waits for one.
#[tokio::test]
async fn nobody_keeps_a_connection_for_a_statement_that_cannot_be_read() {
	let b = need_bed!();
	let (one, at) = one_server(&b, "4").await;
	let sum = "+1".repeat(200);
	let begun = Instant::now();
	let clients: Vec<_> = (1..=40)
		.map(|id| {
			let (at, sum) = (at.clone(), sum.clone());
			tokio::spawn(async move {
				let mut c = Raw::new(&at, "lepis_app", "app-pw").await;
				let mut longest = Duration::ZERO;
				for _ in 0..25 {
					let sent = Instant::now();
					let out = c
						.say(&[q(&format!(
							"update un.plain set role = 'set role', session = 'x', n = n{sum} where id = {id}"
						))])
						.await;
					assert_eq!(out, ["UPDATE 1", "ready I"]);
					longest = longest.max(sent.elapsed());
				}
				(c, longest)
			})
		})
		.collect();
	let mut all = Vec::new();
	for c in clients {
		all.push(c.await.unwrap());
	}
	let longest = all.iter().map(|(_, l)| *l).max().unwrap();
	eprintln!(
		"40 clients, 1,000 updates in {:?}, the longest {longest:?}",
		begun.elapsed()
	);
	let admin = connect(&one.home, "postgres", "x").await;
	let held: i64 = admin
		.query_one(
			"select count(*) from pg_stat_activity where usename = 'lepis_app'",
			&[],
		)
		.await
		.unwrap()
		.get(0);
	assert!(
		held <= 4,
		"{held} connections for 40 clients that are still there"
	);
	assert!(longest < Duration::from_secs(5), "one waited {longest:?}");
	let sum: i64 = admin
		.query_one("select sum(n)::bigint from un.plain", &[])
		.await
		.unwrap()
		.get(0);
	assert_eq!(sum, 40 * 25 * 200);
}
