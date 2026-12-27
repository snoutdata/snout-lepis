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

/// What a session has set, as a statement tells it.
const STATE: &str = "select session_user, current_setting('role'), current_setting('search_path'), \
	current_setting('timezone'), coalesce(current_setting('app.who', true), '')";

const MADE: &str = "drop schema if exists un cascade; drop role if exists un_weak; create role un_weak nologin; \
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
	let cases: Vec<(&str, Vec<Vec<lepis::wire::Message>>)> = vec![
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
	let mut other = Raw::new(&at, "lepis_app", "app-pw").await;
	let mut wrong = Vec::new();
	for (name, writes) in cases {
		let mut plain = Raw::new(&b.reference, "lepis_app", "app-pw").await;
		let mut ours = Raw::new(&at, "lepis_app", "app-pw").await;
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
