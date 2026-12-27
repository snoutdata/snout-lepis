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
use lepis::wire::Message;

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
