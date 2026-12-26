//! What a session says before any server has its transaction: Lepis answers a BEGIN itself and sends it with the
//! first statement. Everything that may stand there, in every way a driver sends it, with one server and with
//! three, is answered as a plain Postgres answers it, and does what it does there. Before 0.1.40 a SAVEPOINT
//! was answered and reached no server: what named it later failed, and the transaction with it.
//!
//! Needs `LEPIS_IT_HOME`, `LEPIS_IT_DATA_NODES` and `LEPIS_ORACLE_REFERENCE` (`scripts/it.sh`,
//! `LEPIS_IT_ONLY=cluster_first`). Skips without.

#[macro_use]
mod common;

use common::raw::*;
use common::*;
use lepis::wire::{Body, Message};

/// The app's own table and one whose key is checked late when it is told to, on the main server alone.
const MADE: &str = "drop schema if exists sv cascade; create schema sv authorization lepis_app; set role lepis_app; \
	create table sv.t (id bigint primary key); create table sv.late (id bigint primary key deferrable)";

fn s(sql: &str) -> Vec<Message> {
	vec![q(sql)]
}

fn put(i: i64) -> Vec<Message> {
	s(&format!("insert into sv.t values ({i})"))
}

fn all() -> Vec<Message> {
	s("select string_agg(id::text, ' ' order by id) from sv.t")
}

/// Parse, Bind, Execute and a Sync, unnamed, as most drivers send a statement without values.
fn once(sql: &str) -> Vec<Message> {
	together(&[sql])
}

/// Several of them before one Sync.
fn together(sqls: &[&str]) -> Vec<Message> {
	let mut v: Vec<Message> = sqls.iter().flat_map(|x| run("", x, &[])).collect();
	v.push(just(b'S'));
	v
}

/// Prepared under a name, and its Sync.
fn asks(name: &str, sql: &str) -> Vec<Message> {
	let describe = Body::new().byte(b'S').cstr(name).message(b'D');
	vec![parse(name, sql), describe, just(b'S')]
}

fn runs(name: &str) -> Vec<Message> {
	let mut v = bound(name, &[]);
	v.push(just(b'S'));
	v
}

/// A setting of the app's own, the same whether the session's server ever heard of it or not.
fn own(name: &str) -> Vec<Message> {
	s(&format!(
		"select coalesce(current_setting('{name}', true), '')"
	))
}

fn cases() -> Vec<Case> {
	let level = || s("show transaction_isolation");
	vec![
		(
			"a savepoint, released",
			vec![
				s("begin"),
				s("savepoint a"),
				put(1),
				s("release savepoint a"),
				s("commit"),
				all(),
			],
		),
		(
			"a savepoint, taken back",
			vec![
				s("begin"),
				s("savepoint a"),
				put(1),
				s("rollback to savepoint a"),
				put(2),
				s("release a"),
				s("commit"),
				all(),
			],
		),
		(
			"savepoints in one another, and two of one name",
			vec![
				s("begin"),
				s("savepoint a"),
				s("savepoint b"),
				s("savepoint a"),
				put(3),
				s("rollback to a"),
				s("release a"),
				put(4),
				s("rollback to b"),
				put(5),
				s("release a"),
				s("commit"),
				all(),
			],
		),
		(
			"a savepoint used up before anything ran",
			vec![
				s("begin"),
				s("savepoint a"),
				s("savepoint b"),
				s("rollback to a"),
				s("release a"),
				put(6),
				s("commit"),
				all(),
			],
		),
		(
			"a savepoint released, or gone with one before it",
			vec![
				s("begin"),
				s("savepoint a"),
				s("release a"),
				s("rollback to a"),
				all(),
				s("rollback"),
				s("begin"),
				s("savepoint a"),
				s("savepoint b"),
				s("rollback to a"),
				s("release b"),
				s("commit"),
				all(),
			],
		),
		(
			"a savepoint that is not there",
			vec![
				s("begin"),
				s("release nosuch"),
				all(),
				s("rollback"),
				s("begin"),
				s("savepoint a"),
				s("commit"),
				s("begin"),
				s("rollback to a"),
				s("rollback"),
			],
		),
		(
			"a savepoint with a name of its own",
			vec![
				s("begin"),
				s("savepoint \"A b\""),
				s("savepoint Upper"),
				put(7),
				s("rollback to upper"),
				s("release \"A b\""),
				s("commit"),
				all(),
			],
		),
		(
			"savepoints outside a transaction",
			vec![
				s("savepoint a"),
				s("release a"),
				s("rollback to a"),
				put(8),
				all(),
			],
		),
		(
			"in one string",
			vec![
				s("begin; savepoint a; savepoint b; rollback to a"),
				s("release b"),
				s("rollback"),
				s("begin; savepoint a; savepoint b; rollback to a"),
				put(9),
				s("release a; commit"),
				s("begin; commit"),
				s("begin; savepoint a; insert into sv.t values (10); rollback to a; commit"),
				all(),
			],
		),
		(
			"a savepoint before a SET",
			vec![
				s("begin"),
				s("savepoint a"),
				s("set local sv.a = '1'"),
				own("sv.a"),
				s("rollback to a"),
				own("sv.a"),
				s("set sv.b = '2'"),
				s("commit"),
				own("sv.b"),
			],
		),
		(
			"the options of a BEGIN",
			vec![
				s("begin isolation level serializable read only deferrable"),
				level(),
				s("show transaction_read_only"),
				s("show transaction_deferrable"),
				put(11),
				s("rollback"),
				s("start transaction isolation level repeatable read, read only"),
				s("savepoint a"),
				level(),
				put(11),
				s("rollback to a"),
				level(),
				s("commit"),
				s("begin transaction read write"),
				put(11),
				s("end"),
				all(),
			],
		),
		(
			"a second BEGIN",
			vec![
				s("begin isolation level repeatable read"),
				s("begin"),
				level(),
				s("commit"),
				s("begin"),
				s("begin isolation level serializable"),
				level(),
				s("commit"),
				level(),
			],
		),
		(
			"SET TRANSACTION",
			vec![
				s("begin"),
				s("set transaction isolation level repeatable read, read only"),
				level(),
				put(12),
				s("rollback"),
				s("begin"),
				s("savepoint a"),
				s("set transaction read only"),
				put(12),
				s("rollback to a"),
				put(12),
				s("commit"),
				s("set transaction read only"),
				put(13),
				all(),
			],
		),
		(
			"SET LOCAL and SET",
			vec![
				s("begin"),
				s("set local sv.c = '1'"),
				own("sv.c"),
				s("commit"),
				own("sv.c"),
				s("set local sv.c = '2'"),
				own("sv.c"),
				s("begin"),
				s("set sv.d = '3'"),
				s("rollback"),
				own("sv.d"),
			],
		),
		(
			"LOCK",
			vec![
				s("begin"),
				s("lock table sv.t in access exclusive mode"),
				put(14),
				s("commit"),
				s("lock table sv.t"),
				s("begin; savepoint a"),
				s("lock sv.t in share mode nowait"),
				s("release a"),
				s("commit"),
				all(),
			],
		),
		(
			"DECLARE",
			vec![
				s("begin"),
				s("declare c scroll cursor for select g from generate_series(1, 5) g"),
				s("fetch 2 from c"),
				s("fetch last from c"),
				s("close c"),
				s("commit"),
				s("declare c cursor for select 1"),
				s("begin"),
				s("savepoint a"),
				s("declare c cursor for select id from sv.t order by id"),
				s("fetch 1 from c"),
				s("rollback to a"),
				s("fetch 1 from c"),
				s("rollback"),
			],
		),
		(
			"COMMIT AND CHAIN before anything ran",
			vec![
				s("begin"),
				s("commit and chain"),
				put(17),
				s("rollback"),
				all(),
				s("begin isolation level repeatable read"),
				s("commit and chain"),
				level(),
				s("rollback and chain"),
				level(),
				put(18),
				s("commit"),
				level(),
				all(),
				s("begin"),
				s("savepoint a"),
				s("commit and chain"),
				s("rollback to a"),
				s("rollback"),
				s("begin; commit and no chain"),
				put(19),
				s("rollback"),
				all(),
			],
		),
		(
			"COMMIT AND CHAIN later, and outside",
			vec![
				s("begin"),
				put(20),
				s("commit and chain"),
				put(21),
				s("rollback"),
				all(),
				s("begin"),
				put(22),
				s("rollback and chain"),
				put(23),
				s("commit"),
				all(),
				s("commit and chain"),
				s("rollback and chain"),
				put(24),
				all(),
			],
		),
		(
			"a SET that a COMMIT AND CHAIN keeps",
			vec![
				s("begin"),
				s("set sv.e = '1'"),
				s("set local sv.f = '1'"),
				s("commit and chain"),
				own("sv.e"),
				own("sv.f"),
				s("rollback"),
				own("sv.e"),
			],
		),
		(
			"the end of what never began",
			vec![
				s("commit"),
				s("rollback"),
				s("end"),
				s("abort"),
				put(25),
				s("begin"),
				s("abort"),
				s("begin"),
				s("select 1/0"),
				s("commit"),
				all(),
			],
		),
		(
			"SET CONSTRAINTS",
			vec![
				s("begin"),
				s("set constraints all deferred"),
				s("insert into sv.late values (1), (1)"),
				s("commit"),
				s("begin"),
				s("savepoint a"),
				s("set constraints sv.late_pkey deferred"),
				s("insert into sv.late values (2), (2)"),
				s("rollback to a"),
				s("insert into sv.late values (3)"),
				s("commit"),
				s("select id from sv.late"),
			],
		),
		(
			"nothing, comments and a notice",
			vec![
				s("/* one */ begin -- two"),
				s(""),
				s("-- nothing"),
				s(";"),
				s("savepoint a -- three"),
				s("notify sv"),
				put(26),
				s("release a"),
				s("commit;"),
				all(),
			],
		),
		(
			"in a transaction that failed",
			vec![
				s("begin"),
				put(40),
				s("select 1/0"),
				s(";"),
				s(""),
				s("-- nothing"),
				put(41),
				s("savepoint a"),
				s("begin"),
				s("set sv.g = '1'"),
				level(),
				s("selec 1"),
				once(""),
				once("select 1"),
				asks("x", "select 1"),
				vec![just(b'S')],
				s("rollback to nosuch"),
				s("release nosuch"),
				s("commit"),
				own("sv.g"),
				all(),
			],
		),
		(
			"a transaction that failed, taken back to a savepoint",
			vec![
				s("begin"),
				s("savepoint a"),
				put(1),
				put(1),
				s(";"),
				s("rollback to a"),
				put(42),
				s("savepoint b"),
				put(42),
				once(""),
				once("rollback to b"),
				put(43),
				s("select 1/0"),
				s("rollback to b; insert into sv.t values (44)"),
				s("release a"),
				s("commit"),
				all(),
			],
		),
		(
			"a transaction that failed, and its end behind a statement that names no table",
			vec![
				s("begin"),
				s("select 1/0"),
				s("select 1; rollback"),
				together(&["select 1", "commit"]),
				s("rollback; select 1"),
				put(60),
				all(),
			],
		),
		(
			"a transaction that failed, and the next one with its end",
			vec![
				s("begin isolation level repeatable read"),
				put(45),
				s("select 1/0"),
				s("rollback and chain"),
				level(),
				put(46),
				s("select 1/0"),
				s("commit and chain"),
				level(),
				put(47),
				s("commit"),
				level(),
				s("begin"),
				s("select 1/0"),
				s("rollback; begin isolation level serializable"),
				level(),
				put(48),
				s("commit"),
				s("begin"),
				s("select 1/0"),
				s("rollback; insert into sv.t values (49)"),
				all(),
				s("begin"),
				s("select 1/0"),
				together(&["rollback", "begin", "savepoint a"]),
				put(50),
				s("rollback to a"),
				s("commit"),
				all(),
			],
		),
		(
			"the next transaction with the end of the last",
			vec![
				s("begin"),
				put(51),
				s("set sv.h = '1'"),
				s("commit; begin; savepoint a"),
				put(52),
				s("rollback to a"),
				s("release a"),
				s("rollback"),
				own("sv.h"),
				s("begin"),
				put(53),
				s("rollback; begin"),
				s("commit"),
				all(),
			],
		),
		(
			"each in the extended protocol",
			vec![
				once("begin"),
				once("savepoint a"),
				once("savepoint b"),
				once("insert into sv.t values (27)"),
				once("rollback to b"),
				once("release a"),
				once("insert into sv.t values (28)"),
				once("commit"),
				once("savepoint a"),
				once("begin isolation level repeatable read"),
				once("show transaction_isolation"),
				once("commit and chain"),
				once("show transaction_isolation"),
				once("rollback"),
				all(),
			],
		),
		(
			"together in the extended protocol",
			vec![
				together(&["begin", "savepoint a", "insert into sv.t values (29)"]),
				together(&["release a", "commit"]),
				together(&["begin", "savepoint a"]),
				together(&["insert into sv.t values (30)", "rollback to a"]),
				together(&["savepoint c", "release c", "commit"]),
				together(&["begin", "release nosuch", "select 1"]),
				once("rollback"),
				all(),
			],
		),
		(
			"prepared under a name",
			vec![
				asks("b", "begin"),
				asks("sp", "savepoint a"),
				asks("r", "release a"),
				asks("c", "commit"),
				asks("rb", "rollback to a"),
				asks("e", ""),
				runs("e"),
				runs("b"),
				runs("sp"),
				put(33),
				s("select 1/0"),
				runs("e"),
				runs("rb"),
				put(31),
				runs("r"),
				runs("c"),
				all(),
				runs("b"),
				put(32),
				s("rollback"),
				runs("b"),
				runs("sp"),
				runs("r"),
				runs("c"),
				all(),
			],
		),
		(
			"PREPARE TRANSACTION",
			vec![
				s("begin"),
				s("prepare transaction 'sv-nothing'"),
				s("commit prepared 'sv-nothing'"),
				s("begin"),
				put(15),
				s("prepare transaction 'sv-back'"),
				all(),
				s("rollback prepared 'sv-back'"),
				s("begin"),
				put(16),
				s("prepare transaction 'sv-kept'"),
				s("commit prepared 'sv-kept'"),
				s("commit prepared 'sv-nosuch'"),
				s("prepare transaction 'sv-outside'"),
				all(),
				s("select count(*) from pg_prepared_xacts where gid like 'sv-%'"),
			],
		),
	]
}

/// Each case on a session of its own, on both. What differs, and how many answers were compared.
async fn beside_plain(b: &Bed, how: &str, at: &str, cases: &[Case]) -> (Vec<String>, usize) {
	let (mut wrong, mut asked) = (Vec::new(), 0);
	for (name, writes) in cases {
		let mut ours = Raw::new(at, "lepis_app", "app-pw").await;
		let mut plain = Raw::new(&b.reference, "lepis_app", "app-pw").await;
		for (i, w) in writes.iter().enumerate() {
			let (got, mut want) = (ours.say(w).await, plain.say(w).await);
			asked += 1;
			// A statement nobody can read, in a transaction that failed: an error too, with another code.
			if how == "three servers" && want == ["error 42601", "ready E"] {
				want[0] = "error 25P02".into();
			}
			if got != want {
				let line = format!(
					"{how}, {name}, write {}\n\tLepis    {got:?}\n\tPostgres {want:?}",
					i + 1
				);
				// At once: what differs may also be what the next case waits for.
				eprintln!("{line}");
				wrong.push(line);
			}
		}
	}
	(wrong, asked)
}

async fn made(at: &str) {
	let c = connect(at, "postgres", "x").await;
	let left = "select gid from pg_prepared_xacts where gid like 'sv-%'";
	for r in c.query(left, &[]).await.unwrap() {
		let end = format!("rollback prepared '{}'", r.get::<_, String>(0));
		c.batch_execute(&end).await.unwrap();
	}
	c.batch_execute(MADE).await.unwrap();
}

#[tokio::test]
async fn what_comes_before_the_first_statement_is_answered_as_postgres_does() {
	let b = need_bed!();
	let (mut wrong, mut asked) = (Vec::new(), 0);

	// One server: a data server as the main one of a cluster of its own.
	let one = Bed {
		home: b.data[0].clone(),
		data: Vec::new(),
		reference: b.reference.clone(),
	};
	let admin = connect(&one.home, "postgres", "x").await;
	let (host, port) = one.home.rsplit_once(':').unwrap();
	admin
		.batch_execute("drop schema if exists lepis cascade")
		.await
		.unwrap();
	(admin.batch_execute(lepis::catalog::CATALOG_SQL).await).unwrap();
	admin
		.batch_execute(&format!(
			"insert into lepis.node (id, name, host, port, dbname, sslmode, kind, state) \
			values (1, 'n1', '{host}', {port}, 'postgres', 'disable', 'home', 'active')"
		))
		.await
		.unwrap();
	for (how, more) in [
		("one server", &[][..]),
		(
			"one server, sessions kept",
			&[("LEPIS_SESSION_ROLES", "lepis_app")][..],
		),
	] {
		made(&one.home).await;
		made(&b.reference).await;
		let at = start_lepis_with(&one, more).await;
		let (w, n) = beside_plain(&one, how, &at, &cases()).await;
		wrong.extend(w);
		asked += n;
	}

	// Three, with the table on the main one; then what a savepoint holds on another server.
	made(&b.home).await;
	made(&b.reference).await;
	let at = start_lepis(&b).await;
	// A cursor of the app's own is refused where tables are split.
	let here: Vec<Case> = (cases().into_iter())
		.filter(|(name, _)| *name != "DECLARE")
		.collect();
	let (w, n) = beside_plain(&b, "three servers", &at, &here).await;
	wrong.extend(w);
	asked += n;
	let [_, tb, tc] = one_per_node(&b);
	let mark = |t: i64| {
		s(&format!(
			"update oracle.orders set status = 'sv' where tenant_id = {t}"
		))
	};
	let marked = |t: i64| {
		s(&format!(
			"select count(*) from oracle.orders where tenant_id = {t} and status = 'sv'"
		))
	};
	let set_there = |t: i64| {
		s(&format!(
			"select current_setting('timezone'), current_setting('work_mem') from oracle.orders \
			where tenant_id = {t} and order_id = 1"
		))
	};
	let isolation_there = |t: i64| {
		s(&format!(
			"select current_setting('transaction_isolation') from oracle.orders \
			where tenant_id = {t} and order_id = 1"
		))
	};
	let far: Vec<Case> = vec![
		// Prepared before, so the batch that runs them does not have their text.
		(
			"a BEGIN prepared under a name, on two data servers",
			vec![
				asks("b", "begin isolation level repeatable read"),
				runs("b"),
				isolation_there(tb),
				isolation_there(tc),
				s("commit"),
			],
		),
		(
			"a SET prepared under a name, on another server",
			vec![
				asks("z", "set timezone = 'UTC+3'"),
				asks("m", "set work_mem = '3MB'"),
				runs("z"),
				set_there(tb),
				s("begin"),
				marked(tb),
				runs("m"),
				set_there(tc),
				s("commit"),
				set_there(tb),
			],
		),
		(
			"savepoints prepared under a name, and what they took back, on another server",
			vec![
				asks("sp", "savepoint a"),
				asks("z", "set timezone = 'UTC+3'"),
				asks("rb", "rollback to a"),
				s("begin"),
				runs("sp"),
				runs("z"),
				runs("rb"),
				s("commit"),
				set_there(tc),
			],
		),
		(
			"COMMIT AND CHAIN prepared under a name, and what it kept, on another server",
			vec![
				asks("ch", "commit and chain"),
				s("begin isolation level repeatable read"),
				s("set timezone = 'UTC+3'"),
				runs("ch"),
				isolation_there(tb),
				s("rollback"),
				set_there(tc),
			],
		),
		(
			"a savepoint on a data server",
			vec![
				s("begin isolation level repeatable read"),
				s("savepoint a"),
				mark(tb),
				marked(tb),
				s("rollback to a"),
				marked(tb),
				s("show transaction_isolation"),
				mark(tb),
				s("release a"),
				marked(tb),
				s("rollback"),
				marked(tb),
			],
		),
		(
			"a savepoint before two data servers, never named again",
			vec![
				s("begin"),
				s("savepoint a"),
				mark(tb),
				mark(tc),
				marked(tb),
				marked(tc),
				s("rollback"),
				marked(tc),
			],
		),
		(
			"what a savepoint took back, on another server",
			vec![
				s("begin"),
				s("set work_mem = '3MB'"),
				s("savepoint a"),
				s("set timezone = 'UTC+3'"),
				s("rollback to a"),
				s("commit"),
				set_there(tc),
			],
		),
		(
			"a SET and a savepoint in one string, on another server",
			vec![
				s("begin"),
				s("set timezone = 'UTC+3'; savepoint a; set work_mem = '3MB'"),
				s("rollback to a"),
				s("commit"),
				set_there(tc),
			],
		),
	];
	let (w, n) = beside_plain(&b, "three servers", &at, &far).await;
	wrong.extend(w);
	asked += n;
	assert!(
		wrong.is_empty(),
		"{asked} answers compared, {} differ",
		wrong.len()
	);
	eprintln!("{asked} answers compared, none differs");
}
