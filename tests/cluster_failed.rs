//! A transaction that Lepis refused a statement of is a failed one, as on Postgres: nothing more runs in it, its
//! COMMIT answers ROLLBACK, and only a savepoint made before is a way back. Before 0.1.41 the client was told so,
//! and the next statement ran all the same, whenever no server had failed: the refused one was the first, or
//! Lepis gave the answer. A COMMIT then kept the half that came after it.
//!
//! Each case runs beside a plain Postgres, where `select 1/0` fails in the refused statement's place.
//!
//! Needs `LEPIS_IT_HOME`, `LEPIS_IT_DATA_NODES` and `LEPIS_ORACLE_REFERENCE` (`scripts/it.sh`,
//! `LEPIS_IT_ONLY=cluster_failed`). Skips without.

#[macro_use]
mod common;

use common::raw::*;
use common::*;
use lepis::wire::Message;
use std::time::Duration;

/// How it is sent, and its statements.
type Write<'a> = (&'a str, Vec<String>);

/// What stands for the refused statement in a case.
const NO: &str = "<refused>";

/// A read of all has its transaction on every server when it fails, and there Lepis takes a ROLLBACK of its own and
/// nothing that goes on after one: these are refused where Postgres goes on. Nothing may stand of them.
fn limit(kind: &str, what: &str, how: &str) -> bool {
	kind == "a read of all with no such column"
		&& match what {
			"after a savepoint, and back to it"
			| "after a savepoint, and back to one that is not there"
			| "then an end with the next one"
			| "then an end that chains" => true,
			// Sent whole, no server has seen the savepoint.
			"sent with BEGIN and a savepoint" => how == "flushed",
			_ => false,
		}
}

/// The ways a client sends several statements as one.
const HOW: [&str; 4] = ["string", "batch", "prepared", "flushed"];

/// `nth`: the write's place in its session, for names no other write uses.
fn sent(nth: usize, how: &str, sqls: &[String]) -> Vec<Message> {
	if how == "string" {
		return vec![q(&sqls.join("; "))];
	}
	let mut v = Vec::new();
	for (i, sql) in sqls.iter().enumerate() {
		if how == "prepared" {
			let name = format!("s{nth}_{i}");
			v.insert(i, parse(&name, sql));
			v.extend(bound(&name, &[]));
		} else {
			v.extend(run("", sql, &[]));
		}
		if how == "flushed" {
			v.push(just(b'H'));
		}
	}
	v.push(just(b'S'));
	v
}

/// The state a client is in after each write, whether it was told an error, and what its COMMITs and ROLLBACKs said.
fn told(answers: &[Vec<String>]) -> Vec<String> {
	(answers.iter())
		.map(|a| {
			let error = a.iter().find(|m| m.starts_with("error"));
			// Which error the refusal is, only Lepis knows; that nothing runs after it, both do.
			let error = match error.map(String::as_str) {
				None => "",
				Some("error 25P02") => "aborted, ",
				Some(_) => "refused, ",
			};
			let end = (a.iter().rev())
				.find(|m| *m == "COMMIT" || *m == "ROLLBACK")
				.filter(|_| error.is_empty());
			let ready = a.last().unwrap();
			format!(
				"{error}{}{ready}",
				end.map(|e| format!("{e}, ")).unwrap_or_default()
			)
		})
		.collect()
}

/// Each case on a session of its own, on both; then who is marked, on every server.
struct Beside {
	ours: Vec<Client>,
	plain: [Client; 1],
	wrong: Vec<String>,
	compared: usize,
	seen: usize,
	limits: usize,
}

const MARKED: &str = "select distinct tenant_id::text from oracle.orders where status = 'kept'";

async fn marked(at: &[Client]) -> Vec<String> {
	let mut out = Vec::new();
	for c in at {
		let rows = c.query(MARKED, &[]).await.unwrap();
		out.extend(rows.iter().map(|r| r.get::<_, String>(0)));
	}
	out.sort();
	out
}

async fn unmark(at: &[Client]) {
	for c in at {
		c.batch_execute("update oracle.orders set status = 'new' where status = 'kept'")
			.await
			.unwrap();
	}
}

impl Beside {
	async fn case(
		&mut self,
		b: &Bed,
		lepis: &str,
		name: &str,
		limit: bool,
		refused: &str,
		w: &[Write<'_>],
	) {
		unmark(&self.ours).await;
		unmark(&self.plain).await;
		let mut said = [Vec::new(), Vec::new()];
		for (i, (at, no)) in [(lepis, refused), (&b.reference, "select 1/0")]
			.into_iter()
			.enumerate()
		{
			let mut c = Raw::new(at, "lepis_app", "app-pw").await;
			for (nth, (how, sqls)) in w.iter().enumerate() {
				let sqls: Vec<String> = sqls.iter().map(|s| s.replace(NO, no)).collect();
				said[i].push(c.say(&sent(nth, how, &sqls)).await);
			}
		}
		let (ours, want) = (told(&said[0]), told(&said[1]));
		self.compared += ours.len();
		self.seen += usize::from(ours.iter().any(|a| a.starts_with("refused")));
		let (now, plain) = (marked(&self.ours).await, marked(&self.plain).await);
		if limit {
			let over = ours.last().is_some_and(|a| a == "ROLLBACK, ready I");
			if over && now.is_empty() && ours != want {
				self.limits += 1;
				return;
			}
		}
		if ours != want || now != plain {
			let line = format!(
				"{name}\n\tstands {now:?}, on Postgres {plain:?}\n\tLepis    {ours:?}\n\tPostgres {want:?}\n\tsaid     {:?}",
				said[0]
			);
			eprintln!("{line}");
			self.wrong.push(line);
		}
	}
}

fn keep(t: i64) -> String {
	format!("update oracle.orders set status = 'kept' where tenant_id = {t}")
}

fn own(v: &[&str]) -> Vec<String> {
	v.iter().map(|s| s.to_string()).collect()
}

#[tokio::test]
async fn nothing_runs_in_a_transaction_after_lepis_refused_a_statement_of_it() {
	let b = need_bed!();
	let at = start_lepis(&b).await;
	let mut ours = Vec::new();
	for a in std::iter::once(&b.home).chain(&b.data) {
		ours.push(connect(a, "postgres", "x").await);
	}
	let mut t = Beside {
		ours,
		plain: [connect(&b.reference, "postgres", "x").await],
		wrong: Vec::new(),
		compared: 0,
		seen: 0,
		limits: 0,
	};
	let [ta, tb, _] = one_per_node(&b);
	// Refused in every transaction, each on a way of its own through the router: by its shape, by what the main
	// server says of it before any runs it, for a table that is split, in a write to several servers.
	let kinds = [
		(
			"a COPY it cannot split",
			"copy oracle.orders (order_id) from stdin".to_string(),
		),
		(
			"a write to all with no such column",
			"update oracle.orders set nothere = 'x'".into(),
		),
		(
			"a read of all with no such column",
			"select nothere from oracle.orders".into(),
		),
		(
			"CONCURRENTLY",
			"create index concurrently on oracle.orders (status)".into(),
		),
		(
			"a write that needs two servers' rows",
			format!(
				"update oracle.orders a set status = 'kept' from oracle.orders b \
				where b.order_id = a.order_id and a.tenant_id = {ta} and b.tenant_id = {tb}"
			),
		),
	];
	let one = |s: &str| ("string", vec![s.to_string()]);
	for (kind, refused) in &kinds {
		for how in HOW {
			let no = |before: &[&str]| {
				let mut v = own(before);
				v.push(NO.into());
				(how, v)
			};
			let after = |t: i64| (how, vec![keep(t)]);
			let cases: Vec<(&str, Vec<Write>)> = vec![
				(
					"first, then a write",
					vec![one("begin"), no(&[]), after(ta), one("commit"), after(tb)],
				),
				(
					"first, then the end",
					vec![one("begin"), no(&[]), one("commit"), after(tb)],
				),
				(
					"first, then ROLLBACK",
					vec![one("begin"), no(&[]), one("rollback"), after(tb)],
				),
				(
					"sent with BEGIN",
					vec![no(&["begin"]), after(ta), one("commit"), after(tb)],
				),
				(
					"sent with BEGIN and a savepoint",
					vec![
						no(&["begin", "savepoint a"]),
						after(ta),
						one("rollback to a"),
						after(tb),
						one("commit"),
					],
				),
				(
					"after a savepoint, and back to it",
					vec![
						one("begin"),
						one("savepoint a"),
						no(&[]),
						after(ta),
						one("rollback to a"),
						after(tb),
						one("commit"),
					],
				),
				(
					"after a savepoint, and back to one that is not there",
					vec![
						one("begin"),
						one("savepoint a"),
						no(&[]),
						one("rollback to b"),
						after(ta),
						one("commit"),
					],
				),
				(
					"a savepoint made and released after it",
					vec![
						one("begin"),
						no(&[]),
						one("savepoint a"),
						one("release a"),
						after(ta),
						one("commit"),
					],
				),
				(
					"then an end with the next one",
					vec![
						one("begin"),
						no(&[]),
						("string", own(&["rollback", "begin"])),
						after(tb),
						one("commit"),
					],
				),
				(
					"then an end that chains",
					vec![
						one("begin"),
						no(&[]),
						one("commit and chain"),
						after(tb),
						one("commit"),
					],
				),
				(
					"nothing asked",
					vec![one("begin"), no(&[]), one(""), one("commit")],
				),
				(
					"after a write on one server",
					vec![
						one("begin"),
						(how, vec![keep(ta)]),
						no(&[]),
						after(ta),
						one("commit"),
						after(tb),
					],
				),
				(
					"after a write on another server",
					vec![
						one("begin"),
						(how, vec![keep(tb)]),
						no(&[]),
						after(ta),
						one("commit"),
					],
				),
				(
					"twice",
					vec![
						one("begin"),
						no(&[]),
						no(&[]),
						after(ta),
						one("commit"),
						after(tb),
					],
				),
			];
			for (what, w) in cases {
				let name = format!("{kind}, {what} ({how})");
				let limit = limit(kind, what, how);
				t.case(&b, &at, &name, limit, refused, &w).await;
			}
		}
	}
	unmark(&t.ours).await;
	unmark(&t.plain).await;
	eprintln!(
		"{} answers compared, {} cases with a refusal, {} refused on, {} differ",
		t.compared,
		t.seen,
		t.limits,
		t.wrong.len()
	);
	assert_eq!(
		t.seen,
		kinds.len() * HOW.len() * 14,
		"each case has its refusal"
	);
	assert_eq!(t.limits, 17, "the known ones");
	assert!(t.wrong.is_empty(), "{} differ", t.wrong.len());
}

/// The refusal that every project can meet, with one server too: Lepis has not heard from the main server for
/// longer than it may. It hears from it every few seconds here and takes its word for one, so both states come by.
#[tokio::test]
async fn a_transaction_refused_while_the_main_server_is_silent_stays_failed() {
	let b = need_bed!();
	let one = Bed {
		home: b.data[0].clone(),
		data: Vec::new(),
		reference: b.reference.clone(),
	};
	let admin = connect(&one.home, "postgres", "x").await;
	let (host, port) = one.home.rsplit_once(':').unwrap();
	(admin
		.batch_execute("drop schema if exists lepis cascade")
		.await)
		.unwrap();
	(admin.batch_execute(lepis::catalog::CATALOG_SQL).await).unwrap();
	admin
		.batch_execute(&format!(
			"insert into lepis.node (id, name, host, port, dbname, sslmode, kind, state) \
			values (1, 'n1', '{host}', {port}, 'postgres', 'disable', 'home', 'active'); \
			drop table if exists public.half; create table public.half (v text); \
			grant all on public.half to lepis_app"
		))
		.await
		.unwrap();
	let at = start_lepis_with(&one, &[("LEPIS_CATALOG_MAX_AGE_MS", "1500")]).await;
	let put = |v: &str| vec![format!("insert into public.half values ('{v}')")];
	let mut watch = Raw::new(&at, "lepis_app", "app-pw").await;
	let (mut wrong, mut refused) = (Vec::new(), 0);
	for how in HOW {
		for (name, first, then) in [
			("BEGIN before", vec!["begin"], None),
			("BEGIN with it", vec![], None),
			(
				"a savepoint before",
				vec!["begin", "savepoint a"],
				Some("rollback to a"),
			),
		] {
			// Right after its word is too old: a refusal comes, and there is time to look at what follows.
			let mut c = Raw::new(&at, "lepis_app", "app-pw").await;
			let old = |a: &[String]| a.iter().any(|m| m == "error 57P03");
			for up in [true, false] {
				let till = tokio::time::Instant::now() + Duration::from_secs(20);
				while old(&watch.say(&sent(0, "string", &put("watch"))).await) == up {
					assert!(
						tokio::time::Instant::now() < till,
						"the state never changed"
					);
					tokio::time::sleep(Duration::from_millis(50)).await;
				}
			}
			for sql in &first {
				c.say(&sent(0, "string", &own(&[sql]))).await;
			}
			let mut now = put("first");
			if first.is_empty() {
				now.insert(0, "begin".into());
			}
			let mut said = vec![c.say(&sent(1, how, &now)).await];
			refused += usize::from(old(&said[0]));
			// While it is silent, and once it is heard again.
			said.push(c.say(&sent(2, how, &put("second"))).await);
			let till = tokio::time::Instant::now() + Duration::from_secs(20);
			while old(&watch.say(&sent(0, "string", &put("watch"))).await) {
				assert!(tokio::time::Instant::now() < till, "never heard again");
				tokio::time::sleep(Duration::from_millis(50)).await;
			}
			said.push(c.say(&sent(3, how, &put("third"))).await);
			let mut want = own(&["refused, ready E", "aborted, ready E", "aborted, ready E"]);
			if let Some(back) = then {
				said.push(c.say(&sent(4, "string", &own(&[back]))).await);
				want.push("ROLLBACK, ready T".into());
			}
			said.push(c.say(&sent(5, how, &own(&["commit"]))).await);
			let end = if then.is_some() {
				"COMMIT, ready I"
			} else {
				"ROLLBACK, ready I"
			};
			want.push(end.into());
			let got = told(&said);
			let rows = (admin
				.query("select v from public.half where v <> 'watch'", &[])
				.await)
				.unwrap();
			let stands: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
			admin.batch_execute("truncate public.half").await.unwrap();
			if got != want || !stands.is_empty() {
				let line = format!(
					"{name} ({how})\n\tstands {stands:?}\n\tLepis  {got:?}\n\tshould {want:?}\n\tsaid   {said:?}"
				);
				eprintln!("{line}");
				wrong.push(line);
			}
		}
	}
	(admin.batch_execute("drop table public.half").await).unwrap();
	eprintln!(
		"{} cases, {refused} refused, {} wrong",
		HOW.len() * 3,
		wrong.len()
	);
	assert_eq!(refused, HOW.len() * 3, "each first statement is refused");
	assert!(wrong.is_empty(), "{} wrong", wrong.len());
}
