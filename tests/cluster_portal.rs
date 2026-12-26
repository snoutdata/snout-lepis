//! A result read in parts, and the end of its transaction: pgJDBC with a fetch size closes what it read from in the
//! same batch as its COMMIT. In a transaction on several servers that end is as good as one sent on its own: it
//! ends the transaction on every server, and the client is told so. Each case beside a plain Postgres, then who is
//! marked, on every server. In 0.1.40 those batches were refused, and the transaction undone.
//!
//! Needs `LEPIS_IT_HOME`, `LEPIS_IT_DATA_NODES` and `LEPIS_ORACLE_REFERENCE` (`scripts/it.sh`,
//! `LEPIS_IT_ONLY=cluster_portal`). Skips without.

#[macro_use]
mod common;

use common::raw::*;
use common::*;
use lepis::wire::{Body, Message};
use tokio_postgres::Client;

const MARKED: &str = "select distinct tenant_id::text from oracle.orders where status = 'kept'";

async fn marked(at: &[Client]) -> Vec<String> {
	let mut out = Vec::new();
	for c in at {
		let rows = c.query(MARKED, &[]).await.unwrap();
		out.extend(rows.iter().map(|r| r.get::<_, String>(0)));
		c.batch_execute("update oracle.orders set status = 'new' where status = 'kept'")
			.await
			.unwrap();
	}
	out.sort();
	out
}

/// The first two rows of a read, through a portal with a name.
fn part(portal: &str, sql: &str) -> Vec<Message> {
	vec![
		parse("", sql),
		(Body::new().cstr(portal).cstr("").bytes(&[0, 0, 0, 0, 0, 0])).message(b'B'),
		Body::new().cstr(portal).i32(2).message(b'E'),
		just(b'S'),
	]
}

fn more(portal: &str) -> Message {
	Body::new().cstr(portal).i32(2).message(b'E')
}

fn close(portal: &str) -> Message {
	Body::new().byte(b'P').cstr(portal).message(b'C')
}

/// The same of a prepared statement, which no server has here.
fn closed(statement: &str) -> Message {
	Body::new().byte(b'S').cstr(statement).message(b'C')
}

/// What the client sends before the statement, and the statement, up to one Sync.
fn with(before: Vec<Message>, sql: &str) -> Vec<Message> {
	let mut v = before;
	v.extend(run("", sql, &[]));
	v.push(just(b'S'));
	v
}

#[tokio::test]
async fn a_portal_closed_with_the_end_of_its_transaction_ends_it_everywhere() {
	let b = need_bed!();
	let at = start_lepis(&b).await;
	let mut ours = Vec::new();
	for a in std::iter::once(&b.home).chain(&b.data) {
		ours.push(connect(a, "postgres", "x").await);
	}
	let plain = [connect(&b.reference, "postgres", "x").await];
	let (_, _) = (marked(&ours).await, marked(&plain).await);
	let [_, ta, tb] = one_per_node(&b);
	let keep = |t: i64| {
		vec![q(&format!(
			"update oracle.orders set status = 'kept' where tenant_id = {t}"
		))]
	};
	let read = |t: i64| {
		part(
			"c1",
			&format!("select order_id from oracle.orders where tenant_id = {t} order by order_id"),
		)
	};
	let say = |sql: &str| vec![q(sql)];
	let count = say("select count(*) from oracle.orders");
	// What stands before the end: on one server, on two with the reading one first or last, and none that wrote.
	let before: [(&str, Vec<Vec<Message>>); 6] = [
		("one server", vec![keep(ta), read(ta)]),
		("two, the last one read", vec![keep(ta), keep(tb), read(tb)]),
		(
			"two, the first one read",
			vec![keep(ta), read(ta), keep(tb)],
		),
		(
			"two, only read",
			vec![
				read(ta),
				say(&format!(
					"select count(*) from oracle.orders where tenant_id = {tb}"
				)),
			],
		),
		(
			"one server, failed",
			vec![keep(ta), read(ta), say("select 1/0")],
		),
		(
			"two, failed",
			vec![keep(ta), keep(tb), read(tb), say("select 1/0")],
		),
	];
	let (mut wrong, mut compared, mut limits) = (Vec::new(), 0, 0);
	for (what, before) in &before {
		for end in ["commit", "rollback"] {
			let ends: [(&str, Vec<Vec<Message>>); 11] = [
				("closed with it", vec![with(vec![close("c1")], end)]),
				(
					"closed before it",
					vec![vec![close("c1"), just(b'S')], say(end)],
				),
				(
					"two closed with it, one unknown",
					vec![with(vec![close("c1"), close("c9")], end)],
				),
				(
					"a statement closed with it",
					vec![with(vec![closed("s1")], end)],
				),
				("read on with it", vec![with(vec![more("c1")], end)]),
				(
					"read on and closed with it",
					vec![with(vec![more("c1"), close("c1")], end)],
				),
				("left open", vec![with(vec![], end)]),
				(
					"described with it",
					vec![vec![
						close("c1"),
						parse("", end),
						Body::new().byte(b'S').cstr("").message(b'D'),
						Body::new().cstr("").cstr("").bytes(&[0; 6]).message(b'B'),
						Body::new().byte(b'P').cstr("").message(b'D'),
						Body::new().cstr("").i32(0).message(b'E'),
						just(b'S'),
					]],
				),
				(
					"an end with a name, and bound again",
					vec![
						[run("e1", end, &[]), vec![just(b'S')]].concat(),
						say("begin"),
						keep(ta),
						keep(tb),
						[bound("e1", &[]), vec![just(b'S')]].concat(),
					],
				),
				(
					"an end with a name, and bound again, closing",
					vec![
						[vec![close("c1")], run("e1", end, &[]), vec![just(b'S')]].concat(),
						say("begin"),
						keep(ta),
						keep(tb),
						read(ta),
						[vec![close("c1")], bound("e1", &[]), vec![just(b'S')]].concat(),
					],
				),
				(
					"a statement closed with it, and its name used again",
					vec![
						vec![parse("s1", "select 1"), just(b'S')],
						with(vec![closed("s1")], end),
						[run("s1", "select 2", &[]), vec![just(b'S')]].concat(),
					],
				),
			];
			for (how, last) in ends {
				let mut said = [Vec::new(), Vec::new()];
				for (i, at) in [at.as_str(), &b.reference].into_iter().enumerate() {
					let mut c = Raw::new(at, "lepis_app", "app-pw").await;
					for w in std::iter::once(&say("begin"))
						.chain(before)
						.chain(&last)
						.chain([&count])
					{
						said[i].push(c.say(w).await);
					}
				}
				compared += 1;
				let (now, want) = (marked(&ours).await, marked(&plain).await);
				// Read on in the batch of the end, on several servers: refused, the client is told, and nothing stands.
				if how.starts_with("read on")
					&& what.starts_with("two")
					&& !what.ends_with("failed")
				{
					limits += 1;
					let at = said[0].len() - 2;
					if said[0][..at] != said[1][..at]
						|| said[0][at] != ["error 0A000", "ready E"]
						|| !now.is_empty()
					{
						wrong.push(format!(
							"{what}, {end}, {how}: not refused as it should be: {now:?} stands, {:?}",
							&said[0][at..]
						));
					}
					continue;
				}
				if said[0] != said[1] || now != want {
					let from = said[0]
						.iter()
						.zip(&said[1])
						.position(|(a, b)| a != b)
						.unwrap_or(0);
					wrong.push(format!(
						"{what}, {end}, {how}\n\tstands {now:?}, on Postgres {want:?}\n\tLepis    {:?}\n\tPostgres {:?}",
						&said[0][from..], &said[1][from..]
					));
				}
			}
		}
	}
	eprintln!(
		"{compared} cases, {limits} refused as known, {} differ\n{}",
		wrong.len(),
		wrong.join("\n")
	);
	assert!(wrong.is_empty(), "{} differ", wrong.len());
}
