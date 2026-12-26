//! The end of a transaction sent together with something else, when the transaction is on one server and the
//! something else belongs to another. It is answered as a plain Postgres answers it and the same rows stand, or
//! it is refused and nothing of the transaction stands. Before 0.1.40 the whole string reached the other server
//! alone: the client was told COMMIT, and what it had written before was gone.
//!
//! Needs `LEPIS_IT_HOME`, `LEPIS_IT_DATA_NODES` and `LEPIS_ORACLE_REFERENCE` (`scripts/it.sh`,
//! `LEPIS_IT_ONLY=cluster_end`). Skips without.

#[macro_use]
mod common;

use common::raw::*;
use common::*;
use lepis::wire::Message;

fn mark(t: i64) -> String {
	format!("update oracle.orders set status = 'end' where tenant_id = {t}")
}

/// Which tenants are marked on these servers, asked of the servers themselves.
async fn stands(at: &[Client]) -> Vec<i64> {
	let mut out = Vec::new();
	for c in at {
		let sql = "select distinct tenant_id from oracle.orders where status = 'end'";
		out.extend(
			c.query(sql, &[])
				.await
				.unwrap()
				.iter()
				.map(|r| r.get::<_, i64>(0)),
		);
	}
	out.sort();
	out
}

/// Nothing marked, and no prepared transaction left.
async fn clean(at: &[Client]) {
	for c in at {
		for r in c
			.query("select gid from pg_prepared_xacts", &[])
			.await
			.unwrap()
		{
			let end = format!("rollback prepared '{}'", r.get::<_, String>(0));
			c.batch_execute(&end).await.unwrap();
		}
		c.batch_execute("update oracle.orders set status = 'new' where status = 'end'")
			.await
			.unwrap();
	}
}

/// How many of the servers have a transaction of the app's open.
async fn left_open(at: &[Client]) -> usize {
	let mut n = 0;
	for c in at {
		let sql = "select from pg_stat_activity \
			where usename = 'lepis_app' and state like 'idle in transaction%'";
		n += usize::from(!c.query(sql, &[]).await.unwrap().is_empty());
	}
	n
}

/// The ways a client sends several statements as one. "in flight": right behind what came before, unanswered.
const HOW: [&str; 5] = ["string", "batch", "prepared", "flushed", "in flight"];

fn sent(how: &str, sqls: &[String]) -> Vec<Message> {
	if matches!(how, "string" | "in flight") {
		return vec![q(&sqls.join("; "))];
	}
	let mut v = Vec::new();
	for (i, sql) in sqls.iter().enumerate() {
		match how {
			"prepared" => {
				let name = format!("s{i}");
				v.insert(i, parse(&name, sql));
				v.extend(bound(&name, &[]));
			}
			_ => v.extend(run("", sql, &[])),
		}
		if how == "flushed" {
			v.push(just(b'H'));
		}
	}
	v.push(just(b'S'));
	v
}

#[tokio::test]
async fn an_end_sent_with_another_servers_statement_ends_the_whole_transaction_or_is_refused() {
	let b = need_bed!();
	let at = start_lepis(&b).await;
	let mut servers = Vec::new();
	for a in std::iter::once(&b.home).chain(&b.data) {
		servers.push(connect(a, "postgres", "x").await);
	}
	let plain = [connect(&b.reference, "postgres", "x").await];
	let [ta, tb, tc] = one_per_node(&b);
	// Another tenant of the first one's server.
	let ks = keyspace(
		"tenant",
		KeyType::Int8,
		TENANT_SEED,
		&node_ids(&b).iter().map(|n| n.0).collect::<Vec<_>>(),
	);
	let on = |t: i64| {
		ks.owner_of_hash(
			KeyType::Int8
				.hash_text_value(&t.to_string(), ks.seed)
				.unwrap(),
		)
	};
	let beside = |t: i64| (1..500).find(|x| *x != t && on(*x) == on(t)).unwrap();
	let (mut wrong, mut answered, mut refused) = (Vec::new(), 0, 0);

	// What is sent as one: W writes the other server's rows, R reads them, L names no table, F writes rows of two
	// servers, G reads all of them, J joins two; and what follows.
	for (one, then) in [
		("W; commit", ""),
		("W; rollback", ""),
		("R; commit", ""),
		("L; commit", ""),
		("commit; W", ""),
		("commit; R", ""),
		("rollback; W", ""),
		("commit; begin; W", "commit"),
		("commit; begin; W", "rollback"),
		("rollback; begin; W", "commit"),
		("rollback; begin; W", "rollback"),
		("commit and chain; W", "rollback"),
		("rollback and chain; W", "commit"),
		("W; commit and chain", "commit"),
		("W; commit; begin; W", "rollback"),
		("W; prepare transaction 'end'", "commit prepared 'end'"),
		("F; commit", ""),
		("commit; begin; F", "rollback"),
		("G; commit", ""),
		("J; commit", ""),
		("commit; J", ""),
	] {
		// The transaction is on the first (and on the second, where it names two); the string is the last one's.
		for on in [
			&[ta, tb][..],
			&[tb, ta],
			&[tb, tc],
			&[tb, tb],
			&[ta, tb, tb],
		] {
			let (y, first) = on.split_last().unwrap();
			// Prepared on a data server, its end would be asked of the main one.
			if first == [*y] && one.contains("prepare") {
				continue;
			}
			for how in HOW {
				let sqls: Vec<String> = (one.split("; "))
					.map(|s| match s {
						"W" => mark(*y),
						"R" => format!("select count(*) from oracle.orders where tenant_id = {y}"),
						"L" => "select 1".to_string(),
						"F" => format!(
							"update oracle.orders set status = 'end' where tenant_id in ({y}, {ta})"
						),
						"G" => "select count(*) from oracle.orders".to_string(),
						"J" => format!(
							"select count(*) from oracle.orders a join oracle.orders b \
							on b.order_id = a.order_id where a.tenant_id = {y} and b.tenant_id = {ta}"
						),
						s => s.to_string(),
					})
					.collect();
				let name = format!("on {first:?}, {one} of {y} ({how}), then {then}");
				clean(&servers).await;
				clean(&plain).await;
				let mut said = [Vec::new(), Vec::new()];
				let (mut no, mut open) = (false, 0);
				for (i, a) in [&at, &b.reference].into_iter().enumerate() {
					let mut c = Raw::new(a, "lepis_app", "app-pw").await;
					let mut before = vec![q("begin")];
					before.extend(first.iter().map(|t| q(&mark(*t))));
					let mut now = sent(how, &sqls);
					if how == "in flight" {
						now.splice(..0, before);
					} else {
						said[i].push(c.say(&before).await);
					}
					said[i].push(c.say(&now).await);
					no |= i == 0 && said[i].last().unwrap().iter().any(|m| m == "error 0A000");
					if no {
						said[i].push(c.say(&[q("commit")]).await);
					} else if !then.is_empty() {
						said[i].push(c.say(&[q(then)]).await);
					}
					// On its own: it stands by itself, on the server the transaction was on.
					said[i].push(c.say(&[q(&mark(beside(first[0])))]).await);
					// The session is still there, and no server has a transaction of it open.
					if i == 0 {
						open = left_open(&servers).await;
					}
					if no {
						break;
					}
				}
				if open > 0 {
					wrong.push(format!(
						"{name}: a transaction is left open on {open} servers"
					));
				}
				let now = stands(&servers).await;
				if no {
					refused += 1;
					// What was told as committed before the refusal stands, and nothing else does.
					let told = said[0].iter().flatten().take_while(|m| *m != "error 0A000");
					let told = told.filter(|m| *m == "COMMIT").count() > 0;
					let mut want = if told { first.to_vec() } else { Vec::new() };
					want.push(beside(first[0]));
					want.sort();
					let end = if told { "COMMIT" } else { "ROLLBACK" };
					let over = said[0][said[0].len() - 2] == [end, "ready I"];
					let several = one.contains(['F', 'G', 'J']);
					if now != want || !over || first == [*y] && !several {
						wrong.push(format!("{name}: refused, and {now:?} stands: {said:?}"));
					}
					continue;
				}
				answered += 1;
				let want = stands(&plain).await;
				if now != want || said[0] != said[1] {
					wrong.push(format!(
						"{name}\n\tstands {now:?}, on Postgres {want:?}\n\tLepis    {:?}\n\tPostgres {:?}",
						said[0], said[1]
					));
				}
			}
		}
	}
	clean(&servers).await;
	clean(&plain).await;
	println!(
		"{answered} answered, {refused} refused, {} wrong",
		wrong.len()
	);
	assert!(answered > 0);
	assert!(
		wrong.is_empty(),
		"{} wrong\n{}",
		wrong.len(),
		wrong.join("\n")
	);
}
