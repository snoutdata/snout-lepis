//! Schema changes on a cluster whose nodes have PostgREST's event triggers (`src/notices.rs`), as
//! every SnoutData project does: the change is made on every node, and the data API is told of it
//! once it has committed, however it was made, and never of one that was rolled back.

#[macro_use]
mod common;

use std::time::Duration;

use common::*;

/// What a `listen pgrst` on the home has heard since the last call, waiting for `within` at most.
async fn heard(rx: &mut tokio::sync::mpsc::UnboundedReceiver<String>, within: Duration) -> usize {
	let Ok(Some(first)) = tokio::time::timeout(within, rx.recv()).await else {
		return 0;
	};
	assert_eq!(first, "reload schema");
	let mut n = 1;
	// The rest of one change's, if it were announced more than once.
	tokio::time::sleep(Duration::from_millis(300)).await;
	while rx.try_recv().is_ok() {
		n += 1;
	}
	n
}

#[tokio::test]
async fn a_schema_change_on_every_node_reaches_the_data_api() {
	let b = need_bed!();
	distribute(&b).await;
	for (_, a) in node_ids(&b) {
		let c = connect(&a, "postgres", "x").await;
		c.batch_execute(PGRST_TRIGGERS).await.unwrap();
		c.batch_execute("grant create on schema oracle to lepis_app; do $$ begin execute format('grant create on database %I to lepis_app', current_database()); end $$")
			.await
			.unwrap();
		for t in ["orders", "items"] {
			c.batch_execute(&format!("alter table oracle.{t} owner to lepis_app"))
				.await
				.unwrap();
		}
	}
	let (listener, mut rx) = listen(&b.home, "pgrst").await;
	let lepis = start_lepis(&b).await;
	let c = connect(&lepis, "lepis_app", "app-pw").await;
	for _ in 0..50 {
		let mut off = true;
		for (_, a) in node_ids(&b) {
			off &= pgrst_states(&a).await == "DD";
		}
		if off {
			break;
		}
		tokio::time::sleep(Duration::from_millis(200)).await;
	}
	for (id, a) in node_ids(&b) {
		assert_eq!(pgrst_states(&a).await, "DD", "node {}", id.0);
	}
	while rx.try_recv().is_ok() {}

	let quick = Duration::from_millis(1500);
	let slow = Duration::from_secs(5);
	for sql in [
		"alter table oracle.orders add column seen_by text",
		"create schema notices_one",
		"create function oracle.notices_f() returns int language sql as 'select 1'",
		"create type oracle.notices_t as enum ('a')",
		"drop type oracle.notices_t",
		"drop schema notices_one",
	] {
		c.batch_execute(sql)
			.await
			.unwrap_or_else(|e| panic!("{sql}: {e:?}"));
		assert_eq!(heard(&mut rx, quick).await, 1, "{sql}");
	}

	// In the client's own transaction, beside a write: at its commit, and not before.
	c.batch_execute("begin").await.unwrap();
	c.batch_execute("alter table oracle.orders drop column seen_by")
		.await
		.unwrap();
	assert_eq!(heard(&mut rx, quick).await, 0, "before the commit");
	c.batch_execute("commit").await.unwrap();
	assert_eq!(heard(&mut rx, slow).await, 1, "at the commit");

	c.batch_execute("begin").await.unwrap();
	c.batch_execute("alter table oracle.orders add column never text")
		.await
		.unwrap();
	c.batch_execute("rollback").await.unwrap();
	assert_eq!(heard(&mut rx, slow).await, 0, "rolled back");

	// Where the router sees no schema change: a plain table (the home's alone), and one made on the
	// home directly. A temporary table is nobody's business.
	c.batch_execute("create table oracle.notices_plain (id int)")
		.await
		.unwrap();
	assert_eq!(heard(&mut rx, slow).await, 1, "a plain table");
	let home = connect(&b.home, "postgres", "x").await;
	home.batch_execute("drop table oracle.notices_plain")
		.await
		.unwrap();
	assert_eq!(heard(&mut rx, slow).await, 1, "directly on the home");
	home.batch_execute("create temp table notices_tmp (id int); drop table notices_tmp")
		.await
		.unwrap();
	assert_eq!(heard(&mut rx, slow).await, 0, "a temporary table");

	for (id, a) in node_ids(&b) {
		let n: i64 = connect(&a, "postgres", "x")
			.await
			.query_one(
				"select count(*) from pg_proc where proname = 'notices_f'",
				&[],
			)
			.await
			.unwrap()
			.get(0);
		assert_eq!(n, 1, "node {}", id.0);
	}
	c.batch_execute("drop function oracle.notices_f()")
		.await
		.unwrap();
	let left: i64 = home
		.query_one("select count(*) from lepis.schema_change", &[])
		.await
		.unwrap()
		.get(0);
	assert!(left <= 1);
	drop(listener);
	for (_, a) in node_ids(&b) {
		connect(&a, "postgres", "x")
			.await
			.batch_execute(
				"drop event trigger pgrst_ddl_watch; drop event trigger pgrst_drop_watch",
			)
			.await
			.unwrap();
	}
}
