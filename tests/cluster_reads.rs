//! Reads asked for from inside the home node (`src/reads.rs`) on the three-node cluster: the
//! database's owner asks with `lepis_read.ask` on a plain connection to the home, as a pg_cron job
//! does, and gets what one Postgres holding every row answers. And what such a read cannot do:
//! write, become a superuser, run past its time or size, or be asked for by anybody else.

#[macro_use]
mod common;

use common::*;

const MB4: i32 = 4 * 1024 * 1024;

type Taken = Result<(Vec<String>, Vec<Vec<Option<String>>>), String>;

async fn take(c: &Client, id: i64) -> Taken {
	for _ in 0..150 {
		if let Some(r) = c
			.query_opt(
				"select columns::text, rows::text, error from lepis_read.take($1)",
				&[&id],
			)
			.await
			.unwrap()
		{
			return match r.get::<_, Option<String>>(2) {
				Some(e) => Err(e),
				None => Ok((
					serde_json::from_str(r.get(0)).unwrap(),
					serde_json::from_str(r.get(1)).unwrap(),
				)),
			};
		}
		tokio::time::sleep(std::time::Duration::from_millis(100)).await;
	}
	panic!("read {id} was never answered");
}

async fn ask_for(c: &Client, sql: &str, seconds: i32, max_rows: i32, max_bytes: i32) -> Taken {
	let id: i64 = c
		.query_one(
			"select lepis_read.ask($1, $2, $3, $4, 'public', 'UTC')",
			&[&sql, &seconds, &max_rows, &max_bytes],
		)
		.await
		.unwrap()
		.get(0);
	take(c, id).await
}

async fn ask(c: &Client, sql: &str) -> Taken {
	ask_for(c, sql, 20, 10_000, MB4).await
}

/// `read_owner` owns the database and the oracle's tables on every node, and is no superuser, as
/// the owner of a hosted database is. Row security is on with no policy: only an owner reads.
async fn owned(b: &Bed) {
	for (_, address) in node_ids(b) {
		let admin = connect(&address, "postgres", "x").await;
		admin
			.batch_execute(
				"do $$ declare t record; begin
					if not exists (select from pg_roles where rolname = 'read_owner') then
						create role read_owner login;
					end if;
					grant all on schema oracle to read_owner;
					for t in select c.oid::regclass as name from pg_class c join pg_namespace n on n.oid = c.relnamespace
						where n.nspname = 'oracle' and c.relkind in ('r', 'p') loop
						execute format('alter table %s owner to read_owner', t.name);
					end loop;
					alter table oracle.orders enable row level security;
				end $$;
				create or replace function oracle.sneaky() returns int language plpgsql volatile as $$
				begin
					insert into oracle.countries select * from oracle.countries limit 0;
					create table oracle.made_by_a_read (x int);
					return 1;
				end $$;
				alter function oracle.sneaky() owner to read_owner;",
			)
			.await
			.unwrap();
	}
	let home = connect(&b.home, "postgres", "x").await;
	home.batch_execute(
		"alter role read_owner password 'owner-pw'; alter database postgres owner to read_owner",
	)
	.await
	.unwrap();
}

#[tokio::test]
async fn the_owner_asks_on_the_home_and_is_answered_from_every_node() {
	let b = need_bed!();
	owned(&b).await;
	let _lepis = start_lepis(&b).await;
	tokio::time::sleep(std::time::Duration::from_secs(1)).await;
	let home = connect(&b.home, "read_owner", "owner-pw").await;
	let reference = connect(&b.reference, "postgres", "x").await;

	let spread: bool = home
		.query_one("select lepis_read.is_spread()", &[])
		.await
		.unwrap()
		.get(0);
	assert!(spread);

	// The same answer as one Postgres with every row, and not the home's alone.
	let mut failures = Vec::new();
	for (sql, ordered) in [
		(
			"select count(*) as n, sum(total_cents) as cents from oracle.orders",
			true,
		),
		(
			"select tenant_id, count(*) from oracle.orders group by tenant_id order by 2 desc, 1 limit 7",
			true,
		),
		(
			"select order_id, placed_at from oracle.orders order by placed_at desc, order_id, tenant_id -- the last\n limit 5;",
			true,
		),
		(
			"select o.tenant_id, i.order_id from oracle.orders o join oracle.items i using (tenant_id, order_id) where o.total_cents > 90000",
			false,
		),
		// Two joins a single node cannot answer: through temporary copies, outside a transaction.
		(
			"select count(*) from oracle.orders a join oracle.orders b on a.total_cents = b.total_cents and a.order_id < b.order_id",
			true,
		),
		(
			"select tenant_id, order_id, row_number() over (order by total_cents desc, tenant_id, order_id) from oracle.orders order by 3 limit 20",
			true,
		),
		("select 1 where false", true),
		("select null::int as a, '' as b, e'x\\ty' as \"C d\"", true),
	] {
		let want = answer(&reference, sql, ordered).await.unwrap();
		match ask(&home, sql).await {
			Ok((_, mut rows)) => {
				if !ordered {
					rows.sort();
				}
				if rows != want {
					failures.push(format!(
						"{sql}\n  want {} rows, {:?}\n  got  {} rows, {:?}",
						want.len(),
						want.first(),
						rows.len(),
						rows.first()
					));
				}
			}
			Err(e) => failures.push(format!("{sql}\n  {e}")),
		}
	}
	assert!(failures.is_empty(), "{}", failures.join("\n"));
	let on_home: i64 = home
		.query_one("select count(*) from oracle.orders", &[])
		.await
		.unwrap()
		.get(0);
	let (columns, rows) = ask(&home, "select count(*) as n from oracle.orders")
		.await
		.unwrap();
	assert_eq!(columns, ["n"]);
	assert!(
		rows[0][0].as_deref().unwrap().parse::<i64>().unwrap() > on_home,
		"more than the home's own"
	);

	// Its caps.
	assert_eq!(
		ask_for(&home, "select * from oracle.orders", 20, 11, MB4)
			.await
			.unwrap()
			.1
			.len(),
		11
	);
	assert_eq!(
		ask_for(&home, "select * from oracle.orders limit 50", 20, 11, MB4)
			.await
			.unwrap()
			.1
			.len(),
		11
	);
	assert!(
		ask_for(
			&home,
			"select repeat('x', 3000000) from oracle.orders",
			20,
			11,
			MB4
		)
		.await
		.unwrap_err()
		.contains("larger than 4 MB")
	);
	let started = std::time::Instant::now();
	let e = ask_for(
		&home,
		"select count(*), max(pg_sleep(0.05)::text) from oracle.orders",
		1,
		11,
		MB4,
	)
	.await
	.unwrap_err();
	assert!(e.contains("timeout") || e.contains("did not finish"), "{e}");
	assert!(started.elapsed().as_secs() < 8);

	// It only reads, and as the owner at most.
	for (sql, says) in [
		("delete from oracle.orders", "one SELECT"),
		("select 1; drop table oracle.orders", "one SELECT"),
		(
			"with d as (delete from oracle.orders returning 1) select * from d",
			"may not also write",
		),
		("select oracle.sneaky()", "read-only"),
		(
			"select set_config('session_authorization', 'postgres', false)",
			"permission denied",
		),
		(
			"select set_config('role', 'postgres', false)",
			"permission denied",
		),
		(
			"select set_config('role', 'read_owner', false)",
			"permission denied",
		),
		("select rolpassword from pg_authid", "permission denied"),
		("select * from oracle.no_such_table", "does not exist"),
	] {
		match ask(&home, sql).await {
			Err(e) if e.contains(says) => {}
			other => failures.push(format!("{sql}: {other:?}, not {says}")),
		}
	}
	assert!(failures.is_empty(), "{}", failures.join("\n"));
	let made: bool = home
		.query_one(
			"select to_regclass('oracle.made_by_a_read') is not null",
			&[],
		)
		.await
		.unwrap()
		.get(0);
	assert!(!made);
	let (_, rows) = ask(&home, "select current_user::text, session_user::text, (select rolsuper from pg_roles where rolname = current_user)").await.unwrap();
	assert_eq!(
		rows[0],
		[
			Some("lepis_read".into()),
			Some("lepis_read".into()),
			Some("f".to_string())
		]
	);

	// A login broken by hand on one node is made right by the read after the one that failed.
	let n3 = connect(&b.data[1], "postgres", "x").await;
	n3.batch_execute("alter role lepis_read password 'other'; select pg_terminate_backend(pid) from pg_stat_activity where usename = 'lepis_read'").await.unwrap();
	let _ = ask(&home, "select count(*) from oracle.orders").await;
	let again = ask(&home, "select count(*) from oracle.orders").await;
	assert!(again.is_ok(), "{again:?}");

	// Nobody else may ask, and the owner sees nothing of the catalog. Nothing is left behind.
	let app = connect(&b.home, "lepis_app", "app-pw").await;
	for sql in [
		"select lepis_read.ask('select 1', 1, 1, 1, 'public', 'UTC')",
		"select lepis_read.is_spread()",
	] {
		let e = app.query(sql, &[]).await.unwrap_err();
		assert_eq!(e.code().map(|c| c.code()), Some("42501"), "{sql}");
	}
	for t in ["lepis.read_request", "lepis.node", "lepis.cluster"] {
		let e = home
			.query(&format!("select * from {t}"), &[])
			.await
			.unwrap_err();
		assert_eq!(e.code().map(|c| c.code()), Some("42501"), "{t}");
	}
	let admin = connect(&b.home, "postgres", "x").await;
	let left: i64 = admin
		.query_one("select count(*) from lepis.read_request", &[])
		.await
		.unwrap()
		.get(0);
	assert_eq!(left, 0);
	admin
		.batch_execute("alter database postgres owner to postgres")
		.await
		.unwrap();

	// A superuser's database: refused, never run with those rights.
	let id: i64 = admin
		.query_one(
			"select lepis_read.ask('select 1', 5, 1, 1000, 'public', 'UTC')",
			&[],
		)
		.await
		.unwrap()
		.get(0);
	n3.batch_execute("alter role lepis_read password 'other'; select pg_terminate_backend(pid) from pg_stat_activity where usename = 'lepis_read'").await.unwrap();
	let _ = take(&admin, id).await;
	admin.batch_execute("select lepis.bump()").await.unwrap();
	tokio::time::sleep(std::time::Duration::from_secs(1)).await;
	let id: i64 = admin
		.query_one(
			"select lepis_read.ask('select 1', 5, 1, 1000, 'public', 'UTC')",
			&[],
		)
		.await
		.unwrap()
		.get(0);
	assert!(take(&admin, id).await.unwrap_err().contains("superuser"));
}
