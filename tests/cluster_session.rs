//! A session's settings and role on every server it uses, and what cleans them: every answer is the one a
//! plain Postgres gives. Needs what `cluster_writes` needs. Skips without.

#[macro_use]
mod common;

use common::raw::*;
use common::*;
use lepis::wire::Message;

/// What drivers and pools send to clean a session's settings, by itself or glued to the next statement,
/// reaches every server the session used: DISCARD ALL (.NET's pool, PgBouncer's), RESET ALL.
#[tokio::test]
async fn a_session_is_cleaned_on_every_server() {
	let b = need_bed!();
	let lepis = start_lepis(&b).await;
	let [ta, tb, tc] = one_per_node(&b);
	let s = Say {
		a: ta,
		b: tb,
		c: tc,
	};
	let tz = |t: i64| {
		format!(
			"select current_setting('timezone'), current_setting('work_mem'), tenant_id from oracle.orders where tenant_id = {t} and order_id = 1"
		)
	};
	let (za, zb, zc) = (tz(ta), tz(tb), tz(tc));
	let (za, zb, zc) = (za.as_str(), zb.as_str(), zc.as_str());
	let (a, bb) = (s.set(ta, "1"), s.set(tb, "1"));
	let (a, bb) = (a.as_str(), bb.as_str());
	let set = "set timezone = 'UTC+3'";
	let by_key = "select status from oracle.orders where tenant_id = $1::bigint and order_id = 1";
	let sync = || just(b'S');
	let glued = |first: &str, t: i64| {
		let mut v = vec![q(first)];
		v.extend(run("", by_key, &[&t.to_string()]));
		v.push(sync());
		v
	};
	let who = |t: i64| {
		format!(
			"select current_user, current_setting('timezone'), tenant_id from oracle.orders where tenant_id = {t} and order_id = 1"
		)
	};
	let mut cases: Vec<Case> = Vec::new();
	for clean in [
		"reset all",
		"discard all",
		"reset timezone",
		"set timezone to default",
	] {
		let name: &'static str = Box::leak(format!("{clean}, after every server").into());
		cases.push((name, s.each(&[set, za, zb, clean, zc, za, zb])));
		let name: &'static str = Box::leak(format!("{clean}, then a SET").into());
		cases.push((
			name,
			s.each(&[set, za, zb, clean, "set work_mem = '7MB'", zb, za, zc]),
		));
	}
	for clean in ["reset all", "discard all"] {
		let name: &'static str = Box::leak(format!("{clean}, glued to the next").into());
		cases.push((
			name,
			vec![
				vec![q(set)],
				vec![q(zb)],
				glued(clean, tb),
				vec![q(zb)],
				glued(clean, ta),
				vec![q(za)],
			],
		));
	}
	cases.extend([
		(
			"reset all, rolled back",
			s.each(&[
				set,
				za,
				zb,
				"begin",
				zb,
				"reset all",
				zb,
				"rollback",
				za,
				zb,
				zc,
			]),
		),
		(
			"reset all, committed",
			s.each(&[
				set,
				za,
				zb,
				"begin",
				zb,
				"reset all",
				zb,
				"commit",
				za,
				zb,
				zc,
			]),
		),
		(
			"reset all in a transaction on several servers",
			s.each(&[
				set,
				za,
				"begin",
				a,
				bb,
				"reset all",
				zb,
				za,
				"commit",
				za,
				zb,
				zc,
			]),
		),
		(
			"discard all in a transaction",
			s.each(&["begin", bb, "discard all", "rollback", zb]),
		),
		(
			"a SET that fails keeps the others",
			s.each(&[set, "set work_mem = 'nonsense'", za, zb, zc]),
		),
		(
			"a string that fails after its SET",
			vec![
				s.string(&[set, "select 1/0"]),
				vec![q(za)],
				vec![q(zb)],
				vec![q(zc)],
			],
		),
		(
			"a string that fails after its RESET ALL",
			vec![
				vec![q(set)],
				vec![q(zb)],
				s.string(&["reset all", "select 1/0"]),
				vec![q(za)],
				vec![q(zb)],
				vec![q(zc)],
			],
		),
		(
			"a role outlives RESET ALL",
			s.each(&[
				"set role clean_member",
				set,
				"reset all",
				&who(ta),
				&who(tb),
				&who(tc),
				"discard all",
				&who(ta),
				&who(tb),
				&who(tc),
			]),
		),
		(
			"RESET ALL after a savepoint, taken back",
			s.each(&[
				set,
				zb,
				"begin",
				zb,
				"savepoint s",
				"reset all",
				zb,
				"rollback to s",
				zb,
				"commit",
				za,
				zb,
				zc,
			]),
		),
		(
			"RESET ALL twice, a SET between",
			s.each(&[
				set,
				zb,
				"reset all",
				"set work_mem = '7MB'",
				za,
				"reset all",
				set,
				zc,
				zb,
				za,
			]),
		),
		(
			"a write after RESET ALL in a transaction",
			s.each(&["begin", "reset all", a, bb, "commit"]),
		),
	]);
	// Several Syncs in one write: what each part set stands or falls with that part alone.
	let bad = "set work_mem = 'nonsense'";
	let mem = "set work_mem = '7MB'";
	for (name, parts) in [
		("a SET, then one that fails", vec![vec![set], vec![bad]]),
		("one that fails, then a SET", vec![vec![bad], vec![set]]),
		(
			"a part that fails after its SET, then a SET",
			vec![vec![set, "select 1/0"], vec![mem]],
		),
		(
			"a SET, RESET ALL, a SET",
			vec![vec![set], vec!["reset all"], vec![mem]],
		),
		(
			"a SET, a RESET ALL that is taken back, a SET",
			vec![vec![set], vec!["reset all", "select 1/0"], vec![mem]],
		),
		(
			"each before a read on another server",
			vec![
				vec![set],
				vec![zb],
				vec!["reset all"],
				vec![zc],
				vec![mem],
				vec![zb],
			],
		),
	] {
		let one_write: Vec<Message> = (parts.iter())
			.flat_map(|part| {
				(part.iter())
					.flat_map(|sql| run("", sql, &[]))
					.chain([sync()])
					.collect::<Vec<_>>()
			})
			.collect();
		// On connections the session has used before, and on fresh ones.
		for before in [vec![], vec![za, zb, zc]] {
			let name: &'static str =
				Box::leak(format!("in one write: {name} ({} used)", before.len()).into());
			let mut writes = s.each(&before);
			writes.push(one_write.clone());
			writes.extend(s.each(&[zb, za, zc]));
			cases.push((name, writes));
		}
	}
	for (_, address) in node_ids(&b)
		.iter()
		.chain([&(NodeId(0), b.reference.clone())])
	{
		let c = connect(address, "postgres", "x").await;
		c.batch_execute(
			"do $$ begin if not exists (select from pg_roles where rolname = 'clean_member') then create role clean_member; end if; end $$; \
			grant usage on schema oracle to clean_member; grant select on oracle.orders to clean_member; grant clean_member to lepis_app",
		)
		.await
		.unwrap();
	}
	let mut wrong = Vec::new();
	for mode in ["transaction", "session"] {
		let home = connect(&b.home, "postgres", "x").await;
		home.batch_execute(&format!(
			"update lepis.cluster set settings = settings || '{{\"pool_mode\": \"{mode}\"}}'; select lepis.bump()"
		))
		.await
		.unwrap();
		tokio::time::sleep(std::time::Duration::from_secs(2)).await;
		for w in differences(&b, &lepis, &s, cases.clone()).await {
			wrong.push(format!("{mode} mode, {w}"));
		}
	}
	assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// In transaction mode a server's connection goes from one client to another. What the first gave when it
/// logged in is never what a reset brings back for the second.
#[tokio::test]
async fn a_reset_on_a_connection_of_another_client_gives_this_clients_values() {
	let b = need_bed!();
	let lepis = start_lepis(&b).await;
	let home = connect(&b.home, "postgres", "x").await;
	home.batch_execute(
		"update lepis.cluster set settings = settings || '{\"pool_mode\": \"transaction\"}'; select lepis.bump()",
	)
	.await
	.unwrap();
	tokio::time::sleep(std::time::Duration::from_secs(2)).await;
	let [ta, tb, _] = one_per_node(&b);
	let read = |t: i64| {
		vec![q(&format!(
			"select current_setting('search_path'), current_setting('timezone'), pg_backend_pid() from oracle.orders where tenant_id = {t} and order_id = 1"
		))]
	};
	let pid = |out: &[String]| out[1].rsplit(' ').next().unwrap().to_string();
	let mut wrong = Vec::new();
	for (clean, options) in [
		("discard all", ""),
		("reset all", ""),
		("reset search_path", ""),
		("set search_path to default", ""),
		("discard all", "-c search_path=tenant_a"),
	] {
		for t in [ta, tb] {
			let at_login: &[(&str, &str)] = if options.is_empty() {
				&[("search_path", "tenant_a"), ("timezone", "UTC+5")]
			} else {
				&[("options", options)]
			};
			let mut first = Raw::with(&lepis, "lepis_app", "app-pw", at_login).await;
			let was = first.say(&read(t)).await;
			assert!(was[1].contains("tenant_a"), "{was:?}");
			// Idle for longer than a client keeps its own: the pool has it now.
			tokio::time::sleep(std::time::Duration::from_millis(400)).await;
			let mut second = Raw::with(
				&lepis,
				"lepis_app",
				"app-pw",
				&[("search_path", "tenant_b")],
			)
			.await;
			let before = second.say(&read(t)).await;
			second.say(&[q(clean)]).await;
			let after = second.say(&read(t)).await;
			for (when, out) in [("before", &before), ("after", &after)] {
				if !out[1].starts_with("(tenant_b, Etc/UTC") {
					wrong.push(format!(
						"{when} {clean} (first client's {at_login:?}, its connection taken over: {}): {}",
						pid(out) == pid(&was),
						out[1]
					));
				}
			}
			drop(first);
			tokio::time::sleep(std::time::Duration::from_millis(200)).await;
		}
	}
	assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// Two things this release says no to on a cluster, and a session that is clean after it did: a savepoint
/// in a transaction on several servers, and a DEALLOCATE of one name.
#[tokio::test]
async fn what_is_refused_leaves_the_sessions_values_as_they_were() {
	let b = need_bed!();
	let lepis = start_lepis(&b).await;
	let app = connect(&lepis, "lepis_app", "app-pw").await;
	let [a, b2, _] = one_per_node(&b);
	let zone = |t: i64| {
		format!(
			"select current_setting('timezone') from oracle.orders where tenant_id = {t} and order_id = 1"
		)
	};
	let add = |t: i64| {
		format!(
			"update oracle.orders set order_id = order_id where tenant_id = {t} and order_id = 1"
		)
	};
	app.batch_execute("set timezone = 'UTC+3'").await.unwrap();
	for sql in ["begin", &add(a), &add(b2)] {
		app.batch_execute(sql).await.unwrap();
	}
	for (sql, code) in [
		("savepoint s", "0A000"),
		("rollback", ""),
		("deallocate nothing", "0A000"),
	] {
		let e = app.batch_execute(sql).await.err();
		let got = e.as_ref().and_then(|e| e.as_db_error());
		assert_eq!(got.map_or("", |e| e.code().code()), code, "{sql}");
	}
	for t in [a, b2] {
		let row = app.query_one(&zone(t), &[]).await.unwrap();
		assert_eq!(row.get::<_, String>(0), "UTC+3");
	}
	app.batch_execute("reset all").await.unwrap();
	for t in [a, b2] {
		let row = app.query_one(&zone(t), &[]).await.unwrap();
		assert_ne!(row.get::<_, String>(0), "UTC+3");
	}
}

/// Row security by a setting of the session, on a table over every server: after a pool's reset the next
/// user sees that user's rows, and one who set nothing sees none.
#[tokio::test]
async fn after_a_reset_nobody_sees_the_rows_of_the_user_before() {
	let b = need_bed!();
	let policy = "alter table oracle.events enable row level security; alter table oracle.events force row level security; \
		drop policy if exists by_kind on oracle.events; create policy by_kind on oracle.events using (kind = current_setting('app.kind', true))";
	let servers: Vec<String> = (node_ids(&b).into_iter().map(|(_, a)| a))
		.chain([b.reference.clone()])
		.collect();
	for at in &servers {
		(connect(at, "postgres", "x").await)
			.batch_execute(policy)
			.await
			.unwrap();
	}
	let lepis = start_lepis(&b).await;
	let sql = "select kind, count(*) from oracle.events group by kind order by kind";
	let mut wrong = Vec::new();
	for mode in ["transaction", "session"] {
		(connect(&b.home, "postgres", "x").await)
			.batch_execute(&format!(
				"update lepis.cluster set settings = settings || '{{\"pool_mode\": \"{mode}\"}}'; select lepis.bump()"
			))
			.await
			.unwrap();
		tokio::time::sleep(std::time::Duration::from_secs(2)).await;
		for clean in ["reset all", "discard all", "reset app.kind"] {
			// The idle moment is what gives a session's connections back to the router's pool.
			for idle in [0, 200] {
				let c = connect(&lepis, "lepis_app", "app-pw").await;
				let pause = || tokio::time::sleep(std::time::Duration::from_millis(idle));
				for (say, want) in [
					("set app.kind = 'alarm'", &["alarm"][..]),
					(clean, &[]),
					("set app.kind = 'boot'", &["boot"]),
				] {
					c.batch_execute(say).await.unwrap();
					pause().await;
					let rows = c.query(sql, &[]).await.unwrap();
					let got: Vec<&str> = rows.iter().map(|r| r.get(0)).collect();
					pause().await;
					if got != want {
						wrong.push(format!(
							"{mode} mode, {clean}, idle {idle} ms: after {say}, rows of {got:?} instead of {want:?}"
						));
					}
				}
			}
		}
	}
	for at in &servers {
		(connect(at, "postgres", "x").await)
			.batch_execute("drop policy by_kind on oracle.events; alter table oracle.events no force row level security; alter table oracle.events disable row level security")
			.await
			.unwrap();
	}
	assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// One server is enough: a table that only the home has, and more clients than connections, each with a
/// setting of its own given at login. Every answer is by the client's own, and nobody waits for ever because
/// the idle connections are of clients who gave something else.
#[tokio::test]
async fn a_client_never_gets_what_another_gave_at_its_login() {
	let b = need_bed!();
	let home = connect(&b.home, "postgres", "x").await;
	home.batch_execute(
		"update lepis.cluster set settings = settings || '{\"pool_mode\": \"transaction\"}'; select lepis.bump(); \
		drop table if exists public.by_login; create table public.by_login (kind text); \
		insert into public.by_login select 'k' || i from generate_series(0, 9) i; \
		alter table public.by_login enable row level security; grant select on public.by_login to lepis_app; \
		create policy p on public.by_login using (kind = current_setting('app.kind', true))",
	)
	.await
	.unwrap();
	let slots = 3;
	let lepis = start_lepis_with(
		&b,
		&[
			("LEPIS_POOL_SIZE", &slots.to_string()),
			("LEPIS_QUEUE_WAIT_MS", "8000"),
		],
	)
	.await;
	let began = std::time::Instant::now();
	let clients = (0..10).map(|i| {
		let lepis = lepis.clone();
		tokio::spawn(async move {
			let options = format!("-c app.kind=k{i}");
			// The last two gave nothing, or gave it as a parameter of its own.
			let at_login: Vec<(&str, &str)> = match i {
				8 => Vec::new(),
				9 => vec![("app.kind", "k9")],
				_ => vec![("options", &options)],
			};
			let want = if i == 8 {
				"(-)".into()
			} else {
				format!("(k{i})")
			};
			let mut c = Raw::with(&lepis, "lepis_app", "app-pw", &at_login).await;
			let (mut wrong, mut slowest) = (Vec::new(), std::time::Duration::ZERO);
			for n in 0..40 {
				let sql = "select coalesce(string_agg(kind, ','), '-') from public.by_login";
				let t = std::time::Instant::now();
				let out = c.say(&[q(sql)]).await;
				slowest = slowest.max(t.elapsed());
				let row = out.get(1).cloned().unwrap_or_default();
				if row != want {
					wrong.push(format!("client {i}, query {n}: {row} instead of {want}"));
				}
				// Long enough for its connection to be anybody's.
				if n % 4 == 0 {
					tokio::time::sleep(std::time::Duration::from_millis(60 + i * 3)).await;
				}
			}
			(wrong, slowest)
		})
	});
	let clients: Vec<_> = clients.collect();
	let (mut wrong, mut slowest) = (Vec::new(), std::time::Duration::ZERO);
	for c in clients {
		let (w, s) = c.await.unwrap();
		wrong.extend(w);
		slowest = slowest.max(s);
	}
	eprintln!(
		"10 kinds of login over {slots} connections: 400 queries in {:?}, the slowest {slowest:?}, {} wrong",
		began.elapsed(),
		wrong.len()
	);
	home.batch_execute("drop table public.by_login")
		.await
		.unwrap();
	assert!(
		wrong.is_empty(),
		"\n{}",
		wrong[..wrong.len().min(12)].join("\n")
	);
}
