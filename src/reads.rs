//! Reads asked for from inside the home node: the database's owner calls `lepis_read.ask` there (a
//! pg_cron job, which runs on the home and would see only the home's rows), and the router runs the
//! query across the nodes and leaves the answer for `lepis_read.take` (catalog_reads.sql).
//!
//! The router does it as its own client, through its own listener, so a read is planned, merged,
//! joined and refused exactly as an application's. It signs in as `lepis_read`, a login of its own
//! whose password is derived from the service login's (as `lepis_shuffle`'s is), so nothing is
//! stored. That login has the database owner's rights by inheriting them and no more: never the
//! service login with SET SESSION AUTHORIZATION, which the query itself could undo
//! (`set_config('session_authorization', …)`) and be a superuser.
//!
//! A read cannot write. It runs in a READ ONLY transaction. A join the router answers with
//! temporary copies cannot run in one; that read, and only that, runs again outside it when
//! `replica::read_only` says the statement can do nothing but read.

use std::sync::Arc;
use std::time::Duration;

use pg_query::NodeEnum;

use crate::backend::{self, Backend, BackendError};
use crate::catalog::{Catalog, quote_ident, quote_literal};
use crate::config::{NodeAddress, SslMode};
use crate::live;
use crate::replica;
use crate::route;
use crate::scram::{ClientCredential, Verifier};
use crate::server::App;
use crate::twopc;
use crate::wire;

pub const READS_SQL: &str = include_str!("catalog_reads.sql");
/// The login a read runs as.
pub const READ_ROLE: &str = "lepis_read";

const RETRY: Duration = Duration::from_secs(2);
/// Past the read's own limit, which the nodes keep: how long to wait for them to say so.
const GRACE: Duration = Duration::from_secs(3);

const CLAIM: &str = "update lepis.read_request set state = 'running' where id = (\
	select id from lepis.read_request where state = 'queued' \
	and asked_at > now() - make_interval(secs => seconds) order by id limit 1 for update skip locked) \
	returning id, sql, seconds, max_rows, max_bytes, search_path, time_zone";

struct Request {
	id: String,
	sql: String,
	seconds: u64,
	max_rows: usize,
	max_bytes: usize,
	search_path: String,
	time_zone: String,
}

#[derive(Debug, Default, PartialEq)]
struct Answer {
	columns: Vec<String>,
	rows: Vec<Vec<Option<String>>>,
}

fn derived(service_password: &str, what: &[u8]) -> [u8; 32] {
	use hmac::{Hmac, Mac};
	let mut m = <Hmac<sha2::Sha256> as Mac>::new_from_slice(service_password.as_bytes())
		.expect("any key length");
	m.update(what);
	m.finalize().into_bytes().into()
}

/// `lepis_read`'s password: derived, so every router has the same one and none is stored.
fn read_password(service_password: &str) -> String {
	derived(service_password, b"lepis_read")
		.iter()
		.map(|b| format!("{b:02x}"))
		.collect()
}

/// Makes the login on a node, or makes it right. The verifier is derived too, so it is the same on
/// every node (L11) and setting it again changes nothing. An owner that is a superuser is refused: a
/// read never runs with a superuser's rights.
fn role_sql(service_password: &str, owner: &str) -> String {
	let verifier = Verifier::from_password(
		&read_password(service_password),
		&derived(service_password, b"lepis_read salt")[..16],
		4096,
	);
	let (role, o) = (quote_ident(READ_ROLE), quote_ident(owner));
	format!(
		"do $lepis$ begin \
		if (select rolsuper from pg_roles where rolname = {name}) then \
		raise exception 'the owner of this database is a superuser, and a read for it is not run with those rights'; end if; \
		begin create role {role} login; exception when duplicate_object or unique_violation then null; end; \
		end $lepis$; \
		alter role {role} with login nosuperuser inherit nocreatedb nocreaterole noreplication nobypassrls password {pw}; \
		grant {o} to {role} with admin false, inherit true, set false",
		name = quote_literal(owner),
		pw = quote_literal(&verifier.encode()),
	)
}

/// The statement as it is sent: less its closing semicolon, and with a LIMIT when it has none of
/// its own, which the router pushes to the nodes. On a line of its own: the query may end in a
/// `--` comment. One statement that returns rows, or a sentence saying it is not.
fn limited(sql: &str, max_rows: usize) -> Result<String, String> {
	let text = sql
		.trim()
		.trim_end_matches(|c: char| c == ';' || c.is_whitespace());
	let parsed = crate::parse::parse(text).map_err(|e| e.to_string())?;
	let [one] = parsed.protobuf.stmts.as_slice() else {
		return Err("a read is one SELECT".into());
	};
	match one.stmt.as_deref().and_then(|s| s.node.as_ref()) {
		Some(NodeEnum::SelectStmt(s)) => Ok(
			if s.limit_count.is_none() && s.limit_offset.is_none() && s.locking_clause.is_empty() {
				format!("{text}\nlimit {max_rows}")
			} else {
				text.to_string()
			},
		),
		_ => Err("a read is one SELECT".into()),
	}
}

/// A search path as `SET` takes it, every name a literal of its own.
fn path_list(path: &str) -> String {
	let names = crate::roles::split_list(path);
	if names.is_empty() {
		return "''".into();
	}
	names
		.iter()
		.map(|n| quote_literal(n))
		.collect::<Vec<_>>()
		.join(", ")
}

fn said(e: &BackendError) -> String {
	match e {
		BackendError::Refused(m) => {
			let fields = wire::parse_error_fields(&m.body);
			let field = |f: u8| {
				fields
					.iter()
					.find(|(k, _)| *k == f)
					.map(|(_, v)| v.as_str())
			};
			match (field(b'M').unwrap_or("the query failed"), field(b'H')) {
				(m, Some(h)) => format!("{m} ({h})"),
				(m, None) => m.to_string(),
			}
		}
		e => e.to_string(),
	}
}

fn column_names(body: &[u8]) -> Option<Vec<String>> {
	let n = u16::from_be_bytes(body.get(..2)?.try_into().ok()?) as usize;
	let mut rest = &body[2..];
	let mut out = Vec::with_capacity(n);
	for _ in 0..n {
		let end = rest.iter().position(|b| *b == 0)?;
		out.push(String::from_utf8_lossy(&rest[..end]).into_owned());
		rest = rest.get(end + 1 + 18..)?;
	}
	Some(out)
}

enum Ran {
	Answered(Answer),
	/// The statement did not run: what to tell the asker, and the SQLSTATE.
	Failed(String, Option<String>),
}

/// One statement through the extended protocol, which takes no second one. Rows past `max_rows`
/// are read and let go, so the session stays usable; the asker's LIMIT keeps them few.
async fn rows_of(
	b: &mut Backend,
	sql: &str,
	max_rows: usize,
	max_bytes: usize,
) -> Result<Ran, BackendError> {
	let mut out = Vec::new();
	for m in [
		wire::Body::new()
			.cstr("")
			.cstr(sql)
			.bytes(&0u16.to_be_bytes())
			.message(b'P'),
		wire::Body::new()
			.cstr("")
			.cstr("")
			.bytes(&[0u8; 6])
			.message(b'B'),
		wire::Body::new().bytes(b"P").cstr("").message(b'D'),
		wire::Body::new().cstr("").i32(0).message(b'E'),
		wire::Message::new(b'S', Vec::new()),
	] {
		out.extend_from_slice(&m.encode());
	}
	wire::write_all(&mut b.stream, &out).await?;
	let mut answer = Answer::default();
	let mut bytes = 0usize;
	let mut error = None;
	loop {
		let m = wire::read_message(&mut b.stream, crate::frame::MAX_MESSAGE_LEN).await?;
		match m.tag {
			b'T' => {
				answer.columns = column_names(&m.body).ok_or_else(|| {
					BackendError::Unsupported("a malformed RowDescription".into())
				})?;
			}
			b'D' if answer.rows.len() < max_rows => {
				bytes += m.body.len();
				if bytes > max_bytes {
					// The rest is not worth reading: the caller drops the session.
					return Ok(Ran::Failed(
						format!(
							"the result is larger than {} MB; ask for fewer rows or columns",
							(max_bytes / (1024 * 1024)).max(1)
						),
						None,
					));
				}
				answer.rows.push(
					wire::parse_data_row(&m.body)?
						.into_iter()
						.map(|c| c.map(|v| String::from_utf8_lossy(&v).into_owned()))
						.collect(),
				);
			}
			b'E' => error = Some(BackendError::Refused(m)),
			b'Z' => break,
			_ => {}
		}
	}
	Ok(match error {
		Some(e) => Ran::Failed(said(&e), e.sqlstate()),
		None => Ran::Answered(answer),
	})
}

async fn read(
	b: &mut Backend,
	r: &Request,
	sql: &str,
) -> Result<Result<Answer, String>, BackendError> {
	for (name, value) in [
		("statement_timeout", format!("{}s", r.seconds)),
		("search_path", r.search_path.clone()),
		("timezone", r.time_zone.clone()),
	] {
		let value = if name == "search_path" {
			path_list(&value)
		} else {
			quote_literal(&value)
		};
		b.simple(&format!("set {name} = {value}")).await?;
	}
	b.simple("begin read only").await?;
	let ran = rows_of(b, sql, r.max_rows, r.max_bytes).await?;
	match ran {
		Ran::Answered(a) => {
			b.simple("commit").await?;
			Ok(Ok(a))
		}
		Ran::Failed(_, Some(code))
			if code == route::NOT_ACROSS_NODES && replica::read_only(sql) =>
		{
			b.simple("rollback").await?;
			Ok(match rows_of(b, sql, r.max_rows, r.max_bytes).await? {
				Ran::Answered(a) => Ok(a),
				Ran::Failed(m, _) => Err(m),
			})
		}
		Ran::Failed(m, _) => Ok(Err(m)),
	}
}

/// Runs one request as a client of this router at `router`.
async fn run_one(app: &App, router: &NodeAddress, r: &Request) -> Result<Answer, String> {
	let sql = limited(&r.sql, r.max_rows)?;
	let params = vec![
		("user".to_string(), READ_ROLE.to_string()),
		("database".to_string(), app.config.service.database.clone()),
		(
			"application_name".to_string(),
			"snout-lepis read".to_string(),
		),
	];
	let mut b = backend::connect(
		router,
		None,
		&params,
		ClientCredential::Password(read_password(&app.config.service.password)),
	)
	.await
	.map_err(|e| said(&e))?;
	let (pid, key) = (b.pid, b.key.clone());
	let limit = Duration::from_secs(r.seconds) + GRACE;
	let done = tokio::time::timeout(limit, read(&mut b, r, &sql)).await;
	match done {
		Ok(Ok(answer)) => {
			b.close().await;
			answer
		}
		Ok(Err(e)) => Err(said(&e)),
		Err(_) => {
			app.cancels.cancel(pid, &key).await;
			crate::router::spread::cancel(pid, &key).await;
			Err(format!(
				"the query did not finish within {} seconds",
				r.seconds
			))
		}
	}
}

/// The login on every node a read may reach.
async fn make_role(app: &App, catalog: &Catalog) -> Result<(), String> {
	let mut home = twopc::home_service(app, "reads")
		.await
		.map_err(|e| e.to_string())?;
	let owner = home
		.query(
			"select pg_get_userbyid(datdba) from pg_database where datname = current_database()",
			&[],
		)
		.await
		.map_err(|e| said(&e))?
		.into_iter()
		.next()
		.and_then(|r| r.into_iter().next().flatten())
		.ok_or("the database has no owner")?;
	let sql = role_sql(&app.config.service.password, &owner);
	let made = home.simple(&sql).await;
	home.close().await;
	made.map_err(|e| said(&e))?;
	for id in twopc::writable_nodes(catalog) {
		let Some(node) = catalog.nodes.get(&id).filter(|n| !n.home) else {
			continue;
		};
		let mut b = twopc::node_service(app, node, "reads")
			.await
			.map_err(|e| format!("{}: {e}", node.name))?;
		let made = b.simple(&sql).await;
		b.close().await;
		made.map_err(|e| format!("{}: {}", node.name, said(&e)))?;
	}
	app.verifiers.forget(READ_ROLE);
	Ok(())
}

fn request(row: &[Option<String>]) -> Option<Request> {
	let get = |i: usize| row.get(i).cloned().flatten();
	Some(Request {
		id: get(0)?,
		sql: get(1)?,
		seconds: get(2)?.parse().ok()?,
		max_rows: get(3)?.parse().ok()?,
		max_bytes: get(4)?.parse().ok()?,
		search_path: get(5)?,
		time_zone: get(6)?,
	})
}

/// `None` from the home node means the cluster has no catalog yet.
async fn serve_once(app: &Arc<App>, router: &NodeAddress) -> Result<(), String> {
	if app.catalog().is_none() {
		return Ok(());
	}
	let mut b = live::service_conn(app).await?;
	live::one(&mut b, READS_SQL).await?;
	live::one(&mut b, "listen lepis_read").await?;
	let mut role_for: Option<i64> = None;
	loop {
		let Some(r) = live::one(&mut b, CLAIM)
			.await?
			.first()
			.and_then(|r| request(r))
		else {
			live::wait(&mut b).await?;
			continue;
		};
		let Some(catalog) = app.catalog() else {
			return Ok(());
		};
		// Made again whenever the catalog moves: a node may have joined since.
		let ready = if role_for == Some(catalog.epoch) {
			Ok(())
		} else {
			make_role(app, &catalog).await
		};
		let answer = match ready {
			Ok(()) => {
				role_for = Some(catalog.epoch);
				run_one(app, router, &r).await
			}
			Err(e) => Err(e),
		};
		if let Err(e) = &answer {
			// Its login may be what is wrong (changed or dropped by hand): made again next time.
			role_for = None;
			tracing::debug!(id = %r.id, "a read asked for on the home node: {e}");
		}
		let set = match answer {
			Ok(a) => format!(
				"state = 'done', columns = {}, rows = {}",
				quote_literal(&serde_json::json!(a.columns).to_string()),
				quote_literal(&serde_json::json!(a.rows).to_string())
			),
			Err(e) => format!("state = 'failed', error = {}", quote_literal(&e)),
		};
		live::one(
			&mut b,
			&format!("update lepis.read_request set {set} where id = {}", r.id),
		)
		.await?;
	}
}

/// Answers the reads asked for on the home node, for as long as the router runs. `at` is where
/// this router's own listener is.
pub async fn run(app: Arc<App>, at: std::net::SocketAddr) {
	let host = match at.ip() {
		ip if !ip.is_unspecified() => ip.to_string(),
		std::net::IpAddr::V4(_) => "127.0.0.1".to_string(),
		std::net::IpAddr::V6(_) => "::1".to_string(),
	};
	let router = NodeAddress {
		host,
		port: at.port(),
		sslmode: SslMode::Disable,
		ca_file: None,
	};
	loop {
		if let Err(e) = serve_once(&app, &router).await {
			tracing::debug!("reads asked for on the home node: {e}; trying again");
		}
		tokio::time::sleep(RETRY).await;
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_read_gets_a_limit_unless_it_has_its_own() {
		let l = |s| limited(s, 11);
		assert_eq!(l("select 1;").unwrap(), "select 1\nlimit 11");
		assert_eq!(l("select 1 -- all ;").unwrap(), "select 1 -- all\nlimit 11");
		assert_eq!(
			l("select a from t limit 3").unwrap(),
			"select a from t limit 3"
		);
		assert_eq!(
			l("select a from t offset 3").unwrap(),
			"select a from t offset 3"
		);
		assert_eq!(
			l("select a from (select a from t limit 3) x").unwrap(),
			"select a from (select a from t limit 3) x\nlimit 11"
		);
		for no in [
			"delete from t",
			"select 1; select 2",
			"set role x",
			"commit",
			"explain select 1",
		] {
			assert_eq!(l(no).unwrap_err(), "a read is one SELECT", "{no}");
		}
	}

	#[test]
	fn the_login_is_the_same_wherever_it_is_made_and_has_only_the_owners_rights() {
		let s = role_sql("pw", "app_owner");
		assert_eq!(s, role_sql("pw", "app_owner"));
		assert_ne!(s, role_sql("other", "app_owner"));
		assert!(
			!s.contains(&read_password("pw")),
			"the verifier, never the password"
		);
		assert!(
			s.contains("nosuperuser inherit nocreatedb nocreaterole noreplication nobypassrls")
		);
		assert!(s.contains("with admin false, inherit true, set false"));
	}

	#[test]
	fn a_search_path_cannot_carry_a_statement() {
		assert_eq!(path_list(""), "''");
		assert_eq!(path_list("public, \"My Schema\""), "'public', 'My Schema'");
		assert_eq!(path_list("public; drop table t"), "'public; drop table t'");
	}

	#[test]
	fn names_are_read_from_a_row_description() {
		let mut b = 2u16.to_be_bytes().to_vec();
		for n in ["id", "?column?"] {
			b.extend_from_slice(n.as_bytes());
			b.extend_from_slice(&[0u8; 19]);
		}
		assert_eq!(column_names(&b).unwrap(), ["id", "?column?"]);
		assert_eq!(column_names(&b[..10]), None);
	}
}
