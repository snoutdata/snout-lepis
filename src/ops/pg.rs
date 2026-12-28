//! The operations engine as a client of the nodes: Lepis's service login (the same one live.rs
//! reads the catalog with) to any node the catalog names, simple-protocol statements, rows as
//! text, and errors that keep their SQLSTATE so a step can tell "try again" from "stop".

use std::fmt;
use std::sync::Arc;

use crate::backend::{self, Backend};
use crate::catalog::{Node, quote_literal};
use crate::config::NodeAddress;
use crate::scram::ClientCredential;
use crate::server::App;
use crate::wire;

pub type Rows = Vec<Vec<Option<String>>>;

/// The same text for the same value on every server.
const SAME_TEXT_SQL: &str = "set datestyle = 'ISO, YMD'; set intervalstyle = 'postgres'; \
	set extra_float_digits = 1; set timezone = 'UTC'; set bytea_output = 'hex'";

/// The replication origin Lepis's own writes carry: a change stream drops a
/// transaction with an origin, so rows Lepis copies, replays or deletes while it moves data are
/// never sent as the customer's changes.
pub const ORIGIN: &str = "lepis";

/// A node at Postgres 17 or 18 cannot share one origin between sessions: a second Lepis session
/// writing there at once takes `lepis_2`, then `lepis_3`, up to this many.
const ORIGIN_SPARES: u32 = 8;

/// The path the database has, until the transaction ends: for a statement that runs the app's own code in a session of
/// Lepis's. A row written into a table runs what its CHECKs and generated columns call, a DELETE or a TRUNCATE its
/// triggers, and that code finds what it names as it did before Lepis had a path of its own. The deferred triggers run
/// at the COMMIT, so a transaction ends on this path. Whatever follows it writes every function, operator, type and
/// table of ours with its schema: on that path a plain name may be the app's.
pub const APPS_PATH: &str = "set local search_path to default";

/// `sql` on the app's path (`APPS_PATH`) in the middle of a transaction that goes on with statements of ours.
pub fn on_apps_path(sql: &str) -> String {
	format!(
		"{APPS_PATH}; {sql}; set local search_path = {}",
		backend::OWN_PATH
	)
}

/// What went wrong, with the node's SQLSTATE when a node said it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpError {
	pub code: Option<String>,
	pub message: String,
	/// For a refusal: what kind, stable and machine-readable (the admin API sends it).
	pub kind: Option<Kind>,
}

impl OpError {
	pub fn new(m: impl Into<String>) -> OpError {
		OpError {
			code: None,
			message: m.into(),
			kind: None,
		}
	}

	/// A refusal the caller can fix: wrong arguments, a precondition that does not hold.
	pub fn refused(kind: Kind, m: impl Into<String>) -> OpError {
		OpError {
			code: Some("0A000".into()),
			message: m.into(),
			kind: Some(kind),
		}
	}

	pub fn is(&self, code: &str) -> bool {
		self.code.as_deref() == Some(code)
	}
}

impl fmt::Display for OpError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match &self.code {
			Some(c) => write!(f, "{} ({c})", self.message),
			None => f.write_str(&self.message),
		}
	}
}

impl std::error::Error for OpError {}

impl From<wire::WireError> for OpError {
	fn from(e: wire::WireError) -> Self {
		OpError::new(e.to_string())
	}
}

fn node_error(m: &wire::Message, context: &str) -> OpError {
	let fields = wire::parse_error_fields(&m.body);
	let get = |k: u8| fields.iter().find(|(f, _)| *f == k).map(|(_, v)| v.clone());
	OpError {
		code: get(b'C'),
		message: format!("{context}: {}", get(b'M').unwrap_or_default()),
		kind: None,
	}
}

/// How the engine reaches one node: its address as the router sees it.
#[derive(Clone, Debug)]
pub struct Target {
	pub label: String,
	pub address: NodeAddress,
	pub dbname: String,
}

impl Target {
	pub fn of(app: &App, n: &Node) -> Target {
		Target {
			label: format!("{} ({}:{})", n.name, n.host, n.port),
			address: NodeAddress {
				host: n.host.clone(),
				port: n.port,
				sslmode: n.sslmode,
				ca_file: app.config.home().ca_file.clone(),
			},
			dbname: n.dbname.clone(),
		}
	}

	pub fn home(app: &App) -> Target {
		Target {
			label: format!("home ({})", app.config.home()),
			address: app.config.home(),
			dbname: app.config.service.database.clone(),
		}
	}
}

/// One session on one node as the service login.
pub struct Pg {
	b: Backend,
	pub label: String,
	address: NodeAddress,
	/// This session writes under the `lepis` origin (`own_writes`).
	own: bool,
}

impl Pg {
	pub async fn connect(app: &App, t: &Target) -> Result<Pg, OpError> {
		let tls = crate::tls::client_config(&t.address).map_err(OpError::new)?;
		let s = &app.config.service;
		let mut params = backend::own_session(&s.user, &t.dbname, "snout-lepis ops");
		// Set below and not at the start, so that the session's default stays the database's (`on_apps_path`).
		params.retain(|(k, _)| k != "search_path");
		let b = backend::connect(
			&t.address,
			tls.as_ref(),
			&params,
			ClientCredential::Password(s.password.clone()),
		)
		.await
		.map_err(|e| match e {
			backend::BackendError::Refused(m) => node_error(&m, &t.label),
			other => OpError::new(format!("{}: {other}", t.label)),
		})?;
		let mut pg = Pg {
			b,
			label: t.label.clone(),
			address: t.address.clone(),
			own: false,
		};
		// A value read as text on one server and written on another means the same on both, whatever their databases'
		// settings are: a row, a key, a default's date.
		pg.simple(&format!(
			"set search_path = {}; {SAME_TEXT_SQL}",
			backend::OWN_PATH
		))
		.await?;
		Ok(pg)
	}

	/// From here on this session's writes are Lepis's own: every transaction it commits carries
	/// the replication origin `lepis`, so a change stream drops it. Called by
	/// every Lepis session that writes rows (a copy, a capture-log replay, a cleanup delete, a
	/// cutover's TRUNCATE ONLY). Idempotent. The origin is made on the node if it is missing. On
	/// Postgres 19 a second session shares it with the one holding it; on 17 and 18 it takes
	/// `lepis_2` and on (`ORIGIN_SPARES`). Never for a session that writes a chunk-move marker
	/// (`stream::emit_markers`), which must reach the readers.
	pub async fn own_writes(&mut self) -> Result<(), OpError> {
		if self.own {
			return Ok(());
		}
		let shares =
			self.value(
				"select (current_setting('server_version_num')::int >= 190000)::text",
				&[],
			)
			.await?
			.as_deref() == Some("true");
		let mut names = vec![ORIGIN.to_string()];
		if !shares {
			names.extend((2..=ORIGIN_SPARES).map(|i| format!("{ORIGIN}_{i}")));
		}
		let mut last = None;
		for name in &names {
			match self.take_origin(name, shares).await {
				Ok(()) => {
					self.own = true;
					return Ok(());
				}
				Err(e) if e.is("55006") => last = Some(e),
				Err(e) if e.is("42501") => {
					return Err(OpError::new(format!(
						"{}: Lepis's service login may not set a replication origin, which its own writes carry so a change stream leaves them out; make it SUPERUSER, or grant it EXECUTE on pg_replication_origin_create(text) and pg_replication_origin_session_setup",
						self.label
					)));
				}
				Err(e) => return Err(e),
			}
		}
		Err(last.unwrap_or_else(|| OpError::new("no replication origin was free")))
	}

	/// Makes origin `name` if missing and sets this session up with it (sharing it, on 19, with
	/// the session the refusal names).
	async fn take_origin(&mut self, name: &str, shares: bool) -> Result<(), OpError> {
		let lit = quote_literal(name);
		self.simple(&format!(
			"do $lepis_origin$ begin \
			if not exists (select from pg_catalog.pg_replication_origin where roname = {lit}) then \
			perform pg_catalog.pg_replication_origin_create({lit}); end if; \
			exception when unique_violation then null; end $lepis_origin$"
		))
		.await?;
		let mut tries = 0;
		loop {
			let e = match self
				.simple(&format!(
					"select pg_catalog.pg_replication_origin_session_setup({lit})"
				))
				.await
			{
				Ok(_) => return Ok(()),
				Err(e) => e,
			};
			tries += 1;
			let Some(pid) = holder_pid(&e.message).filter(|_| shares && e.is("55006")) else {
				return Err(e);
			};
			match self
				.simple(&format!(
					"select pg_catalog.pg_replication_origin_session_setup({lit}, {pid})"
				))
				.await
			{
				Ok(_) => return Ok(()),
				// The holder let go in between: take it, or share with whoever has it now.
				Err(e) if tries < 3 => tracing::debug!("{}: origin {name}: {e}", self.label),
				Err(e) => return Err(e),
			}
		}
	}

	/// Debug builds only: a statement that writes rows of a table that is not Lepis's own
	/// bookkeeping, from a session not under the `lepis` origin, fails.
	#[cfg(debug_assertions)]
	fn check_own(&self, sql: &str) -> Result<(), OpError> {
		match writes_rows(sql) {
			Some(t) if !self.own => Err(OpError::new(format!(
				"{}: Lepis wrote rows of {t} without the replication origin {ORIGIN} (Pg::own_writes first)",
				self.label
			))),
			_ => Ok(()),
		}
	}

	#[cfg(not(debug_assertions))]
	fn check_own(&self, _sql: &str) -> Result<(), OpError> {
		Ok(())
	}

	/// Whether this session writes under the `lepis` origin.
	pub fn is_own(&self) -> bool {
		self.own
	}

	/// The node's process id for this session (what `pg_blocking_pids` names).
	pub fn pid(&self) -> i32 {
		self.b.pid
	}

	/// One or more statements in the simple protocol; the rows of all of them, as text.
	pub async fn simple(&mut self, sql: &str) -> Result<Rows, OpError> {
		self.check_own(sql)?;
		wire::write_all(&mut self.b.stream, &wire::query(sql).encode()).await?;
		let mut rows = Vec::new();
		let mut error = None;
		loop {
			let m = wire::read_message(&mut self.b.stream, 64 * 1024 * 1024).await?;
			match m.tag {
				b'D' => rows.push(
					wire::parse_data_row(&m.body)?
						.into_iter()
						.map(|c| c.map(|v| String::from_utf8_lossy(&v).into_owned()))
						.collect(),
				),
				b'E' => error = Some(node_error(&m, &self.label)),
				b'Z' => break,
				_ => {}
			}
		}
		match error {
			Some(e) => Err(e),
			None => Ok(rows),
		}
	}

	/// One statement with text parameters (extended protocol).
	pub async fn query(&mut self, sql: &str, params: &[&str]) -> Result<Rows, OpError> {
		self.check_own(sql)?;
		self.b.query(sql, params).await.map_err(|e| match e {
			backend::BackendError::Refused(m) => node_error(&m, &self.label),
			other => OpError::new(format!("{}: {other}", self.label)),
		})
	}

	/// The first column of the first row, if any.
	pub async fn value(&mut self, sql: &str, params: &[&str]) -> Result<Option<String>, OpError> {
		Ok(self
			.query(sql, params)
			.await?
			.into_iter()
			.next()
			.and_then(|r| r.into_iter().next().flatten()))
	}

	/// What it takes to cancel this session's statement from elsewhere, while the session itself
	/// is busy waiting for it.
	pub fn canceller(&self) -> Canceller {
		Canceller {
			address: self.address.clone(),
			pid: self.b.pid,
			key: self.b.key.clone(),
		}
	}

	pub async fn close(self) {
		self.b.close().await;
	}
}

/// The process id in "replication origin with ID 1 is already active for PID 123".
fn holder_pid(message: &str) -> Option<i32> {
	let at = message.rfind("PID ")? + 4;
	let digits: String = message[at..]
		.chars()
		.take_while(char::is_ascii_digit)
		.collect();
	digits.parse().ok()
}

/// The table a statement writes rows of, by its text, when that is not Lepis's own bookkeeping
/// (schemas `lepis` and `lepis_move`, `lepis_…` temporary tables) nor Postgres's (`pg_catalog.…`, which no
/// publication can hold): INSERT INTO, DELETE FROM,
/// UPDATE … SET, TRUNCATE, MERGE INTO, COPY … FROM. A statement a DO block builds with format()
/// is not seen; its literal text is. What the debug check of `own_writes` reads.
#[cfg_attr(not(debug_assertions), allow(dead_code))]
fn writes_rows(sql: &str) -> Option<String> {
	// `--` comments out: their words are not statements.
	let lower: String = sql
		.to_ascii_lowercase()
		.lines()
		.map(|l| l.split_once("--").map_or(l, |(code, _)| code))
		.collect::<Vec<_>>()
		.join("\n");
	for statement in lower.split(';') {
		let words: Vec<&str> = statement
			.split(|c: char| c.is_whitespace() || c == '(' || c == ',')
			.filter(|w| !w.is_empty())
			.collect();
		for (i, w) in words.iter().enumerate() {
			let at = |k: usize| words.get(i + k).copied();
			let target = match *w {
				"insert" | "merge" if at(1) == Some("into") => at(2),
				"delete" if at(1) == Some("from") => at(2),
				"update" if at(2) == Some("set") => at(1),
				"truncate" => {
					let mut k = 1;
					while matches!(at(k), Some("table" | "only")) {
						k += 1;
					}
					at(k)
				}
				"copy" if i == 0 && words.contains(&"from") && !words.contains(&"to") => at(1),
				_ => None,
			};
			let Some(t) = target.map(|t| t.replace('"', "")) else {
				continue;
			};
			let ours = t.starts_with("lepis.")
				|| t.starts_with("lepis_move.")
				|| t.starts_with("lepis_")
				|| t.starts_with("pg_temp")
				|| t.starts_with("pg_catalog.")
				|| t.starts_with('%')
				|| t.starts_with('$')
				|| t.starts_with('{');
			if !ours {
				return Some(t);
			}
		}
	}
	None
}

/// The service login's credential for a connection string a node uses to reach another node (a
/// subscription). Only ever written into the node's own catalog, never logged.
pub fn conninfo(app: &Arc<App>, peer_host: &str, peer_port: u16, n: &Node) -> String {
	let q = |v: &str| format!("'{}'", v.replace('\\', "\\\\").replace('\'', "\\'"));
	// A node's mode is the catalog's (disable, require or verify-full), never verify-ca.
	let sslmode = n.sslmode.as_str();
	format!(
		"host={} port={} dbname={} user={} password={} sslmode={sslmode} application_name={}",
		q(peer_host),
		peer_port,
		q(&n.dbname),
		q(&app.config.service.user),
		q(&app.config.service.password),
		q("snout-lepis move"),
	)
}

/// A session's cancel key, held apart from the session.
pub struct Canceller {
	address: NodeAddress,
	pid: i32,
	key: Vec<u8>,
}

impl Canceller {
	pub async fn cancel(&self) {
		let tls = crate::tls::client_config(&self.address).ok().flatten();
		if let Ok(mut s) = backend::open(&self.address, tls.as_ref()).await {
			let _ = wire::write_all(&mut s, &wire::cancel_request(self.pid, &self.key)).await;
		}
	}
}

/// Why an operation was refused, as a stable snake_case name the admin API sends beside the
/// sentence, and the HTTP status it maps to: 404 for something that does not exist, 400 for input
/// that cannot be right, 409 for a request the cluster's current state does not allow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
	NoSuchJob,
	NoSuchKeyspace,
	NoSuchNode,
	NoSuchRange,
	NoSuchPin,
	NoSuchTable,
	NoSuchColumn,
	BadRequest,
	UnknownOperation,
	BadKeyType,
	BadKey,
	BadBound,
	BadSetting,
	NotAdjacent,
	RangesOnDifferentNodes,
	AlreadyDone,
	/// A readdress asked by an older primary than the row's last (`readdress.rs`).
	StaleEpoch,
	AlreadyDistributed,
	NotGlobal,
	NodeNotEmpty,
	HomeNode,
	NodeNameTaken,
	/// A name a node of this cluster had while active, asked for again (`plan::new_node`).
	NodeNameRetired,
	NoTargetNode,
	NothingToDo,
	JobNotFailed,
	TableNotMovable,
	TableNotShardable,
	TableHasRows,
	NodeUnsuitable,
	CatalogInvalid,
	KeyspaceExists,
	UnverifiedMoves,
	NoCatalog,
	RangeMoved,
	VerifyFailed,
	Cancelled,
	KeyspaceInUse,
	NotSingleNode,
	InDoubt,
	NoRoom,
}

impl Kind {
	pub const ALL: [Kind; 41] = [
		Kind::NoSuchJob,
		Kind::NoSuchKeyspace,
		Kind::NoSuchNode,
		Kind::NoSuchRange,
		Kind::NoSuchPin,
		Kind::NoSuchTable,
		Kind::NoSuchColumn,
		Kind::BadRequest,
		Kind::UnknownOperation,
		Kind::BadKeyType,
		Kind::BadKey,
		Kind::BadBound,
		Kind::BadSetting,
		Kind::NotAdjacent,
		Kind::RangesOnDifferentNodes,
		Kind::AlreadyDone,
		Kind::StaleEpoch,
		Kind::AlreadyDistributed,
		Kind::NotGlobal,
		Kind::NodeNotEmpty,
		Kind::HomeNode,
		Kind::NodeNameTaken,
		Kind::NodeNameRetired,
		Kind::NoTargetNode,
		Kind::NothingToDo,
		Kind::JobNotFailed,
		Kind::TableNotMovable,
		Kind::TableNotShardable,
		Kind::TableHasRows,
		Kind::NodeUnsuitable,
		Kind::CatalogInvalid,
		Kind::KeyspaceExists,
		Kind::UnverifiedMoves,
		Kind::NoCatalog,
		Kind::RangeMoved,
		Kind::VerifyFailed,
		Kind::Cancelled,
		Kind::KeyspaceInUse,
		Kind::NotSingleNode,
		Kind::InDoubt,
		Kind::NoRoom,
	];

	pub fn name(self) -> &'static str {
		match self {
			Kind::NoSuchJob => "no_such_job",
			Kind::NoSuchKeyspace => "no_such_keyspace",
			Kind::NoSuchNode => "no_such_node",
			Kind::NoSuchRange => "no_such_range",
			Kind::NoSuchPin => "no_such_pin",
			Kind::NoSuchTable => "no_such_table",
			Kind::NoSuchColumn => "no_such_column",
			Kind::BadRequest => "bad_request",
			Kind::UnknownOperation => "unknown_operation",
			Kind::BadKeyType => "bad_key_type",
			Kind::BadKey => "bad_key",
			Kind::BadBound => "bad_bound",
			Kind::BadSetting => "bad_setting",
			Kind::NotAdjacent => "not_adjacent",
			Kind::RangesOnDifferentNodes => "ranges_on_different_nodes",
			Kind::AlreadyDone => "already_done",
			Kind::StaleEpoch => "stale_epoch",
			Kind::AlreadyDistributed => "already_distributed",
			Kind::NotGlobal => "not_global",
			Kind::NodeNotEmpty => "node_not_empty",
			Kind::HomeNode => "home_node",
			Kind::NodeNameTaken => "node_name_taken",
			Kind::NodeNameRetired => "node_name_retired",
			Kind::NoTargetNode => "no_target_node",
			Kind::NothingToDo => "nothing_to_do",
			Kind::JobNotFailed => "job_not_failed",
			Kind::TableNotMovable => "table_not_movable",
			Kind::TableNotShardable => "table_not_shardable",
			Kind::TableHasRows => "table_has_rows",
			Kind::NodeUnsuitable => "node_unsuitable",
			Kind::CatalogInvalid => "catalog_invalid",
			Kind::KeyspaceExists => "keyspace_exists",
			Kind::UnverifiedMoves => "unverified_moves",
			Kind::NoCatalog => "no_catalog",
			Kind::RangeMoved => "range_moved",
			Kind::VerifyFailed => "verify_failed",
			Kind::Cancelled => "cancelled",
			Kind::KeyspaceInUse => "keyspace_in_use",
			Kind::NotSingleNode => "not_single_node",
			Kind::InDoubt => "in_doubt",
			Kind::NoRoom => "no_room",
		}
	}

	pub fn http_status(self) -> u16 {
		match self {
			Kind::NoSuchJob
			| Kind::NoSuchKeyspace
			| Kind::NoSuchNode
			| Kind::NoSuchRange
			| Kind::NoSuchPin
			| Kind::NoSuchTable
			| Kind::NoSuchColumn => 404,
			Kind::BadRequest
			| Kind::UnknownOperation
			| Kind::BadKeyType
			| Kind::BadKey
			| Kind::BadBound
			| Kind::BadSetting => 400,
			_ => 409,
		}
	}
}

/// What `sql` names without a schema, as Postgres's parser reads it: functions, operators, types and tables.
#[cfg(test)]
pub(crate) fn plain_names(sql: &str) -> Vec<String> {
	let tree = format!("{:?}", crate::parse::parse(sql).expect(sql).protobuf);
	let first = |s: &str| s.split('"').nth(1).unwrap_or_default().to_string();
	let mut found = Vec::new();
	// `funcname`, an expression's `name` and a type's `names`: lists that begin with the schema.
	for list in ["funcname: [", " name: [", " names: ["] {
		for (at, _) in tree.match_indices(list) {
			let rest = &tree[at + list.len()..];
			if !rest.starts_with(']') && first(rest) != "pg_catalog" {
				found.push(first(rest));
			}
		}
	}
	for (at, _) in tree.match_indices("schemaname: \"\", relname: ") {
		found.push(first(&tree[at + "schemaname: \"\", ".len()..]));
	}
	found
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_name_without_its_schema_is_found() {
		for (sql, names) in [
			("select count(*) from public.t", vec!["count"]),
			("select 1 from t", vec!["t"]),
			("select from public.t where id = 1", vec!["="]),
			(
				"select from public.t where id between 1 and 2",
				vec!["BETWEEN"],
			),
			("select from public.t where id in (1, 2)", vec!["="]),
			("select v::text from public.t", vec!["text"]),
			("select date '2000-01-01'", vec!["date"]),
			(
				"select v::bigint, pg_catalog.count(*) from public.t where id operator(pg_catalog.=) any (array(select 1))",
				vec![],
			),
		] {
			assert_eq!(plain_names(sql), names, "{sql}");
		}
	}

	#[test]
	fn the_apps_path_ends_with_its_statement() {
		assert_eq!(
			on_apps_path("truncate a.b"),
			"set local search_path to default; truncate a.b; set local search_path = pg_catalog, pg_temp"
		);
	}

	#[test]
	fn names_the_session_holding_an_origin() {
		assert_eq!(
			holder_pid("replication origin with ID 1 is already active for PID 123"),
			Some(123)
		);
		assert_eq!(holder_pid("permission denied"), None);
	}

	#[test]
	fn sees_a_write_of_rows_and_passes_lepis_bookkeeping() {
		for (sql, t) in [
			("truncate only \"public\".\"t\"", "public.t"),
			(
				"lock table a in access exclusive mode;\ntruncate only a, b;\n",
				"a",
			),
			(
				"with d as (delete from \"app\".\"o\" where ctid = any (array (select 1))) select count(*) from d",
				"app.o",
			),
			(
				"begin; delete from t_c001; insert into t_c001 (a) select a from only t",
				"t_c001",
			),
			("update public.t set v = 1", "public.t"),
			("copy t (a, b) from stdin", "t"),
			(
				"do $$ begin if to_regclass('cron.job') is not null then delete from cron.job; end if; end $$",
				"cron.job",
			),
		] {
			assert_eq!(writes_rows(sql).as_deref(), Some(t), "{sql}");
		}
		for sql in [
			"insert into lepis_move.mark (job_id, target, token) values (1, 2, 'x')",
			"delete from lepis_move.cap_j1_s0 where id = any (array[4,6]::bigint[])",
			"update lepis.job_step set detail = detail || '{}' where job_id = 1",
			"insert into lepis.relation (a) values (1) on conflict (a) do update set kind = excluded.kind",
			"create temp table if not exists lepis_retired_count (n bigint); truncate lepis_retired_count",
			"execute format('insert into %s (%s) select %s from only %s', t, cols, cols, c.name)",
			// A comment's words, and a chunk's publication mirror (finding 2's attach).
			"-- the chunk's copy of that index (once\n-- made). select 1 from pg_class",
			&crate::chunk::mirror_sql(&crate::ops::relation_name("app.t").unwrap(), 3),
			// The marks of an attached chunk's columns, in Postgres's catalog.
			&crate::chunk::attach_sql(&crate::ops::relation_name("app.t").unwrap(), 3),
			"copy (select * from t) to stdout",
			"select * from t for update",
			"alter table t replica identity full",
			"select pg_logical_emit_message(true, 'lepis.move', '{}')",
		] {
			assert_eq!(writes_rows(sql), None, "{sql}");
		}
	}
}
