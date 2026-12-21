//! `snout-lepis guard` (L21, Phase 14c): beside one copy of a Postgres, every tick it reads what
//! that Postgres shows, asks `decide` what to do, and does it, to the Postgres and to the witness.
//! Everything that decides is in `decide.rs`; this file is the reading and the doing.
//!
//! It owns its copy's `synchronous_standby_names`, `default_transaction_read_only` and the
//! replication timeouts (`ALTER SYSTEM`, then `pg_reload_conf()`), so nothing else may set them
//! (the host agent leaves a guarded pod's to it, Phase 14e). It logs in as a superuser of its own
//! copy: it promotes, ends sessions and changes the server's settings.
//!
//! Three facts the reading rests on, each a Postgres behaviour rather than a choice:
//! - The standby's liveness on the primary is when its `reply_time` last CHANGED, timed on this
//!   guard's clock, never the value itself (the standby's clock). An idle walsender sends a
//!   keepalive once half of `wal_sender_timeout` passes without a reply, so with
//!   `wal_sender_timeout` at half the lease and the standby's periodic reply slower than that,
//!   both sides hear each other every quarter lease on an idle cluster.
//! - `synchronous_standby_names` takes effect for commits when the CHECKPOINTER applies the
//!   reload, not when this session sees it. So the LSN the standby must flush past before it is
//!   vouched for is read after a barrier (`sync_barrier`): a new session that shows the value
//!   (the postmaster has applied it and signalled every child), then a `CHECKPOINT`, which the
//!   checkpointer starts only after handling that signal. It runs on its own session, off the
//!   tick, since a checkpoint can take a while and the lease must keep being renewed.
//! - A backend waiting in synchronous replication that is terminated never tells its client the
//!   commit succeeded, so ending sessions after the fenced name is in place loses no promise.
//!
//! Configuration (`GuardConfig::from_map`): the witness (`LEPIS_GUARD_WITNESS` host:port, its
//! `_SSLMODE` and `_CA`), the cluster and its token (`LEPIS_GUARD_CLUSTER`, `LEPIS_GUARD_TOKEN`),
//! this copy's name and its peer's (`LEPIS_GUARD_COPY`, `LEPIS_GUARD_PEER`: each copy's
//! `application_name` when it streams as the standby), the local Postgres (`LEPIS_GUARD_PG`,
//! `_PG_SSLMODE`, `_PG_CA`, `_PG_USER`, `_PG_PASSWORD`, `_PG_DATABASE`), the keepers a commit waits
//! for while the standby is gone (`LEPIS_GUARD_KEEPERS`, names in order; `_KEEPER_GRACE_MS`, how long
//! one that stopped streaming is still waited for), the epoch's state file
//! (`LEPIS_GUARD_STATE`), an optional status file (`LEPIS_GUARD_STATUS`), the lease and the tick
//! (`LEPIS_GUARD_LEASE_MS`, the witness's; `LEPIS_GUARD_TICK_MS`), and three hooks run with
//! `sh -c` (`LEPIS_GUARD_ON_PROMOTE`, `_ON_FENCE`, `_ON_DEMOTED`; `LEPIS_GUARD_EVENT`,
//! `LEPIS_GUARD_EPOCH` and `LEPIS_GUARD_COPY` in their environment).

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use tokio_rustls::TlsConnector;

use super::decide::{
	Action, Change, FENCED_NAME, Memory, Postgres, StandbySeen, SyncNames, decide,
};
use super::readdress::{self, Readdress, ReaddressConfig};
use super::serve::{decoded_id, encoded_id};
use super::witness::{Answer, Call, RequestKind};
use crate::backend::{self, Backend};
use crate::config::{NodeAddress, SslMode};
use crate::scram::ClientCredential;

const MAX_ANSWER: u64 = 1024 * 1024;

type Rows = Vec<Vec<Option<String>>>;

#[derive(Clone, Debug)]
pub struct GuardConfig {
	pub witness: NodeAddress,
	pub cluster: String,
	pub token: String,
	pub copy: String,
	pub peer: String,
	pub pg: NodeAddress,
	pub pg_user: String,
	pub pg_password: String,
	pub pg_database: String,
	pub state_file: PathBuf,
	pub status_file: Option<PathBuf>,
	/// Copies of every write other than the standby (a keeper, each by its `application_name`), in
	/// order: while the standby is gone, a commit waits for the first that streams, so one server lost
	/// never leaves an acknowledged commit on one disk alone. None of them is ever promoted, so none
	/// is vouched for at the witness, and `decide` reads one named as nobody named (`SyncNames::Off`).
	pub keepers: Vec<String>,
	/// How long a keeper that was streaming is waited for once it stops, before commits go on without.
	pub keeper_grace_ms: u64,
	pub lease_ms: u64,
	pub tick_ms: u64,
	pub on_promote: Option<String>,
	pub on_fence: Option<String>,
	pub on_demoted: Option<String>,
	/// A data node's copy: the catalog is told when this copy holds the primary's place (N4,
	/// `readdress.rs`). None: the home's copy, as before.
	pub readdress: Option<ReaddressConfig>,
}

pub(super) fn address(
	get: &dyn Fn(&str) -> Option<String>,
	key: &str,
	default: Option<&str>,
	default_port: u16,
) -> Result<NodeAddress, String> {
	let v = get(key)
		.or(default.map(str::to_string))
		.ok_or_else(|| format!("{key} is required"))?;
	let (host, port) = match v.rsplit_once(':') {
		Some((h, p)) => (
			h.trim_start_matches('[').trim_end_matches(']').to_string(),
			p.parse()
				.map_err(|_| format!("{key}: not host:port: {v}"))?,
		),
		None => (v, default_port),
	};
	let loopback = host == "localhost"
		|| host
			.parse::<std::net::IpAddr>()
			.is_ok_and(|ip| ip.is_loopback());
	let mode_key = format!("{key}_SSLMODE");
	let sslmode = match get(&mode_key) {
		// Its own copy on this machine needs no TLS; anything across a network checks the name.
		None if loopback => SslMode::Disable,
		None => SslMode::VerifyFull,
		Some(m) => SslMode::parse(&m)
			.ok_or_else(|| format!("{mode_key}: {m} (one of disable, require, verify-full)"))?,
	};
	Ok(NodeAddress {
		host,
		port,
		sslmode,
		ca_file: get(&format!("{key}_CA")).map(PathBuf::from),
	})
}

impl GuardConfig {
	pub fn from_env() -> Result<GuardConfig, String> {
		GuardConfig::from_map(&std::env::vars().collect())
	}

	pub fn from_map(env: &HashMap<String, String>) -> Result<GuardConfig, String> {
		let get = |k: &str| env.get(k).filter(|v| !v.is_empty()).cloned();
		let need = |k: &str| get(k).ok_or_else(|| format!("{k} is required"));
		let ms = |k: &str, default: u64| -> Result<u64, String> {
			get(k).map_or(Ok(default), |v| v.parse().map_err(|_| format!("{k}: {v}")))
		};
		let lease_ms = ms("LEPIS_GUARD_LEASE_MS", 10_000)?;
		let tick_ms = ms("LEPIS_GUARD_TICK_MS", 1_000)?;
		if !(2_000..=600_000).contains(&lease_ms) {
			return Err(format!(
				"LEPIS_GUARD_LEASE_MS: {lease_ms} (2000 to 600000, the witness's lease)"
			));
		}
		// A renewal is good for half the lease, and two ticks must fit in it.
		if tick_ms == 0 || tick_ms > lease_ms / 5 {
			return Err(format!(
				"LEPIS_GUARD_TICK_MS: {tick_ms} (1 to {}, a fifth of the lease)",
				lease_ms / 5
			));
		}
		let (copy, peer) = (need("LEPIS_GUARD_COPY")?, need("LEPIS_GUARD_PEER")?);
		if copy == peer || copy == FENCED_NAME || peer == FENCED_NAME {
			return Err(format!(
				"LEPIS_GUARD_COPY and LEPIS_GUARD_PEER must differ, and neither may be {FENCED_NAME}"
			));
		}
		let keepers: Vec<String> = get("LEPIS_GUARD_KEEPERS")
			.unwrap_or_default()
			.split(',')
			.map(|k| k.trim().to_string())
			.filter(|k| !k.is_empty())
			.collect();
		for (i, k) in keepers.iter().enumerate() {
			let name = k.len() <= 63
				&& k.bytes()
					.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
			if !name || *k == copy || *k == peer || *k == FENCED_NAME || keepers[..i].contains(k) {
				return Err(format!(
					"LEPIS_GUARD_KEEPERS: {k:?} (names of lowercase letters, digits and -, each once, neither copy of the pair)"
				));
			}
		}
		let cluster = need("LEPIS_GUARD_CLUSTER")?;
		if decoded_id(&cluster).as_deref() != Some(cluster.as_str()) {
			return Err(format!(
				"LEPIS_GUARD_CLUSTER: {cluster:?} (one name, or two joined by /, of 1-64 letters, digits, - or _)"
			));
		}
		Ok(GuardConfig {
			witness: address(&get, "LEPIS_GUARD_WITNESS", None, 7445)?,
			cluster,
			token: need("LEPIS_GUARD_TOKEN")?,
			copy,
			peer,
			pg: address(&get, "LEPIS_GUARD_PG", Some("127.0.0.1:5432"), 5432)?,
			pg_user: get("LEPIS_GUARD_PG_USER").unwrap_or_else(|| "postgres".into()),
			pg_password: need("LEPIS_GUARD_PG_PASSWORD")?,
			pg_database: get("LEPIS_GUARD_PG_DATABASE").unwrap_or_else(|| "postgres".into()),
			state_file: PathBuf::from(need("LEPIS_GUARD_STATE")?),
			status_file: get("LEPIS_GUARD_STATUS").map(PathBuf::from),
			keepers,
			keeper_grace_ms: ms("LEPIS_GUARD_KEEPER_GRACE_MS", lease_ms)?,
			lease_ms,
			tick_ms,
			on_promote: get("LEPIS_GUARD_ON_PROMOTE"),
			on_fence: get("LEPIS_GUARD_ON_FENCE"),
			on_demoted: get("LEPIS_GUARD_ON_DEMOTED"),
			readdress: ReaddressConfig::from_get(&get)?,
		})
	}
}

/// A standby name as `synchronous_standby_names` takes it: always double-quoted, so a name that
/// is a keyword (`FIRST`, `ANY`) or has a dash is still one name.
pub fn quoted(name: &str) -> String {
	format!("\"{}\"", name.replace('"', "\"\""))
}

/// Two standbys a commit waits for, both: a replacement's (`SyncNames::Both`).
pub fn both(a: &str, b: &str) -> String {
	format!("FIRST 2 ({}, {})", quoted(a), quoted(b))
}

/// The two names of a value `both` wrote, or `None`.
pub fn both_names(value: &str) -> Option<(String, String)> {
	let inner = value.trim().strip_prefix("FIRST 2 (")?.strip_suffix(')')?;
	let mut names = Vec::new();
	let mut rest = inner.trim();
	while !rest.is_empty() {
		let body = rest.strip_prefix('"')?;
		let mut name = String::new();
		let mut chars = body.char_indices();
		let end = loop {
			match chars.next()? {
				(i, '"') if body[i + 1..].starts_with('"') => {
					name.push('"');
					chars.next();
				}
				(i, '"') => break i + 1,
				(_, c) => name.push(c),
			}
		};
		names.push(name);
		rest = body[end..].trim_start();
		rest = rest.strip_prefix(',').map_or(rest, str::trim_start);
	}
	match names.as_slice() {
		[a, b] if a != b => Some((a.clone(), b.clone())),
		_ => None,
	}
}

/// The value read back, in `decide`'s terms. `None`: not a value this guard writes (someone else
/// set it), which `facts` reads as the standby alone and gone, so `decide` clears `eligible` at the
/// witness before commits can go on without it.
///
/// One of `keepers` alone is `Off`: commits wait for a copy that can never be promoted, so for the
/// pair (who may take over, and whether the standby is vouched for) it is as if they waited for nobody.
pub fn names_of(value: &str, peer: &str, keepers: &[String]) -> Option<SyncNames> {
	let v = value.trim();
	if v.is_empty() || keepers.iter().any(|k| k != peer && v == quoted(k)) {
		Some(SyncNames::Off)
	} else if v == FENCED_NAME || v == quoted(FENCED_NAME) {
		Some(SyncNames::Fenced)
	} else if v == quoted(peer) || v == peer {
		Some(SyncNames::Standby)
	} else if both_names(v).is_some_and(|(a, b)| a == peer || b == peer) {
		Some(SyncNames::Both)
	} else {
		None
	}
}

/// Whom commits wait for while the standby is gone: the keeper named now while it streams or stopped
/// less than `grace_ms` ago, else the first that streams, else nobody. `streaming` is each keeper
/// that streams now, `last` when each was last seen to. Staying with the one named avoids a change
/// of setting each time another keeper comes and goes.
pub fn keeper_name(
	keepers: &[String],
	current: &str,
	streaming: &[String],
	last: &HashMap<String, u64>,
	now: u64,
	grace_ms: u64,
) -> Option<String> {
	let held = |k: &&String| {
		streaming.contains(*k)
			|| last
				.get(*k)
				.is_some_and(|t| now.saturating_sub(*t) < grace_ms)
	};
	keepers
		.iter()
		.find(|k| current.trim() == quoted(k))
		.filter(held)
		.or_else(|| keepers.iter().find(|k| streaming.contains(*k)))
		.cloned()
}

/// The replication timeouts the reading above relies on, as `ALTER SYSTEM` statements: written on
/// both copies, since either may be the primary tomorrow.
pub fn timeout_settings(lease_ms: u64) -> [(&'static str, String); 3] {
	[
		("wal_sender_timeout", format!("{}ms", lease_ms / 2)),
		("wal_receiver_timeout", format!("{}ms", lease_ms / 2)),
		// Slower than half of wal_sender_timeout, so an idle primary's keepalives (and the
		// standby's answers to them) are what keep both sides hearing each other.
		(
			"wal_receiver_status_interval",
			format!("{}s", lease_ms.div_ceil(1000)),
		),
	]
}

/// Whether `action` is a call to the witness (the rest act on this copy alone).
pub fn calls_witness(action: Action) -> bool {
	matches!(
		action,
		Action::Renew
			| Action::Eligible(_)
			| Action::Ask
			| Action::Handover
			| Action::Replace
			| Action::Abandon(_)
	)
}

/// A tick's actions as the runner takes them: what acts on this copy first, then the calls to the
/// witness, each kind in `decide`'s order. A call can take a quarter lease to give up on a silent
/// witness, and a fence decided in the same tick must not wait for it (the 2026-10-26 network cut
/// fenced at +9 s behind two such calls); and after one unanswered call the tick makes no more.
pub fn in_tick_order(actions: Vec<Action>) -> Vec<Action> {
	let (calls, local): (Vec<Action>, Vec<Action>) =
		actions.into_iter().partition(|a| calls_witness(*a));
	local.into_iter().chain(calls).collect()
}

/// How long a renewal may wait for the witness: a quarter lease, but never past the moment this
/// copy's own lease runs out (half a lease after the last renewal accepted, `decide`), less a
/// floor of a twentieth, so the decision that fences comes then and not a call's timeout later.
pub fn renew_wait_ms(now: u64, renewed_at: Option<u64>, lease_ms: u64) -> u64 {
	let quarter = lease_ms / 4;
	match renewed_at {
		Some(t) => (t + lease_ms / 2)
			.saturating_sub(now)
			.clamp(lease_ms / 20, quarter.max(lease_ms / 20)),
		None => quarter,
	}
}

/// The standby's stream, from one reading of its receiver's `age` (since the last message, `None`
/// with no receiver streaming): since when it has been gone, and when the last message came. Gone
/// counts from that last message, not from when the receiver gave up (`wal_receiver_timeout`, half
/// a lease later): a silent cut lost the stream at the cut, and was granted at +15.7 s for it.
pub fn stream_gone(
	gone_since: Option<u64>,
	last_receipt: Option<u64>,
	age: Option<u64>,
	now: u64,
) -> (Option<u64>, Option<u64>) {
	match age {
		Some(a) => (None, Some(now.saturating_sub(a))),
		None => (
			Some(gone_since.or(last_receipt).unwrap_or(now)),
			last_receipt,
		),
	}
}

fn sql_literal(s: &str) -> String {
	format!("'{}'", s.replace('\'', "''"))
}

/// `archive_command` as the guard reads it: empty when `archive_mode` is off, where Postgres shows
/// it as `(disabled)` whatever it holds, so a copy that archives nothing is never "guarded".
macro_rules! archive_command_sql {
	() => {
		"CASE WHEN current_setting('archive_mode') = 'off' THEN '' \
		 ELSE current_setting('archive_command') END"
	};
}

/// When a fence ends the sessions, each counted from the one before: at once, then for the logins that
/// were halfway.
const FENCE_ENDS: [Duration; 4] = [
	Duration::ZERO,
	Duration::from_millis(20),
	Duration::from_millis(50),
	Duration::from_millis(100),
];

/// When the stream to the new primary is ended after a handover, each counted from the one before.
const HANDED_OVER_ENDS: [Duration; 3] = [
	Duration::ZERO,
	Duration::from_millis(150),
	Duration::from_millis(150),
];

/// `wal_retrieve_retry_interval` while a copy is promoted. Ending recovery goes through its sources
/// once more and sleeps that long between two rounds, the stock 5 s, whatever it is asked meanwhile:
/// 5.0 s of an 11.9 s switch (the local rig, 2026-12-17).
const PROMOTE_RETRY: &str = "100ms";

/// The guard a fenced primary's `archive_command` carries, before the command it had: the shell
/// archives a file only when its name sorts before the segment holding the standby's last flush.
/// Every segment before that one the standby has whole, so nothing past the fork reaches the
/// archive, where an archive-fed standby would replay it and never reach the new timeline (the
/// 2026-10-26 network cut). The `x` keeps `expr` from reading two all-digit names
/// as numbers, and `LC_ALL=C` makes the order bytewise (WAL names are fixed-width hex).
const ARCHIVE_GUARD_HEAD: &str = "LC_ALL=C expr \"x%f\" \"<\" \"x";
const ARCHIVE_GUARD_TAIL: &str = "\" >/dev/null && ";

/// The bound a fence gives the archive: the WAL file name holding the standby's last flush, or,
/// with no flush ever seen or a name that is not one, `0`, which every file name sorts after, so
/// nothing more is archived. A stale flush is an earlier segment: it archives less, never more.
pub fn archive_bound(walfile: Option<&str>) -> String {
	match walfile {
		Some(n)
			if n.len() == 24
				&& n.bytes()
					.all(|b| b.is_ascii_digit() || (b'A'..=b'F').contains(&b)) =>
		{
			n.to_string()
		}
		_ => "0".to_string(),
	}
}

/// `command` with the fence's guard at `bound` in front (any guard it had replaced).
pub fn fence_archive_command(command: &str, bound: &str) -> String {
	format!(
		"{ARCHIVE_GUARD_HEAD}{bound}{ARCHIVE_GUARD_TAIL}{}",
		unfence_archive_command(command)
	)
}

/// `command` without the fence's guard: the command it had before the fence.
pub fn unfence_archive_command(command: &str) -> &str {
	let Some(rest) = command.strip_prefix(ARCHIVE_GUARD_HEAD) else {
		return command;
	};
	let bound = rest.bytes().take_while(u8::is_ascii_alphanumeric).count();
	rest[bound..]
		.strip_prefix(ARCHIVE_GUARD_TAIL)
		.unwrap_or(command)
}

/// What a fence does to `command` (`fenced_archive`): its guarded form and bound, None when nothing
/// archives or the guard is on already.
pub fn fenced_archive_of(
	command: &str,
	context: Option<&str>,
	flush_walfile: Option<&str>,
) -> Result<Option<(String, String)>, String> {
	if unfence_archive_command(command).trim().is_empty() || archive_is_fenced(command) {
		return Ok(None);
	}
	if context != Some("sighup") {
		return Err(format!(
			"archive_command takes {context:?} here, not a reload: left as it is"
		));
	}
	let bound = archive_bound(flush_walfile);
	Ok(Some((fence_archive_command(command, &bound), bound)))
}

pub fn archive_is_fenced(command: &str) -> bool {
	unfence_archive_command(command) != command
}

/// What a promotion's `restore_command` carries in front of the command it had, from the reload
/// before `pg_promote` until it returns. Ending recovery asks the archive for a file five times
/// (the WAL segment past the stream twice, the next timeline's history twice, the current one's
/// once), and with pgBackRest reading S3 each miss is most of a second: the 4.1 s promotion of the
/// 2026-10-26 drill, where 0.16 s is Postgres's own. A segment is refused at once: the stream had
/// every acknowledged commit, and a fenced primary archives nothing past the standby's flush. A
/// history file `pg_wal` has is refused too, since Postgres then reads its own copy, which is what
/// it does when the archive misses. A history file `pg_wal` lacks still goes to the archive, so a
/// timeline another copy took there is never chosen again.
const RESTORE_GUARD: &str =
	"case \"%f\" in *.history) [ -f \"pg_wal/%f\" ] && exit 1;; *) exit 1;; esac; ";

/// `command` with the promotion's guard in front (any guard it had replaced).
pub fn promote_restore_command(command: &str) -> String {
	format!("{RESTORE_GUARD}{}", plain_restore_command(command))
}

/// `command` without the promotion's guard: the command it had.
pub fn plain_restore_command(command: &str) -> &str {
	command.strip_prefix(RESTORE_GUARD).unwrap_or(command)
}

/// The completed segments of the timeline just left, among `pg_wal`'s file names, for a copy now
/// on `timeline` (hex, as in a WAL file name). A promoted standby archives none of what it
/// received (`archive_mode = on`), and a fenced primary held back whatever it had not archived
/// yet, so these may be missing from the archive. Pushing one already there is harmless: the
/// archiver refuses only a different file under the same name, which is a branch.
pub fn left_timeline_segments<'a>(timeline: &str, names: &[&'a str]) -> Vec<&'a str> {
	let Ok(now) = u32::from_str_radix(timeline, 16) else {
		return Vec::new();
	};
	// Timelines start at 1: the first has none before it.
	let Some(left) = now.checked_sub(1).filter(|t| *t >= 1) else {
		return Vec::new();
	};
	let prefix = format!("{left:08X}");
	let mut out: Vec<&str> = names
		.iter()
		.copied()
		.filter(|n| {
			n.len() == 24 && n.starts_with(&prefix) && n.bytes().all(|b| b.is_ascii_hexdigit())
		})
		.collect();
	out.sort_unstable();
	out
}

/// One shell script running `command` (an `archive_command`, `%p`, `%f` and `%%` as Postgres
/// expands them, from the data directory) for each of `names`, printing `pushed <name>` or
/// `failed <name>` for each.
pub fn push_script(command: &str, names: &[&str]) -> String {
	let mut cmd = String::new();
	let mut chars = command.chars();
	while let Some(c) = chars.next() {
		match (c, c == '%') {
			(_, true) => match chars.next() {
				Some('p') => cmd.push_str("\"pg_wal/$f\""),
				Some('f') => cmd.push_str("\"$f\""),
				Some('%') => cmd.push('%'),
				Some(other) => {
					cmd.push('%');
					cmd.push(other);
				}
				None => cmd.push('%'),
			},
			_ => cmd.push(c),
		}
	}
	format!(
		"for f in {}; do if ( {cmd} ) >/dev/null 2>&1; then echo \"pushed $f\"; else echo \"failed $f\"; fi; done",
		names.join(" ")
	)
}

/// What a guard keeps across a restart: the epoch; the standby the witness last named (after a
/// replacement the definition may still name the old one, and a fence ended on the old one's
/// stream would acknowledge commits the witness's standby lacks); whether it was told a newer
/// epoch has another primary (a handover's new primary may still stream from this copy, and a fence ended on that
/// stream's word would let it commit again); a handover or a replacement sent and not yet answered
/// (so a restart never reads the silence as "not done"). A witness that moved the pair elsewhere
/// (`Answer::Moved`) is followed in memory only: a restarted guard asks the configured one again,
/// which says so again, and the definition names the new one before the old one goes.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GuardState {
	pub epoch: u64,
	pub standby: Option<String>,
	pub demoted: bool,
	/// `(kind, id, to)` of the step sent.
	pub sent: Option<(RequestKind, String, String)>,
	/// The peer this guard's definition names; not written, but decides the form (`to_json`).
	pub peer: Option<String>,
}

impl GuardState {
	/// A demotion, a step sent, or a standby the witness named that this guard's definition does not
	/// (a replacement its definition has not caught up with), is kept with the epoch under another
	/// name (`epoch_held`): a guard from before them reads only `epoch`, and would end the fence on
	/// the stream of a copy that is not, or no longer, the one the witness holds eligible. So it
	/// refuses to start on this copy instead (an image rolled back), until the definition agrees.
	pub fn to_json(&self) -> Value {
		let stale_peer = self.standby.is_some() && self.peer.is_some() && self.standby != self.peer;
		let key = if self.demoted || self.sent.is_some() || stale_peer {
			"epoch_held"
		} else {
			"epoch"
		};
		let mut v = json!({ key: self.epoch });
		if self.demoted {
			v["demoted"] = json!(true);
		}
		if let Some(s) = &self.standby {
			v["standby"] = json!(s);
		}
		if let Some((kind, id, to)) = &self.sent {
			v["sent"] = json!({"kind": kind.as_str(), "id": id, "to": to});
		}
		v
	}

	pub fn from_json(v: &Value) -> Option<GuardState> {
		let sent = v.get("sent").and_then(|s| {
			Some((
				RequestKind::parse(s.get("kind")?.as_str()?)?,
				s.get("id")?.as_str()?.to_string(),
				s.get("to")?.as_str()?.to_string(),
			))
		});
		Some(GuardState {
			epoch: v.get("epoch").or_else(|| v.get("epoch_held"))?.as_u64()?,
			demoted: v.get("demoted").and_then(Value::as_bool).unwrap_or(false),
			standby: v.get("standby").and_then(Value::as_str).map(str::to_string),
			sent,
			peer: None,
		})
	}

	/// The step sent, as `decide` remembers it: any lease answered since this guard started (its
	/// calls are numbered from 1) tells how it went.
	pub fn change(&self) -> Option<Change> {
		self.sent.as_ref().map(|(kind, id, to)| match kind {
			RequestKind::Handover => Change::HandoverSent {
				id: id.clone(),
				from: 1,
			},
			RequestKind::Replace => Change::ReplaceSent {
				id: id.clone(),
				to: to.clone(),
				from: 1,
			},
		})
	}
}

/// The state file (`GuardState`). Missing: epoch 1 and nothing else.
pub fn read_state(path: &Path) -> Result<GuardState, String> {
	match std::fs::read_to_string(path) {
		Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(GuardState {
			epoch: 1,
			..GuardState::default()
		}),
		Err(e) => Err(format!("{}: {e}", path.display())),
		Ok(text) => serde_json::from_str::<Value>(&text)
			.ok()
			.as_ref()
			.and_then(GuardState::from_json)
			.ok_or_else(|| format!("{}: not a guard state file", path.display())),
	}
}

/// The epoch alone, as `read_state` reads it.
pub fn read_epoch(path: &Path) -> Result<u64, String> {
	read_state(path).map(|s| s.epoch)
}

/// The epoch alone, the rest kept as it is on disk.
pub fn write_epoch(path: &Path, epoch: u64) -> Result<(), String> {
	let mut state = read_state(path).unwrap_or_default();
	state.epoch = epoch;
	write_state(path, &state)
}

/// Written, fsynced, renamed into place and the directory fsynced: a promotion happens only after
/// the epoch it was granted is on disk, and a handover is sent only after it is.
pub fn write_state(path: &Path, state: &GuardState) -> Result<(), String> {
	let tmp = path.with_extension("tmp");
	let fail = |e: std::io::Error| format!("{}: {e}", path.display());
	{
		let mut f = std::fs::File::create(&tmp).map_err(fail)?;
		std::io::Write::write_all(&mut f, state.to_json().to_string().as_bytes()).map_err(fail)?;
		f.sync_all().map_err(fail)?;
	}
	std::fs::rename(&tmp, path).map_err(fail)?;
	if let Some(dir) = path.parent().filter(|d| !d.as_os_str().is_empty()) {
		std::fs::File::open(dir)
			.and_then(|d| d.sync_all())
			.map_err(fail)?;
	}
	Ok(())
}

fn pg_error(e: backend::BackendError) -> String {
	e.to_string()
}

async fn pg_connect(cfg: &GuardConfig) -> Result<Backend, String> {
	let tls = crate::tls::client_config(&cfg.pg)?;
	let params = vec![
		("user".to_string(), cfg.pg_user.clone()),
		("database".to_string(), cfg.pg_database.clone()),
		(
			"application_name".to_string(),
			"snout-lepis guard".to_string(),
		),
	];
	let mut b = backend::connect(
		&cfg.pg,
		tls.as_ref(),
		&params,
		ClientCredential::Password(cfg.pg_password.clone()),
	)
	.await
	.map_err(|e| format!("{}: {e}", cfg.pg))?;
	// A fenced copy defaults to read-only; the guard's own session is never what is fenced.
	b.simple("SET default_transaction_read_only = off")
		.await
		.map_err(pg_error)?;
	Ok(b)
}

fn lsn(v: Option<&Option<String>>) -> u64 {
	v.and_then(|c| c.as_deref())
		.and_then(|s| s.split('.').next())
		.and_then(|s| s.parse().ok())
		.unwrap_or(0)
}

/// The barrier described at the top: the LSN read after the new `synchronous_standby_names` holds
/// for every commit.
async fn sync_barrier(cfg: GuardConfig, expect: String) -> Result<u64, String> {
	let mut b = pg_connect(&cfg).await?;
	let shown = b
		.query("SELECT current_setting('synchronous_standby_names')", &[])
		.await
		.map_err(pg_error)?;
	let now = shown.first().and_then(|r| r[0].clone()).unwrap_or_default();
	if now.trim() != expect {
		b.close().await;
		return Err(format!(
			"synchronous_standby_names is {now:?} in a new session, not {expect:?} yet"
		));
	}
	b.simple("CHECKPOINT").await.map_err(pg_error)?;
	let rows = b
		.query(
			"SELECT pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::text",
			&[],
		)
		.await
		.map_err(pg_error)?;
	b.close().await;
	Ok(lsn(rows.first().map(|r| &r[0])))
}

/// After a promotion: the timeline just left, pushed to the archive with the copy's own
/// `archive_command`, from its own data directory (`COPY ... FROM PROGRAM`, as the guard's
/// superuser), so a segment the old primary never archived (a fence holds back everything from
/// the segment its standby was in) is not missing from the archive. Returns how many were pushed
/// and the names that failed.
async fn push_left_timeline(
	cfg: GuardConfig,
	command: String,
) -> Result<(usize, Vec<String>), String> {
	let mut b = pg_connect(&cfg).await?;
	let found = b
		.query(
			"SELECT substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8), \
			 coalesce((SELECT string_agg(name, ' ') FROM pg_ls_waldir()), '')",
			&[],
		)
		.await
		.map_err(pg_error)?;
	let row = found.first().ok_or("no row")?;
	let timeline = row[0].clone().unwrap_or_default();
	let all = row[1].clone().unwrap_or_default();
	let names: Vec<&str> = all.split_whitespace().collect();
	let left = left_timeline_segments(&timeline, &names);
	if left.is_empty() {
		b.close().await;
		return Ok((0, Vec::new()));
	}
	b.simple("CREATE TEMP TABLE lepis_pushed (line text)")
		.await
		.map_err(pg_error)?;
	b.simple(&format!(
		"COPY lepis_pushed FROM PROGRAM {}",
		sql_literal(&push_script(&command, &left))
	))
	.await
	.map_err(pg_error)?;
	let lines = b
		.query("SELECT line FROM lepis_pushed", &[])
		.await
		.map_err(pg_error)?;
	b.close().await;
	let lines: Vec<String> = lines.iter().filter_map(|r| r[0].clone()).collect();
	let pushed = lines.iter().filter(|l| l.starts_with("pushed ")).count();
	let failed = lines
		.iter()
		.filter_map(|l| l.strip_prefix("failed ").map(str::to_string))
		.collect();
	Ok((pushed, failed))
}

/// One HTTP/1.1 request (to the witness, or a router's admin API), read to the close.
pub(super) async fn http(
	at: &NodeAddress,
	tls: Option<&Arc<rustls::ClientConfig>>,
	request: String,
) -> Result<(u16, Value), String> {
	let tcp = TcpStream::connect((at.host.as_str(), at.port))
		.await
		.map_err(|e| format!("{at}: {e}"))?;
	tcp.set_nodelay(true).ok();
	let mut raw = Vec::new();
	match tls {
		Some(config) => {
			let name = crate::tls::server_name(&at.host)?;
			let mut s = TlsConnector::from(config.clone())
				.connect(name, tcp)
				.await
				.map_err(|e| format!("{at}: TLS: {e}"))?;
			s.write_all(request.as_bytes())
				.await
				.map_err(|e| format!("{at}: {e}"))?;
			(&mut s)
				.take(MAX_ANSWER)
				.read_to_end(&mut raw)
				.await
				.map_err(|e| format!("{at}: {e}"))?;
		}
		None => {
			let mut s = tcp;
			s.write_all(request.as_bytes())
				.await
				.map_err(|e| format!("{at}: {e}"))?;
			(&mut s)
				.take(MAX_ANSWER)
				.read_to_end(&mut raw)
				.await
				.map_err(|e| format!("{at}: {e}"))?;
		}
	}
	let split = raw
		.windows(4)
		.position(|w| w == b"\r\n\r\n")
		.ok_or_else(|| format!("{at}: not an HTTP answer"))?;
	let head = String::from_utf8_lossy(&raw[..split]);
	let status = head
		.split_whitespace()
		.nth(1)
		.and_then(|s| s.parse().ok())
		.ok_or_else(|| format!("{at}: not an HTTP answer"))?;
	let body = serde_json::from_slice(&raw[split + 4..]).unwrap_or(Value::Null);
	Ok((status, body))
}

/// What the status file says, for the host agent and the CLI. A contract: the host agent
/// (`snoutpod/src/host/guard.ts`, `parseGuardStatus`) and snout-metis (which takes the primary's
/// region from it) read these field names and values, so a change here is a change there.
fn status_json(g: &Guard, pg: &Postgres, now: u64) -> Value {
	let (role, names, standby) = match pg {
		Postgres::Down => ("down", None, None),
		Postgres::Standby { .. } => ("standby", None, None),
		Postgres::Primary { names, standby, .. } => (
			"primary",
			Some(match names {
				SyncNames::Standby => "standby",
				SyncNames::Off => "off",
				SyncNames::Fenced => "fenced",
				SyncNames::Both => "both",
			}),
			Some(standby.is_some_and(|s| s.reply_age_ms < g.lease_ms / 2)),
		),
	};
	let archive = match pg {
		Postgres::Primary {
			archive_fenced: Some(fenced),
			..
		} => Some(if *fenced { "fenced" } else { "open" }),
		_ => None,
	};
	json!({
		"copy": g.cfg.copy,
		"cluster": g.cfg.cluster,
		"role": role,
		"synchronous": names,
		// While the standby is gone: the keeper a commit waits for, if one streams.
		"keeper": matches!(pg, Postgres::Primary { names: SyncNames::Off, .. })
			.then(|| g.cfg.keepers.iter().find(|k| g.sync_value.trim() == quoted(k)))
			.flatten(),
		"standby_up": standby,
		"archive": archive,
		"epoch": g.mem.epoch,
		"eligible": g.mem.eligible,
		"demoted": g.mem.demoted,
		"lease_left_ms": g.mem.renewed_at.map(|t| (t + g.lease_ms / 2).saturating_sub(now)),
		"last_error": g.last_error,
		// The witness it asks now (a moved witness's new address, before its definition says so),
		// and the step of a change asked of the pair it is at, if any.
		"witness": g.witness.to_string(),
		"build": super::BUILD,
		// A data node's copy: whether the catalog names it at this epoch (`named`), is being asked
		// to (`asking`), or neither (`idle`). Absent for the home's.
		"readdress": g.readdress.as_ref().map(|r| r.state(g.mem.epoch)),
		"change": g.mem.change.as_ref().map(|c| match c {
			Change::Fencing { .. } => "handover-fencing",
			Change::HandoverSent { .. } => "handover-sent",
			Change::Both { .. } => "replace-both",
			Change::ReplaceSent { .. } => "replace-sent",
			Change::GivingUp { .. } => "giving-up",
		}),
	})
}

/// Where a witness said the pair moved (`host:port`), checked as the guard's own address is: the
/// same TLS settings and CA, since a witness moves with its certificate's CA.
pub fn moved_to(current: &NodeAddress, to: &str) -> Option<NodeAddress> {
	let (host, port) = to.rsplit_once(':')?;
	let port: u16 = port.parse().ok().filter(|p| *p > 0)?;
	let host_ok = !host.is_empty()
		&& host.len() <= 253
		&& host
			.bytes()
			.all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-');
	host_ok.then(|| NodeAddress {
		host: host.to_string(),
		port,
		sslmode: current.sslmode,
		ca_file: current.ca_file.clone(),
	})
}

/// A barrier running: the names generation it started at, what it is for, and the task.
type Barrier = (u64, BarrierFor, JoinHandle<Result<u64, String>>);

/// Which barrier is running: the standby's (`sync_from_lsn`) or a replacement's (`candidate_from_lsn`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BarrierFor {
	Standby,
	Candidate,
}

struct Guard {
	cfg: GuardConfig,
	start: Instant,
	lease_ms: u64,
	mem: Memory,
	/// What is on disk (`GuardState`).
	state: GuardState,
	/// The witness asked: the configured one, or where it said the pair moved.
	witness: NodeAddress,
	pg: Option<Backend>,
	witness_tls: Option<Arc<rustls::ClientConfig>>,
	/// Each standby's `reply_time` as last read, and when this guard first saw that value.
	replies: HashMap<String, (String, u64)>,
	/// `synchronous_standby_names` as last read or written, and when each keeper last streamed.
	sync_value: String,
	keepers_seen: HashMap<String, u64>,
	/// Since when the standby has heard nothing (its stream gone), on this guard's clock.
	stream_gone_since: Option<u64>,
	/// Standby: when the last message from the primary arrived, as last read while it streamed.
	last_receipt_at: Option<u64>,
	/// This tick: a call to the witness went unanswered, so no more are made until the next.
	witness_silent: bool,
	/// Primary: the highest flush its standby has reported (`pg_stat_replication`), kept after the
	/// standby's row is gone. What `FenceArchive` lets the archive have.
	last_flush: Option<u64>,
	/// Bumped by every change to `synchronous_standby_names`, so a barrier that finishes after a
	/// later change is thrown away.
	names_generation: u64,
	barrier: Option<Barrier>,
	/// When the Ask that was granted went out (the new lease is counted from it).
	asked_at: u64,
	timeouts_set: bool,
	last_error: Option<String>,
	/// A data node's copy: telling the catalog it holds the primary's place (`readdress.rs`).
	readdress: Option<Readdress>,
}

impl Guard {
	fn now(&self) -> u64 {
		self.start.elapsed().as_millis() as u64
	}

	/// The standby this primary's commits wait for: the witness's, once it has said, else the
	/// configured peer.
	fn peer(&self) -> String {
		self.mem
			.standby
			.clone()
			.unwrap_or_else(|| self.cfg.peer.clone())
	}

	/// The copy a replacement brings in, while one is asked or under way.
	fn candidate(&self) -> Option<String> {
		match &self.mem.change {
			Some(Change::Both { to, .. }) | Some(Change::ReplaceSent { to, .. }) => {
				return Some(to.clone());
			}
			_ => {}
		}
		self.mem
			.request
			.as_ref()
			.filter(|r| r.kind == RequestKind::Replace)
			.map(|r| r.to.clone())
	}

	fn keep(&mut self) -> Result<(), String> {
		self.state.peer = Some(self.cfg.peer.clone());
		write_state(&self.cfg.state_file, &self.state)
	}

	/// The step sent and unanswered, on disk, follows memory: cleared once settled.
	fn settle_sent(&mut self) {
		let sent = matches!(
			self.mem.change,
			Some(Change::HandoverSent { .. }) | Some(Change::ReplaceSent { .. })
		);
		if !sent && self.state.sent.is_some() {
			self.state.sent = None;
			if let Err(m) = self.keep() {
				self.trouble(format!("the guard's state: {m}"));
			}
		}
	}

	/// A standby's reading in `pg_stat_replication` (sync_state, flush, replay, reply_time).
	fn seen(&mut self, name: &str, row: &[Option<String>], now: u64) -> StandbySeen {
		let reply = row[3].clone().unwrap_or_default();
		let since = match self.replies.get(name) {
			Some((last, since)) if *last == reply => *since,
			// Not seen moving yet: counted as half a lease old until it does.
			None => now.saturating_sub(self.lease_ms / 2),
			Some(_) => now,
		};
		self.replies.insert(name.to_string(), (reply, since));
		StandbySeen {
			reply_age_ms: now - since,
			sync: row[0].as_deref() == Some("sync"),
			flush_lsn: lsn(row.get(1)),
			replay_lsn: lsn(row.get(2)),
		}
	}

	fn trouble(&mut self, m: String) {
		if self.last_error.as_ref() != Some(&m) {
			tracing::warn!("{m}");
		}
		self.last_error = Some(m);
	}

	async fn session(&mut self) -> Result<&mut Backend, String> {
		if self.pg.is_none() {
			self.pg = Some(pg_connect(&self.cfg).await?);
		}
		Ok(self.pg.as_mut().expect("just connected"))
	}

	async fn run_sql(&mut self, sql: &str) -> Result<(), String> {
		let r = self.session().await?.simple(sql).await;
		if r.is_err() {
			self.pg = None;
		}
		r.map(|_| ()).map_err(pg_error)
	}

	async fn rows(&mut self, sql: &str, params: &[&str]) -> Result<Rows, String> {
		let r = self.session().await?.query(sql, params).await;
		if r.is_err() {
			self.pg = None;
		}
		r.map_err(pg_error)
	}

	/// What the local Postgres shows, in `decide`'s terms.
	async fn facts(&mut self, now: u64) -> Postgres {
		match self.read(now).await {
			Ok(pg) => pg,
			Err(m) => {
				self.pg = None;
				self.trouble(format!("reading {}: {m}", self.cfg.pg));
				Postgres::Down
			}
		}
	}

	async fn read(&mut self, now: u64) -> Result<Postgres, String> {
		let head = self
			.rows(
				concat!(
					"SELECT pg_is_in_recovery()::text, current_setting('synchronous_standby_names'), \
					 CASE WHEN pg_is_in_recovery() THEN NULL \
					 ELSE pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::text END, ",
					archive_command_sql!()
				),
				&[],
			)
			.await?;
		let row = head.first().ok_or("no row")?;
		if row[0].as_deref() == Some("true") {
			self.replies.clear();
			let rx = self
				.rows(
					"SELECT (extract(epoch FROM clock_timestamp() - last_msg_receipt_time) * 1000)::bigint::text \
					 FROM pg_stat_wal_receiver WHERE status = 'streaming'",
					&[],
				)
				.await?;
			let age = rx
				.first()
				.and_then(|r| r[0].as_deref())
				.and_then(|s| s.parse::<i64>().ok())
				.map(|ms| ms.max(0) as u64);
			(self.stream_gone_since, self.last_receipt_at) =
				stream_gone(self.stream_gone_since, self.last_receipt_at, age, now);
			return Ok(Postgres::Standby {
				receive_age_ms: age,
			});
		}
		let value = row[1].clone().unwrap_or_default();
		let peer = self.peer();
		let names = names_of(&value, &peer, &self.cfg.keepers);
		self.sync_value = value.clone();
		if names.is_none() {
			self.trouble(format!(
				"synchronous_standby_names is {value:?}, which this guard did not set; read as the standby alone and gone"
			));
		}
		let current = lsn(row.get(2));
		const REPLICATION: &str = "SELECT sync_state, pg_wal_lsn_diff(flush_lsn, '0/0')::text, \
			 pg_wal_lsn_diff(replay_lsn, '0/0')::text, reply_time::text \
			 FROM pg_stat_replication WHERE application_name = $1 AND state = 'streaming' \
			 ORDER BY reply_time DESC NULLS LAST LIMIT 1";
		let rep = self.rows(REPLICATION, &[&peer]).await?;
		// The standby's flush as last read, kept when its row goes: what a fence lets the archive have.
		// Flush only moves forward, so an old reading is a lower bound, never past the fork.
		if let Some(r) = rep.first() {
			let flush = lsn(r.get(1));
			self.last_flush = Some(self.last_flush.map_or(flush, |f| f.max(flush)));
		}
		let standby = match rep.first() {
			Some(r) if names.is_some() => Some(self.seen(&peer, r, now)),
			_ => {
				self.replies.remove(&peer);
				None
			}
		};
		let candidate = match self.candidate().filter(|c| *c != peer) {
			Some(name) => {
				let row = self.rows(REPLICATION, &[&name]).await?;
				match row.first() {
					Some(r) => Some(self.seen(&name, r, now)),
					None => {
						self.replies.remove(&name);
						None
					}
				}
			}
			None => None,
		};
		let archive = row.get(3).cloned().flatten().unwrap_or_default();
		Ok(Postgres::Primary {
			names: names.unwrap_or(SyncNames::Standby),
			standby,
			candidate,
			lsn: current,
			archive_fenced: (!archive.trim().is_empty()).then(|| archive_is_fenced(&archive)),
		})
	}

	/// One call to the witness, numbered (`Memory::next_call`). A witness that moved the pair is
	/// followed once, there and then.
	async fn call(&mut self, call: Call, primary: bool) -> Option<Answer> {
		self.mem.next_call();
		let mut answer = self.exchange(&call).await?;
		if let (_, Answer::Moved { witness }) = &answer {
			let Some(to) = moved_to(&self.witness, witness) else {
				self.trouble(format!(
					"the witness says the pair moved to {witness:?}, not an address"
				));
				return None;
			};
			if to.to_string() == self.witness.to_string() {
				self.trouble(format!(
					"the witness says the pair moved to itself ({witness})"
				));
				return None;
			}
			tracing::warn!(from = %self.witness, to = %to, "the witness moved this pair: asking there");
			self.witness = to;
			answer = self.exchange(&call).await?;
			if matches!(answer.1, Answer::Moved { .. }) {
				self.trouble("the witness moved the pair twice in one call".into());
				return None;
			}
		}
		let (sent, answer) = answer;
		match &answer {
			Answer::Lease { lease_ms, .. } if *lease_ms != self.lease_ms => {
				tracing::warn!(
					witness = lease_ms,
					configured = self.lease_ms,
					"the witness's lease differs from LEPIS_GUARD_LEASE_MS; using the witness's"
				);
				self.lease_ms = *lease_ms;
				self.timeouts_set = false;
			}
			Answer::Granted { epoch } => {
				// On disk before this copy acts on it: a restart must not forget an epoch it holds.
				self.state.epoch = *epoch;
				self.state.demoted = false;
				// Its standby now is the copy it replaces, which the next renewal names.
				self.state.standby = None;
				if let Err(m) = self.keep() {
					self.trouble(format!("granted epoch {epoch} but could not keep it: {m}"));
					return None;
				}
				self.asked_at = sent;
				tracing::info!(epoch, "granted the primary's place");
			}
			Answer::Demoted { epoch, primary: p } if primary && !self.mem.demoted => {
				tracing::warn!(epoch, primary = %p, "demoted: another copy is the primary");
				self.hook(&self.cfg.on_demoted.clone(), "demoted");
			}
			Answer::Refused { reason } => self.trouble(format!("the witness refused: {reason}")),
			_ => {}
		}
		self.mem.heard(sent, primary, &answer);
		let standby = self.mem.standby.clone().filter(|_| primary);
		if (self.mem.demoted && !self.state.demoted)
			|| (standby.is_some() && standby != self.state.standby)
		{
			self.state.demoted |= self.mem.demoted;
			if standby.is_some() {
				self.state.standby = standby;
			}
			if let Err(m) = self.keep() {
				self.trouble(format!(
					"the guard could not keep what the witness said: {m}"
				));
			}
		}
		if !primary && let Answer::Demoted { epoch, .. } = answer {
			// A standby that learned a newer epoch keeps it.
			self.state.epoch = epoch;
			let _ = self.keep();
		}
		Some(answer)
	}

	/// The request and its answer, with when it was sent; `None` (and said) when there is none.
	async fn exchange(&mut self, call: &Call) -> Option<(u64, Answer)> {
		let sent = self.now();
		let body = call.to_json().to_string();
		let request = format!(
			"POST /v1/clusters/{}/call HTTP/1.1\r\nhost: {}\r\nauthorization: Bearer {}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
			encoded_id(&self.cfg.cluster),
			self.witness.host,
			self.cfg.token,
			body.len()
		);
		let wait = Duration::from_millis(match call {
			Call::Renew { .. } => renew_wait_ms(sent, self.mem.renewed_at, self.lease_ms),
			_ => self.lease_ms / 4,
		});
		let got = tokio::time::timeout(
			wait,
			http(&self.witness, self.witness_tls.as_ref(), request),
		)
		.await
		.unwrap_or_else(|_| Err(format!("{}: no answer in {wait:?}", self.witness)));
		let answer = match got {
			Ok((200, v)) => Answer::from_json(&v),
			Ok((status, v)) => {
				let m = v
					.pointer("/error/message")
					.and_then(Value::as_str)
					.unwrap_or("");
				self.trouble(format!("the witness answered {status}: {m}"));
				return None;
			}
			Err(m) => {
				self.witness_silent = true;
				self.trouble(m);
				return None;
			}
		};
		match answer {
			Some(a) => Some((sent, a)),
			None => {
				self.trouble("the witness's answer is not an answer".into());
				None
			}
		}
	}

	fn hook(&self, command: &Option<String>, event: &str) {
		let Some(command) = command.clone() else {
			return;
		};
		let (event, epoch, copy) = (event.to_string(), self.mem.epoch, self.cfg.copy.clone());
		tokio::spawn(async move {
			let run = tokio::process::Command::new("sh")
				.arg("-c")
				.arg(&command)
				.env("LEPIS_GUARD_EVENT", &event)
				.env("LEPIS_GUARD_EPOCH", epoch.to_string())
				.env("LEPIS_GUARD_COPY", &copy)
				.kill_on_drop(true)
				.status();
			match tokio::time::timeout(Duration::from_secs(300), run).await {
				Ok(Ok(s)) if s.success() => tracing::info!(%event, "hook ran"),
				Ok(Ok(s)) => tracing::warn!(%event, %s, "hook failed"),
				Ok(Err(e)) => tracing::warn!(%event, "hook did not start: {e}"),
				Err(_) => tracing::warn!(%event, "hook took over 300 s and was stopped"),
			}
		});
	}

	/// Nothing commits (a name no standby has), new transactions read-only, every client session
	/// ended: a backend waiting on its standby is told nothing, so no promise is lost.
	/// The keeper a commit waits for while the standby is gone (`keeper_name`), or nobody.
	async fn keeper(&mut self) -> Result<Option<String>, String> {
		if self.cfg.keepers.is_empty() {
			return Ok(None);
		}
		let now = self.now();
		let streaming: Vec<String> = self
			.rows(
				"SELECT DISTINCT application_name FROM pg_stat_replication WHERE state = 'streaming'",
				&[],
			)
			.await?
			.into_iter()
			.filter_map(|r| r[0].clone())
			.filter(|name| self.cfg.keepers.contains(name))
			.collect();
		for name in &streaming {
			self.keepers_seen.insert(name.clone(), now);
		}
		Ok(keeper_name(
			&self.cfg.keepers,
			&self.sync_value,
			&streaming,
			&self.keepers_seen,
			now,
			self.cfg.keeper_grace_ms,
		))
	}

	/// Each tick of a primary whose standby is gone: a keeper that came back is waited for, and one
	/// gone past its grace is not. The setting is read in this tick, so it is written only to change it.
	async fn keep_keeper(&mut self) -> Result<(), String> {
		if self.cfg.keepers.is_empty() {
			return Ok(());
		}
		let keeper = self.keeper().await?;
		let value = keeper.as_deref().map(quoted).unwrap_or_default();
		if value == self.sync_value.trim() {
			return Ok(());
		}
		self.names_generation += 1;
		self.set(&[("synchronous_standby_names", Some(value.clone()))])
			.await?;
		self.sync_value = value;
		match &keeper {
			Some(name) => {
				tracing::info!(%name, "the standby is gone: commits wait for this keeper")
			}
			None => tracing::warn!("no keeper streams: commits are kept by this copy alone"),
		}
		Ok(())
	}

	async fn fence(&mut self) -> Result<(), String> {
		self.names_generation += 1;
		// The archive is fenced in the same reload, before any session is ended: a primary that says
		// `lepis_fenced` with its archive still open is what the pod's archive gate cannot tell apart from
		// a fenced one, and ending the sessions ends the gate's own question too. A reading that fails
		// does not hold the fence back: `FenceArchive` fences the archive in the same tick.
		let archive = match self.fenced_archive().await {
			Ok(a) => a,
			Err(m) => {
				tracing::warn!(error = %m, "the archive is fenced after the fence, not with it");
				None
			}
		};
		let mut settings = vec![
			("synchronous_standby_names", Some(FENCED_NAME.to_string())),
			("default_transaction_read_only", Some("on".to_string())),
		];
		if let Some((command, _)) = &archive {
			settings.push(("archive_command", Some(command.clone())));
		}
		self.set(&settings).await?;
		if let Some((_, bound)) = archive {
			tracing::warn!(%bound, "the archive fenced with it: only segments before the standby's last flush");
		}
		// More than once: a login begun before the settings reached every process is not in the first
		// look, and would stay on a copy that only refuses its writes.
		for wait in FENCE_ENDS {
			tokio::time::sleep(wait).await;
			self.run_sql(
				"SELECT pg_terminate_backend(pid) FROM pg_stat_activity \
				 WHERE backend_type = 'client backend' AND pid <> pg_backend_pid()",
			)
			.await?;
		}
		Ok(())
	}

	/// Ends the stream of the standby reading from this demoted copy.
	async fn end_streams(&mut self) -> Result<(), String> {
		let peer = self.peer();
		self.rows(
			"SELECT count(pg_terminate_backend(pid))::text FROM pg_stat_replication \
			 WHERE application_name = $1",
			&[&peer],
		)
		.await?;
		tracing::info!(%peer, "ended the stream of the standby reading from this demoted copy");
		Ok(())
	}

	async fn set(&mut self, settings: &[(&str, Option<String>)]) -> Result<(), String> {
		// One statement at a time: ALTER SYSTEM refuses to run inside a transaction block, and a
		// multi-statement query string is one.
		for (name, value) in settings {
			let sql = match value {
				Some(v) => format!("ALTER SYSTEM SET {name} = {}", sql_literal(v)),
				None => format!("ALTER SYSTEM RESET {name}"),
			};
			self.run_sql(&sql).await?;
		}
		self.run_sql("SELECT pg_reload_conf()").await
	}

	/// `archive_command` now, and its `pg_settings.context`.
	async fn archive_command(&mut self) -> Result<(String, Option<String>), String> {
		let r = self
			.rows(
				concat!(
					"SELECT ",
					archive_command_sql!(),
					", (SELECT context FROM pg_settings WHERE name = 'archive_command')"
				),
				&[],
			)
			.await?;
		let row = r.first().ok_or("no row")?;
		Ok((row[0].clone().unwrap_or_default(), row[1].clone()))
	}

	/// `restore_command` now, and its `pg_settings.context` (`sighup` since Postgres 14).
	async fn restore_command(&mut self) -> Result<(String, Option<String>), String> {
		let r = self
			.rows(
				"SELECT current_setting('restore_command'), \
				 (SELECT context FROM pg_settings WHERE name = 'restore_command')",
				&[],
			)
			.await?;
		let row = r.first().ok_or("no row")?;
		Ok((row[0].clone().unwrap_or_default(), row[1].clone()))
	}

	/// `restore_command` and the retry interval back as they were, wherever a promotion's are left (a promotion
	/// that ended, or a guard that stopped in the middle of one). Best effort: a failure is logged,
	/// and the guard only refuses archive reads, never a write.
	async fn restore_plain(&mut self) {
		match self.restore_command().await {
			Ok((command, context)) if plain_restore_command(&command) != command => {
				let plain = plain_restore_command(&command).to_string();
				if context.as_deref() != Some("sighup") {
					self.trouble(format!(
						"restore_command takes {context:?} here, not a reload: the promotion's guard is left on it"
					));
				} else if let Err(m) = self.set(&[("restore_command", Some(plain))]).await {
					self.trouble(format!("restore_command could not be put back: {m}"));
				}
			}
			Ok(_) => {}
			Err(m) => self.trouble(format!("restore_command could not be read: {m}")),
		}
		let retry = self
			.rows("SELECT current_setting('wal_retrieve_retry_interval')", &[])
			.await;
		if matches!(&retry, Ok(r) if r.first().and_then(|r| r[0].as_deref()) == Some(PROMOTE_RETRY))
			&& let Err(m) = self.set(&[("wal_retrieve_retry_interval", None)]).await
		{
			self.trouble(format!(
				"wal_retrieve_retry_interval could not be put back: {m}"
			));
		}
	}

	/// `archive_command` set by a reload, never a restart: refused unless Postgres says a reload
	/// applies it (`sighup`, as it has since 8.3). An error leaves everything else as it was, the
	/// fence included, and the next tick reads the command again and tries again.
	/// The archive_command a fence gives this copy now, with its bound (the WAL file holding the standby's
	/// last flush, `archive_bound`); None when there is nothing to fence: nothing archives, or its guard is
	/// on already. An error when archive_command would take a restart here (never, since Postgres 13).
	async fn fenced_archive(&mut self) -> Result<Option<(String, String)>, String> {
		let flush = self
			.last_flush
			.map(|l| format!("{:X}/{:X}", l >> 32, l & 0xffff_ffff))
			.unwrap_or_default();
		let r = self
			.rows(
				concat!(
					"SELECT ",
					archive_command_sql!(),
					", (SELECT context FROM pg_settings WHERE name = 'archive_command'), \
					 CASE WHEN $1 = '' THEN NULL ELSE pg_walfile_name($1::pg_lsn) END"
				),
				&[&flush],
			)
			.await?;
		let row = r.first().ok_or("no row")?;
		let (command, context) = (row[0].clone().unwrap_or_default(), row[1].clone());
		fenced_archive_of(&command, context.as_deref(), row[2].as_deref())
	}

	async fn set_archive(&mut self, command: &str, context: Option<&str>) -> Result<(), String> {
		// Nothing archives (or archiving went off since the reading): nothing to guard or open.
		if unfence_archive_command(command).trim().is_empty() {
			return Ok(());
		}
		if context != Some("sighup") {
			return Err(format!(
				"archive_command takes {context:?} here, not a reload: left as it is"
			));
		}
		self.set(&[("archive_command", Some(command.to_string()))])
			.await
	}

	async fn act(&mut self, action: Action, pg: &Postgres) -> Result<(), String> {
		let (copy, epoch) = (self.cfg.copy.clone(), self.mem.epoch);
		let primary = matches!(pg, Postgres::Primary { .. });
		let peer = quoted(&self.peer());
		match action {
			Action::Renew => {
				self.call(Call::Renew { copy, epoch }, primary).await;
			}
			Action::Eligible(eligible) => {
				// A vouch names whom it is for, which the witness checks against its standby.
				let standby = eligible.then(|| self.peer());
				self.call(
					Call::Eligible {
						copy,
						epoch,
						eligible,
						standby,
					},
					primary,
				)
				.await;
			}
			Action::Ask => {
				let now = self.now();
				let lost = match pg {
					Postgres::Standby {
						receive_age_ms: Some(age),
					} => *age,
					_ => now.saturating_sub(self.stream_gone_since.unwrap_or(now)),
				};
				self.call(
					Call::Ask {
						copy,
						epoch,
						stream_lost_ms: lost,
					},
					primary,
				)
				.await;
			}
			Action::GoAsync => {
				self.names_generation += 1;
				let keeper = self.keeper().await?;
				let value = keeper.as_deref().map(quoted).unwrap_or_default();
				self.set(&[("synchronous_standby_names", Some(value.clone()))])
					.await?;
				self.sync_value = value;
				tracing::warn!(
					?keeper,
					"the standby is gone and the witness agrees: commits go on without it, waiting for the keeper named, if any"
				);
			}
			Action::GoSync => {
				self.names_generation += 1;
				self.mem.sync_from_lsn = None;
				self.set(&[("synchronous_standby_names", Some(peer))])
					.await?;
				tracing::info!("the standby is back: commits wait for it again");
			}
			Action::Fence => {
				self.fence().await?;
				tracing::warn!("fenced: no lease and no standby");
				self.hook(&self.cfg.on_fence.clone(), "fence");
			}
			Action::Unfence => {
				// A replacement's answer still awaited: both stay named, as they were.
				let names = match &self.mem.change {
					Some(Change::ReplaceSent { to, .. }) => both(&self.peer(), to),
					_ => peer,
				};
				self.names_generation += 1;
				self.mem.sync_from_lsn = None;
				self.set(&[
					("synchronous_standby_names", Some(names)),
					("default_transaction_read_only", None),
				])
				.await?;
				tracing::info!("unfenced: commits wait for the standby");
			}
			Action::HandoverFence => {
				let id = self
					.mem
					.request
					.as_ref()
					.map(|r| r.id.clone())
					.ok_or("no handover is asked")?;
				self.fence().await?;
				self.mem.change = Some(Change::Fencing {
					id: id.clone(),
					since: self.now(),
				});
				tracing::warn!(%id, "fenced for a handover: waiting for the standby to replay everything");
			}
			Action::Handover => {
				let id = match &self.mem.change {
					Some(Change::Fencing { id, .. }) | Some(Change::HandoverSent { id, .. }) => {
						id.clone()
					}
					_ => return Err("no handover under way".into()),
				};
				// On disk first: from here a restart stays fenced until the witness says.
				self.state.sent = Some((RequestKind::Handover, id.clone(), self.peer()));
				self.keep()?;
				// The handover's own answer is never a lease: one to a later renewal tells.
				self.mem.change = Some(Change::HandoverSent {
					id: id.clone(),
					from: self.mem.calls + 2,
				});
				let answer = self
					.call(
						Call::Handover {
							copy,
							epoch,
							id: id.clone(),
						},
						primary,
					)
					.await;
				match answer {
					Some(Answer::Demoted { .. }) => {
						tracing::warn!(%id, "handed over: the standby is the primary now");
						// Its stream ends now and not a tick later, so it asks and is granted at its next
						// look. Twice: its receiver dials again at once the first time, and only after
						// `wal_retrieve_retry_interval` the second.
						for wait in HANDED_OVER_ENDS {
							tokio::time::sleep(wait).await;
							if let Err(m) = self.end_streams().await {
								self.trouble(format!("the stream after the handover: {m}"));
							}
						}
					}
					// Refused: never taken, and a late copy of the call would be refused too.
					Some(Answer::Refused { .. }) => self.mem.change = None,
					_ => {}
				}
				self.settle_sent();
			}
			Action::GoBoth => {
				let r = self
					.mem
					.request
					.clone()
					.filter(|r| r.kind == RequestKind::Replace)
					.ok_or("no replacement is asked")?;
				self.names_generation += 1;
				self.mem.candidate_from_lsn = None;
				self.set(&[("synchronous_standby_names", Some(both(&self.peer(), &r.to)))])
					.await?;
				self.mem.change = Some(Change::Both {
					id: r.id.clone(),
					to: r.to.clone(),
					since: self.now(),
				});
				tracing::info!(id = %r.id, to = %r.to, "a new standby named beside the standby: commits wait for both");
			}
			Action::Replace => {
				let (id, to) = match &self.mem.change {
					Some(Change::Both { id, to, .. })
					| Some(Change::ReplaceSent { id, to, .. }) => (id.clone(), to.clone()),
					_ => return Err("no replacement under way".into()),
				};
				// On disk first: from here a restart keeps both named until the witness says.
				self.state.sent = Some((RequestKind::Replace, id.clone(), to.clone()));
				self.keep()?;
				self.mem.change = Some(Change::ReplaceSent {
					id: id.clone(),
					to: to.clone(),
					from: self.mem.calls + 1,
				});
				let answer = self
					.call(
						Call::Replace {
							copy,
							epoch,
							id: id.clone(),
						},
						primary,
					)
					.await;
				if let Some(Answer::Refused { .. }) = answer {
					self.mem.change = None;
					self.settle_sent();
				}
			}
			Action::Abandon(reason) => {
				let Some(id) = self.mem.request.as_ref().map(|r| r.id.clone()) else {
					return Ok(());
				};
				self.mem.change = Some(Change::GivingUp {
					id: id.clone(),
					reason,
				});
				tracing::warn!(%id, reason = reason.text(), "a change asked of the pair given up");
				self.call(
					Call::Abandon {
						copy,
						epoch,
						id,
						reason: reason.text().into(),
					},
					primary,
				)
				.await;
			}
			Action::Resolved => {
				self.mem.change = None;
				self.settle_sent();
			}
			Action::EndStreams => self.end_streams().await?,
			// The fence sets it itself (`fence`); this is for a fence whose reading failed, a copy found fenced
			// with its archive open (a restart between the two before this), and a demoted copy.
			Action::FenceArchive => {
				if let Some((command, bound)) = self.fenced_archive().await? {
					self.set(&[("archive_command", Some(command))]).await?;
					tracing::warn!(
						%bound,
						"the archive fenced too: only segments before the standby's last flush"
					);
				}
			}
			Action::UnfenceArchive => {
				let (command, context) = self.archive_command().await?;
				self.set_archive(unfence_archive_command(&command), context.as_deref())
					.await?;
				tracing::info!("the archive is open again");
			}
			// Out of recovery while still holding the grant: the promotion outlasted
			// `pg_promote`'s wait (half a lease) below and finished since. Recorded now, as an
			// answer in time would have been (`decide`).
			Action::Promote(epoch) if matches!(pg, Postgres::Primary { .. }) => {
				let (command, _) = self.archive_command().await?;
				tracing::warn!(epoch, "the promotion finished after pg_promote's wait");
				self.promoted(epoch, unfence_archive_command(&command).to_string());
				self.call(Call::Renew { copy, epoch }, true).await;
			}
			Action::Promote(epoch) => {
				// The archive opened in the same reload: a copy fenced as a primary once, and a
				// standby since, may still carry the guard, and the new timeline sorts past its bound.
				let (command, context) = self.archive_command().await?;
				let open = unfence_archive_command(&command).to_string();
				let mut settings = vec![
					("synchronous_standby_names", Some(String::new())),
					("default_transaction_read_only", None),
					("wal_retrieve_retry_interval", Some(PROMOTE_RETRY.into())),
				];
				if open != command && context.as_deref() == Some("sighup") {
					settings.push(("archive_command", Some(open.clone())));
				}
				// And the archive asked only for what a promotion cannot do without (RESTORE_GUARD).
				let (restore, restore_context) = self.restore_command().await?;
				if !plain_restore_command(&restore).trim().is_empty()
					&& restore_context.as_deref() == Some("sighup")
				{
					settings.push(("restore_command", Some(promote_restore_command(&restore))));
				}
				self.set(&settings).await?;
				let wait = (self.lease_ms / 2000).max(1).to_string();
				let done = self
					.rows("SELECT pg_promote(true, $1::int)::text", &[&wait])
					.await;
				// Whatever it answered: a promotion still under way reads the archive as before.
				self.restore_plain().await;
				match done {
					// A promotion already under way refuses a second one; the next tick sees which.
					Ok(r) if r.first().and_then(|r| r[0].as_deref()) == Some("true") => {
						self.promoted(epoch, open);
						// Its lease counts from when it asked for the place: renewed before anything is
						// decided, or a promotion of half a lease would end in a fence of its own.
						self.call(Call::Renew { copy, epoch }, true).await;
					}
					// Still under way: the grant is kept, and the tick that finds the copy out of
					// recovery records it (the arm above).
					Ok(_) => return Err("pg_promote did not finish in time".into()),
					Err(m) => return Err(format!("pg_promote: {m}")),
				}
			}
		}
		Ok(())
	}

	/// The promotion at `epoch` is done: remember it, run `on_promote`, and push what the archive
	/// is missing of the timeline left (`open` is the unguarded `archive_command`).
	fn promoted(&mut self, epoch: u64, open: String) {
		self.mem = Memory::promoted(epoch, self.asked_at);
		self.replies.clear();
		self.names_generation += 1;
		tracing::warn!(epoch, "promoted: this copy is the primary");
		self.hook(&self.cfg.on_promote.clone(), "promote");
		if !open.trim().is_empty() {
			let cfg = self.cfg.clone();
			tokio::spawn(async move {
				match push_left_timeline(cfg, open).await {
					Ok((pushed, failed)) if failed.is_empty() => {
						tracing::info!(pushed, "the timeline left is in the archive")
					}
					Ok((pushed, failed)) => tracing::warn!(
						pushed,
						?failed,
						"segments of the timeline left could not be archived"
					),
					Err(m) => tracing::warn!("archiving the timeline left: {m}"),
				}
			});
		}
	}

	/// Starts the barrier when the standby is named and its starting LSN is unknown, and takes the
	/// result of one that finished for the current names.
	async fn barrier(&mut self, pg: &Postgres) {
		let names = match pg {
			Postgres::Primary { names, .. } => Some(*names),
			_ => None,
		};
		// What the barrier is for now, and the value it waits to see in force.
		let wanted = match (names, &self.mem.change) {
			(Some(SyncNames::Standby), _) => Some((BarrierFor::Standby, quoted(&self.peer()))),
			(Some(SyncNames::Both), Some(Change::Both { to, .. })) => {
				Some((BarrierFor::Candidate, both(&self.peer(), to)))
			}
			_ => None,
		};
		if self
			.barrier
			.as_ref()
			.is_some_and(|(_, _, h)| h.is_finished())
		{
			let (generation, kind, handle) = self.barrier.take().expect("just seen");
			let result = handle.await.unwrap_or_else(|e| Err(e.to_string()));
			let current = generation == self.names_generation
				&& wanted.as_ref().is_some_and(|(k, _)| *k == kind);
			match result {
				Ok(lsn) if current && kind == BarrierFor::Standby => {
					self.mem.sync_from_lsn = Some(lsn);
					tracing::info!(
						lsn,
						"the standby is vouched for once it has flushed past this"
					);
				}
				Ok(lsn) if current => {
					self.mem.candidate_from_lsn = Some(lsn);
					tracing::info!(
						lsn,
						"the new standby has every acknowledged commit once it has flushed past this"
					);
				}
				Ok(_) => {}
				Err(m) => self.trouble(format!("sync barrier: {m}")),
			}
		}
		let unknown = match wanted.as_ref().map(|(k, _)| *k) {
			Some(BarrierFor::Standby) => self.mem.sync_from_lsn.is_none(),
			Some(BarrierFor::Candidate) => self.mem.candidate_from_lsn.is_none(),
			None => false,
		};
		if unknown
			&& self.barrier.is_none()
			&& let Some((kind, expect)) = wanted
		{
			let handle = tokio::spawn(sync_barrier(self.cfg.clone(), expect));
			self.barrier = Some((self.names_generation, kind, handle));
		}
	}

	async fn timeouts(&mut self) {
		if self.timeouts_set {
			return;
		}
		let wanted = timeout_settings(self.lease_ms);
		let names: Vec<String> = wanted.iter().map(|(n, _)| sql_literal(n)).collect();
		let sql = format!(
			"SELECT name, setting || coalesce(unit, '') FROM pg_settings WHERE name IN ({})",
			names.join(", ")
		);
		let Ok(rows) = self.rows(&sql, &[]).await else {
			return;
		};
		let have: HashMap<String, String> = rows
			.into_iter()
			.filter_map(|r| Some((r[0].clone()?, r[1].clone()?)))
			.collect();
		// pg_settings speaks in each setting's own unit (ms or s): compare in milliseconds.
		let ms = |v: &str| -> Option<u64> {
			let digits: String = v.chars().take_while(char::is_ascii_digit).collect();
			let n: u64 = digits.parse().ok()?;
			Some(if v.ends_with("ms") { n } else { n * 1000 })
		};
		let change: Vec<(&str, Option<String>)> = wanted
			.iter()
			.filter(|(n, v)| have.get(*n).and_then(|h| ms(h)) != ms(v))
			.map(|(n, v)| (*n, Some(v.clone())))
			.collect();
		if change.is_empty() || self.set(&change).await.is_ok() {
			self.timeouts_set = true;
		}
	}

	fn write_status(&self, pg: &Postgres, now: u64) {
		let Some(path) = &self.cfg.status_file else {
			return;
		};
		let tmp = path.with_extension("tmp");
		let text = status_json(self, pg, now).to_string();
		if std::fs::write(&tmp, text).is_ok() {
			let _ = std::fs::rename(&tmp, path);
		}
	}

	async fn tick(&mut self) {
		let now = self.now();
		let pg = self.facts(now).await;
		if !matches!(pg, Postgres::Down) {
			self.timeouts().await;
		}
		self.barrier(&pg).await;
		let mut failed = false;
		self.witness_silent = false;
		let granted_before = self.mem.granted;
		let actions = in_tick_order(decide(now, self.lease_ms, pg, &self.mem));
		// Commits wait for nobody and this tick changes nothing of that: the keepers' turn.
		let alone = matches!(
			pg,
			Postgres::Primary {
				names: SyncNames::Off,
				..
			}
		) && !actions.iter().any(|a| {
			matches!(
				a,
				Action::GoSync | Action::Fence | Action::HandoverFence | Action::GoBoth
			)
		});
		if alone && let Err(m) = self.keep_keeper().await {
			self.trouble(format!("the keepers: {m}"));
		}
		for action in actions {
			if self.witness_silent && calls_witness(action) {
				continue;
			}
			if let Err(m) = self.act(action, &pg).await {
				self.trouble(format!("{action:?}: {m}"));
				failed = true;
				break;
			}
		}
		// A grant that came in this tick is acted on in it, as the next tick's `decide` would (a
		// standby holding a grant is promoted, whatever else it reads), a tick sooner: a second of
		// the live drill's 4.1 s from the grant to the promotion.
		if !failed
			&& granted_before.is_none()
			&& matches!(pg, Postgres::Standby { .. })
			&& let Some(epoch) = self.mem.granted
		{
			let action = Action::Promote(epoch);
			if let Err(m) = self.act(action, &pg).await {
				self.trouble(format!("{action:?}: {m}"));
				failed = true;
			}
		}
		self.settle_sent();
		if !failed && self.last_error.is_some() && !matches!(pg, Postgres::Down) {
			self.last_error = None;
		}
		// After this tick's calls, so a promotion or a renewal in it counts; with the tick's own
		// reading of the copy (a fence decided in it has also ended the lease or begun a handover).
		let end = self.now();
		if let Some(r) = self.readdress.as_mut() {
			let due = readdress::due(&pg, &self.mem, end, self.lease_ms, r.named());
			if let Some(m) = r.tick(due, self.mem.epoch, end, self.lease_ms / 4).await {
				self.trouble(m);
			}
		}
		self.write_status(&pg, now);
	}
}

/// Runs until stopped. A primary renews once before its first decision, so a restart does not
/// fence a healthy copy for want of a lease it simply has not asked for yet.
pub async fn run_guard(cfg: GuardConfig) -> Result<(), String> {
	let mut state = read_state(&cfg.state_file)?;
	let epoch = state.epoch;
	// Written again in the form this definition calls for (a definition that caught up with a
	// replacement lets a guard from before it start here again).
	state.peer = Some(cfg.peer.clone());
	write_state(&cfg.state_file, &state)?;
	let witness = cfg.witness.clone();
	// The client config speaks Postgres's ALPN; the witness's listener offers HTTP/1.1.
	let tls_for = |a: &NodeAddress, alpn: &[u8]| -> Result<_, String> {
		Ok(crate::tls::client_config(a)?.map(|c| {
			let mut c = (*c).clone();
			c.alpn_protocols = vec![alpn.to_vec()];
			Arc::new(c)
		}))
	};
	let readdress = cfg.readdress.clone().map(Readdress::new).transpose()?;
	let mut g = Guard {
		readdress,
		witness_tls: tls_for(&cfg.witness, b"http/1.1")?,
		lease_ms: cfg.lease_ms,
		cfg,
		start: Instant::now(),
		mem: Memory {
			epoch,
			demoted: state.demoted,
			standby: state.standby.clone(),
			change: state.change(),
			..Memory::default()
		},
		state,
		witness,
		pg: None,
		replies: HashMap::new(),
		sync_value: String::new(),
		keepers_seen: HashMap::new(),
		stream_gone_since: None,
		last_receipt_at: None,
		witness_silent: false,
		last_flush: None,
		names_generation: 0,
		barrier: None,
		asked_at: 0,
		timeouts_set: false,
		last_error: None,
	};
	tracing::info!(copy = %g.cfg.copy, cluster = %g.cfg.cluster, epoch, witness = %g.witness, change = ?g.mem.change, node = ?g.cfg.readdress.as_ref().map(|r| r.node), "snout-lepis guard starting");
	let now = g.now();
	let pg = g.facts(now).await;
	// A guard stopped between a promotion's reload and its end left RESTORE_GUARD on: off it comes.
	if !matches!(pg, Postgres::Down) {
		g.restore_plain().await;
	}
	if let Postgres::Primary { .. } = pg {
		let copy = g.cfg.copy.clone();
		g.call(Call::Renew { copy, epoch }, true).await;
	}
	let mut every = tokio::time::interval(Duration::from_millis(g.cfg.tick_ms));
	every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
	loop {
		every.tick().await;
		g.tick().await;
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
		let mut m: HashMap<String, String> = [
			("LEPIS_GUARD_WITNESS", "10.99.0.3:7445"),
			("LEPIS_GUARD_WITNESS_SSLMODE", "disable"),
			("LEPIS_GUARD_CLUSTER", "control-plane"),
			("LEPIS_GUARD_TOKEN", "t"),
			("LEPIS_GUARD_COPY", "oregon"),
			("LEPIS_GUARD_PEER", "toronto"),
			("LEPIS_GUARD_PG_PASSWORD", "p"),
			("LEPIS_GUARD_STATE", "/var/lib/lepis/guard.json"),
		]
		.iter()
		.map(|(k, v)| (k.to_string(), v.to_string()))
		.collect();
		for (k, v) in pairs {
			m.insert(k.to_string(), v.to_string());
		}
		m
	}

	#[test]
	fn the_configuration_has_safe_defaults_and_refuses_what_cannot_work() {
		let c = GuardConfig::from_map(&env(&[])).unwrap();
		assert_eq!((c.pg.host.as_str(), c.pg.port), ("127.0.0.1", 5432));
		assert_eq!(c.pg.sslmode, SslMode::Disable);
		assert_eq!(c.witness.sslmode, SslMode::Disable);
		assert_eq!((c.lease_ms, c.tick_ms), (10_000, 1_000));
		let remote =
			GuardConfig::from_map(&env(&[("LEPIS_GUARD_PG", "db.internal:6432")])).unwrap();
		assert_eq!(remote.pg.sslmode, SslMode::VerifyFull);
		for bad in [
			("LEPIS_GUARD_TICK_MS", "2001"),
			("LEPIS_GUARD_LEASE_MS", "1000"),
			("LEPIS_GUARD_PEER", "oregon"),
			("LEPIS_GUARD_COPY", FENCED_NAME),
			("LEPIS_GUARD_PG_SSLMODE", "prefer"),
			("LEPIS_GUARD_CLUSTER", "p/n/x"),
			("LEPIS_GUARD_CLUSTER", "p%2Fn"),
			("LEPIS_GUARD_CLUSTER", "p n"),
		] {
			assert!(GuardConfig::from_map(&env(&[bad])).is_err(), "{bad:?}");
		}
		// A data node's pair: `<project ref>/<node ref>`, sent to the witness as `%2F`.
		let node = GuardConfig::from_map(&env(&[(
			"LEPIS_GUARD_CLUSTER",
			"a19x3mjw9p0j1/b2k4m6p8r0t1v",
		)]))
		.expect("a data node's pair name");
		assert_eq!(encoded_id(&node.cluster), "a19x3mjw9p0j1%2Fb2k4m6p8r0t1v");
		assert!(c.readdress.is_none(), "the home's guard tells no catalog");
		let mut missing = env(&[]);
		missing.remove("LEPIS_GUARD_TOKEN");
		assert!(GuardConfig::from_map(&missing).is_err());
	}

	#[test]
	fn a_keeper_named_alone_is_nobody_for_the_pair_and_is_chosen_while_it_streams() {
		let keepers = vec!["sd-k1".to_string(), "sd-k2".to_string()];
		assert_eq!(names_of("\"sd-k1\"", "b", &keepers), Some(SyncNames::Off));
		assert_eq!(names_of("\"sd-k3\"", "b", &keepers), None);
		// The standby's own name is the standby's, whatever the list says.
		assert_eq!(
			names_of("\"b\"", "b", &["b".to_string()]),
			Some(SyncNames::Standby)
		);

		let seen = HashMap::from([("sd-k1".to_string(), 1_000), ("sd-k2".to_string(), 1_000)]);
		let both = keepers.clone();
		let pick = |current: &str, streaming: &[String], now: u64| {
			keeper_name(&keepers, current, streaming, &seen, now, 10_000)
		};
		assert_eq!(
			pick("", &both, 2_000).as_deref(),
			Some("sd-k1"),
			"the first that streams"
		);
		assert_eq!(
			pick("\"sd-k2\"", &both, 2_000).as_deref(),
			Some("sd-k2"),
			"the one named is kept while it streams"
		);
		assert_eq!(
			pick("\"sd-k1\"", &[], 5_000).as_deref(),
			Some("sd-k1"),
			"gone, within its grace"
		);
		assert_eq!(
			pick("\"sd-k1\"", &[], 11_000),
			None,
			"gone past its grace, no other"
		);
		assert_eq!(
			pick("\"sd-k1\"", &both[1..], 11_000).as_deref(),
			Some("sd-k2"),
			"gone past its grace, another streams"
		);
		assert_eq!(pick("", &[], 2_000), None, "none streams");
	}

	#[test]
	fn keepers_are_read_from_the_environment_and_never_name_the_pair() {
		let base = [
			("LEPIS_GUARD_WITNESS", "w:7445"),
			("LEPIS_GUARD_CLUSTER", "cp"),
			("LEPIS_GUARD_TOKEN", "t"),
			("LEPIS_GUARD_COPY", "a"),
			("LEPIS_GUARD_PEER", "b"),
			("LEPIS_GUARD_PG_PASSWORD", "p"),
			("LEPIS_GUARD_STATE", "/tmp/s"),
		];
		let with = |keepers: &str| {
			let mut map = env(&base);
			map.insert("LEPIS_GUARD_KEEPERS".into(), keepers.into());
			GuardConfig::from_map(&map)
		};
		let none = GuardConfig::from_map(&env(&base)).expect("no keepers is a guard as before");
		assert!(none.keepers.is_empty());
		let two = with("sd-k1, sd-k2").expect("two keepers");
		assert_eq!(two.keepers, ["sd-k1", "sd-k2"]);
		assert_eq!(two.keeper_grace_ms, two.lease_ms);
		for bad in ["b", "a,sd-k1", "sd-k1,sd-k1", "lepis_fenced", "K1", "k'1"] {
			assert!(with(bad).is_err(), "{bad}");
		}
	}

	#[test]
	fn names_read_back_as_this_guard_writes_them_and_anything_else_is_unknown() {
		assert_eq!(quoted("toronto"), "\"toronto\"");
		assert_eq!(quoted("a\"b"), "\"a\"\"b\"");
		assert_eq!(names_of("", "toronto", &[]), Some(SyncNames::Off));
		assert_eq!(
			names_of("lepis_fenced", "toronto", &[]),
			Some(SyncNames::Fenced)
		);
		assert_eq!(
			names_of("\"toronto\"", "toronto", &[]),
			Some(SyncNames::Standby)
		);
		assert_eq!(
			names_of("toronto", "toronto", &[]),
			Some(SyncNames::Standby)
		);
		// A keeper could stand in for the standby: never read as the standby alone.
		assert_eq!(names_of("FIRST 1 (toronto, keeper)", "toronto", &[]), None);
		assert_eq!(names_of("*", "toronto", &[]), None);
		// A replacement's two, read back whichever of them the witness holds the standby.
		let two = both("toronto", "sd-new");
		assert_eq!(two, "FIRST 2 (\"toronto\", \"sd-new\")");
		assert_eq!(both_names(&two), Some(("toronto".into(), "sd-new".into())));
		assert_eq!(names_of(&two, "toronto", &[]), Some(SyncNames::Both));
		assert_eq!(names_of(&two, "sd-new", &[]), Some(SyncNames::Both));
		assert_eq!(names_of(&two, "keeper", &[]), None);
		assert_eq!(
			both_names(&both("a\"b", "c")),
			Some(("a\"b".into(), "c".into()))
		);
		assert_eq!(both_names("FIRST 2 (\"a\", \"a\")"), None);
		assert_eq!(both_names("FIRST 2 (\"a\")"), None);
	}

	#[test]
	fn a_moved_witness_is_followed_with_the_same_tls_and_a_bad_address_is_not() {
		let c = GuardConfig::from_map(&env(&[])).unwrap();
		let to = moved_to(&c.witness, "10.99.0.7:7446").unwrap();
		assert_eq!(
			(to.host.as_str(), to.port, to.sslmode),
			("10.99.0.7", 7446, c.witness.sslmode)
		);
		for bad in [
			"10.99.0.7",
			"10.99.0.7:0",
			":7445",
			"a b:7445",
			"10.99.0.7:99999",
		] {
			assert!(moved_to(&c.witness, bad).is_none(), "{bad}");
		}
	}

	const PUSH: &str = "snoutpod-pgbackrest archive-push %p";

	/// What the archiver runs for `name`: `command` with `%p` and `%f` expanded as Postgres does,
	/// run by `sh` in `dir`; its output.
	fn archiver(command: &str, name: &str, dir: &Path) -> String {
		let cmd = command
			.replace("%p", &format!("pg_wal/{name}"))
			.replace("%f", name);
		let out = std::process::Command::new("sh")
			.arg("-c")
			.arg(&cmd)
			.current_dir(dir)
			.output()
			.expect("sh runs");
		String::from_utf8_lossy(&out.stdout).trim().to_string()
	}

	fn archived<'a>(command: &str, names: &[&'a str]) -> Vec<&'a str> {
		let dir = std::env::temp_dir();
		names
			.iter()
			.copied()
			.filter(|n| archiver(command, n, &dir) == format!("archived {n}"))
			.collect()
	}

	const GET: &str = "snoutpod-pgbackrest archive-get %f \"%p\"";

	/// What a promotion's `restore_command` does for `name` in a data directory whose `pg_wal`
	/// holds `local`: whether it found the file, and what the command it had was asked.
	fn restored(command: &str, name: &str, local: &[&str]) -> (bool, String) {
		let dir = std::env::temp_dir().join(format!("lepis-restore-{}-{name}", std::process::id()));
		std::fs::create_dir_all(dir.join("pg_wal")).unwrap();
		for f in local {
			std::fs::write(dir.join("pg_wal").join(f), "").unwrap();
		}
		let out = std::process::Command::new("sh")
			.arg("-c")
			.arg(
				command
					.replace("%p", "pg_wal/RECOVERYXLOG")
					.replace("%f", name),
			)
			.current_dir(&dir)
			.output()
			.expect("sh runs");
		std::fs::remove_dir_all(&dir).unwrap();
		(
			out.status.success(),
			String::from_utf8_lossy(&out.stdout).trim().to_string(),
		)
	}

	#[test]
	fn a_promotion_asks_the_archive_only_for_a_timeline_it_has_not_seen() {
		// The 2026-10-26 drill's promoted copy: on timeline 3, its history in pg_wal.
		let guarded = promote_restore_command("echo asked %f");
		let local = ["00000003.history", "000000030000001B000000D2"];
		// Segments: never asked, whether pg_wal has them or not.
		for seg in ["000000030000001B000000D3", "000000030000001B000000D2"] {
			assert_eq!(
				restored(&guarded, seg, &local),
				(false, String::new()),
				"{seg}"
			);
		}
		// Its own timeline's history: Postgres reads pg_wal's copy.
		assert_eq!(
			restored(&guarded, "00000003.history", &local),
			(false, String::new())
		);
		// The next timeline's: still asked, so one another copy took is never chosen again.
		assert_eq!(
			restored(&guarded, "00000004.history", &local),
			(true, "asked 00000004.history".to_string())
		);
		// Unguarded, everything is asked, as before.
		assert_eq!(
			restored("echo asked %f", "000000030000001B000000D3", &local).1,
			"asked 000000030000001B000000D3"
		);
		// On and off, never stacked, and nothing else is touched by the strip.
		assert_eq!(plain_restore_command(&promote_restore_command(GET)), GET);
		let twice = promote_restore_command(&promote_restore_command(GET));
		assert_eq!(twice.matches("case").count(), 1);
		assert_eq!(plain_restore_command(GET), GET);
		assert_eq!(plain_restore_command(""), "");
	}

	#[test]
	fn a_fence_guards_the_archive_once_and_only_where_something_archives() {
		let bound = "000000030000001B000000D2";
		let (command, b) = fenced_archive_of(PUSH, Some("sighup"), Some(bound))
			.unwrap()
			.unwrap();
		assert_eq!(
			(command.as_str(), b.as_str()),
			(fence_archive_command(PUSH, bound).as_str(), bound)
		);
		// Already guarded (the fence set it, then FenceArchive in the same tick): nothing to set again.
		assert_eq!(
			fenced_archive_of(&command, Some("sighup"), Some(bound)),
			Ok(None)
		);
		// Nothing archives: nothing to guard.
		assert_eq!(fenced_archive_of("", Some("sighup"), Some(bound)), Ok(None));
		// No flush ever seen: bound 0, nothing more is archived.
		assert_eq!(
			fenced_archive_of(PUSH, Some("sighup"), None)
				.unwrap()
				.unwrap()
				.1,
			"0"
		);
		// Not a reload here: refused, and the fence goes on without it.
		assert!(fenced_archive_of(PUSH, Some("postmaster"), Some(bound)).is_err());
	}

	#[test]
	fn the_fence_guard_goes_on_and_comes_off_the_command_it_had() {
		let fenced = fence_archive_command(PUSH, "000000030000001B000000D2");
		assert!(archive_is_fenced(&fenced));
		assert_eq!(unfence_archive_command(&fenced), PUSH);
		// A second fence moves the bound; it never stacks a second guard.
		let again = fence_archive_command(&fenced, "000000030000001B000000D4");
		assert_eq!(again.matches("expr").count(), 1);
		assert!(again.contains("x000000030000001B000000D4"));
		assert_eq!(unfence_archive_command(&again), PUSH);
		// The command as it was is never touched by the strip, nor anything that only looks close.
		assert!(!archive_is_fenced(PUSH));
		assert_eq!(unfence_archive_command(PUSH), PUSH);
		let near = "LC_ALL=C expr \"x%f\" \"<\" \"x0\" && something";
		assert_eq!(unfence_archive_command(near), near);
		assert_eq!(
			archive_bound(Some("000000030000001B000000D2")),
			"000000030000001B000000D2"
		);
		for odd in [
			None,
			Some(""),
			Some("00000003.history"),
			Some("000000030000001b000000d2"),
		] {
			assert_eq!(archive_bound(odd), "0");
		}
	}

	#[test]
	fn a_fenced_primary_archives_nothing_past_the_fork() {
		// The 2026-10-26 cut: the standby's last flush in D2, the fenced copy writing on into D4.
		let fenced = fence_archive_command("echo archived %f", "000000030000001B000000D2");
		let pg_wal = [
			"000000030000001B000000D0",
			"000000030000001B000000D1",
			"000000030000001B000000D2",
			"000000030000001B000000D3",
			"000000030000001B000000D4",
		];
		assert_eq!(
			archived(&fenced, &pg_wal),
			["000000030000001B000000D0", "000000030000001B000000D1"]
		);
		// All-digit names are compared as strings, not numbers; a later timeline sorts after.
		let digits = fence_archive_command("echo archived %f", "000000030000002000000010");
		assert_eq!(
			archived(
				&digits,
				&[
					"000000030000002000000009",
					"000000030000002000000011",
					"000000040000002000000001"
				]
			),
			["000000030000002000000009"]
		);
		// No flush ever seen: nothing more at all.
		let blind = fence_archive_command("echo archived %f", &archive_bound(None));
		assert!(archived(&blind, &pg_wal).is_empty());
		assert!(archived(&blind, &["00000003.history"]).is_empty());
		// Open again, the command as it was archives everything.
		assert_eq!(archived(unfence_archive_command(&fenced), &pg_wal), pg_wal);
	}

	#[test]
	fn a_stale_flush_archives_less_and_the_promotion_pushes_what_it_held_back() {
		// The last reading said D1; the standby had really flushed into D2. Whole and before the
		// fork, D1 is then held back too: less, never more.
		let pg_wal = [
			"000000030000001B000000D0",
			"000000030000001B000000D1",
			"000000030000001B000000D2",
			"000000030000001B000000D3",
		];
		let stale = archived(
			&fence_archive_command("echo archived %f", "000000030000001B000000D1"),
			&pg_wal,
		);
		let fresh = archived(
			&fence_archive_command("echo archived %f", "000000030000001B000000D2"),
			&pg_wal,
		);
		assert_eq!(stale, ["000000030000001B000000D0"]);
		assert!(stale.iter().all(|n| fresh.contains(n)));
		assert!(
			!stale.contains(&"000000030000001B000000D1")
				&& fresh.contains(&"000000030000001B000000D1")
		);
		// The promoted standby holds D1 whole (and the fork's segment only as its new timeline's
		// copy and a .partial): its push after the promotion takes D1, and nothing past the fork.
		let promoted = [
			"000000030000001B000000D0",
			"000000030000001B000000D1",
			"000000030000001B000000D2.partial",
			"00000004.history",
			"000000040000001B000000D2",
			"000000040000001B000000D3",
			"000000020000001A000000EB",
		];
		assert_eq!(
			left_timeline_segments("00000004", &promoted),
			["000000030000001B000000D0", "000000030000001B000000D1"]
		);
		assert!(left_timeline_segments("00000001", &["000000000000000000000001"]).is_empty());
		assert!(left_timeline_segments("zz", &promoted).is_empty());
	}

	#[test]
	fn the_promotion_push_runs_the_archive_command_from_the_data_directory() {
		let dir = std::env::temp_dir().join(format!("lepis-push-{}", std::process::id()));
		std::fs::create_dir_all(dir.join("pg_wal")).expect("dir");
		std::fs::write(dir.join("pg_wal/000000030000001B000000D0"), "wal").expect("file");
		let command = "test -f %p && echo %f 100%% >> pushed.txt";
		let script = push_script(
			command,
			&["000000030000001B000000D0", "000000030000001B000000D1"],
		);
		let out = std::process::Command::new("sh")
			.arg("-c")
			.arg(&script)
			.current_dir(&dir)
			.output()
			.expect("sh runs");
		let lines = String::from_utf8_lossy(&out.stdout).to_string();
		assert_eq!(
			lines.lines().collect::<Vec<_>>(),
			[
				"pushed 000000030000001B000000D0",
				"failed 000000030000001B000000D1"
			]
		);
		assert_eq!(
			std::fs::read_to_string(dir.join("pushed.txt"))
				.expect("pushed")
				.trim(),
			"000000030000001B000000D0 100%"
		);
		let _ = std::fs::remove_dir_all(&dir);
	}

	#[test]
	fn a_fence_never_waits_behind_a_call_to_the_witness() {
		assert_eq!(
			in_tick_order(vec![Action::Renew, Action::Fence, Action::FenceArchive]),
			[Action::Fence, Action::FenceArchive, Action::Renew]
		);
		assert_eq!(
			in_tick_order(vec![Action::Renew, Action::Eligible(false)]),
			[Action::Renew, Action::Eligible(false)]
		);
		assert_eq!(
			in_tick_order(vec![Action::Renew, Action::Unfence, Action::UnfenceArchive]),
			[Action::Unfence, Action::UnfenceArchive, Action::Renew]
		);
		assert!(calls_witness(Action::Ask) && !calls_witness(Action::Promote(2)));
		// A handover's fence comes before the renewal; its step after it.
		assert_eq!(
			in_tick_order(vec![Action::Renew, Action::HandoverFence]),
			[Action::HandoverFence, Action::Renew]
		);
		assert_eq!(
			in_tick_order(vec![
				Action::Renew,
				Action::Unfence,
				Action::Abandon(super::super::decide::Reason::Behind)
			]),
			[
				Action::Unfence,
				Action::Renew,
				Action::Abandon(super::super::decide::Reason::Behind)
			]
		);
	}

	#[test]
	fn a_renewal_waits_no_longer_than_the_lease_it_would_keep() {
		const L: u64 = 10_000;
		// Just renewed: a quarter lease, as before.
		assert_eq!(renew_wait_ms(100, Some(0), L), 2_500);
		// A second of the lease left: a second, so the next decision comes when it runs out.
		assert_eq!(renew_wait_ms(4_000, Some(0), L), 1_000);
		// Run out already: the floor, a twentieth.
		assert_eq!(renew_wait_ms(6_000, Some(0), L), 500);
		// Never renewed: a quarter lease.
		assert_eq!(renew_wait_ms(6_000, None, L), 2_500);
	}

	#[test]
	fn a_lost_stream_counts_from_the_last_message_not_from_the_receiver_giving_up() {
		// Streaming, the last message 300 ms ago.
		assert_eq!(stream_gone(None, None, Some(300), 1_000), (None, Some(700)));
		// The receiver gave up at wal_receiver_timeout: gone since the message at 700.
		assert_eq!(
			stream_gone(None, Some(700), None, 6_000),
			(Some(700), Some(700))
		);
		// And it stays that, reading after reading.
		assert_eq!(
			stream_gone(Some(700), Some(700), None, 9_000),
			(Some(700), Some(700))
		);
		// Back, then gone again: from the newer message.
		assert_eq!(
			stream_gone(Some(700), Some(700), Some(0), 20_000),
			(None, Some(20_000))
		);
		assert_eq!(
			stream_gone(None, Some(20_000), None, 26_000),
			(Some(20_000), Some(20_000))
		);
		// A guard that never saw it stream: from its first reading, as before.
		assert_eq!(stream_gone(None, None, None, 5_000), (Some(5_000), None));
	}

	#[test]
	fn the_timeouts_let_an_idle_cluster_hear_itself_every_quarter_lease() {
		let t = timeout_settings(10_000);
		assert_eq!(t[0], ("wal_sender_timeout", "5000ms".to_string()));
		assert_eq!(t[1], ("wal_receiver_timeout", "5000ms".to_string()));
		assert_eq!(t[2], ("wal_receiver_status_interval", "10s".to_string()));
	}

	#[test]
	fn the_status_file_says_the_build_and_the_witness_asked() {
		let cfg = GuardConfig::from_map(&env(&[])).unwrap();
		let g = Guard {
			witness: cfg.witness.clone(),
			lease_ms: cfg.lease_ms,
			cfg,
			start: Instant::now(),
			mem: Memory::default(),
			state: GuardState::default(),
			pg: None,
			witness_tls: None,
			replies: HashMap::new(),
			sync_value: String::new(),
			keepers_seen: HashMap::new(),
			stream_gone_since: None,
			last_receipt_at: None,
			witness_silent: false,
			last_flush: None,
			names_generation: 0,
			barrier: None,
			asked_at: 0,
			timeouts_set: false,
			last_error: None,
			readdress: None,
		};
		let v = status_json(
			&g,
			&Postgres::Standby {
				receive_age_ms: None,
			},
			0,
		);
		assert_eq!(v["build"], json!(crate::guard::BUILD));
		assert!(!crate::guard::BUILD.is_empty());
		assert_eq!(v["witness"], json!("10.99.0.3:7445"));
	}

	#[test]
	fn the_epoch_survives_on_disk_and_starts_at_one() {
		let dir = std::env::temp_dir().join(format!("lepis-guard-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&dir);
		std::fs::create_dir_all(&dir).unwrap();
		let f = dir.join("guard.json");
		assert_eq!(read_epoch(&f).unwrap(), 1);
		write_epoch(&f, 7).unwrap();
		assert_eq!(read_epoch(&f).unwrap(), 7);
		std::fs::write(&f, "{}").unwrap();
		assert!(read_epoch(&f).is_err());
		// A demotion and a step sent are kept beside it, and the epoch alone leaves them be.
		let state = GuardState {
			epoch: 3,
			demoted: true,
			standby: Some("sd-new".into()),
			sent: Some((RequestKind::Handover, "x".into(), "toronto".into())),
			peer: None,
		};
		write_state(&f, &state).unwrap();
		write_epoch(&f, 4).unwrap();
		let back = read_state(&f).unwrap();
		assert_eq!(back, GuardState { epoch: 4, ..state });
		assert_eq!(
			back.change(),
			Some(Change::HandoverSent {
				id: "x".into(),
				from: 1
			})
		);
		let _ = std::fs::remove_dir_all(&dir);
	}
}
