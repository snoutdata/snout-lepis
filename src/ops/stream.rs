//! What Lepis does for a change stream on a split project:
//!
//! - **The move marker.** At the cutover of every move of a sharded table's rows between two
//!   nodes that both keep serving (a chunk move, a range move, a pin, a distribute, the physical
//!   path), each side writes, for every piece that moves, a transactional
//!   `pg_logical_emit_message` with prefix `lepis.move` and content `{"chunk", "from", "to",
//!   "epoch"}` (`mark_cutover`). A reader holds the new node's changes until the old node's
//!   stream has passed its own marker of the same move, so one row's changes keep their order
//!   across the move. The marker goes in a transaction of its own on a session with no origin: a
//!   reader drops a whole transaction that carries one (Lepis's own writes, `Pg::own_writes`).
//! - **`lepis.hold`** (catalog_jobs.sql): while any unexpired row is there, no move starts (a
//!   transfer step waits, saying who holds it and why); a move already running finishes.
//!   `lepis.moving()` says whether one is still between its start and its source cleanup.
//! - **A node leaves only once its streams have everything** (S-D, "data stream loss is not
//!   acceptable"): a node is removed only once every `cdc_*` slot on it has confirmed a position
//!   taken after its last row left it (`wait_streams`); Lepis waits for that with no time limit,
//!   never drops an unconfirmed slot, and drops the confirmed ones with the node.

use std::time::Duration;

use serde_json::json;

use serde_json::Value;

use super::steps::{StepCtx, cancelled, connect_node, in_recovery};
use super::{Change, OpError, Pg, load_catalog, same};
use crate::catalog::{
	Catalog, NodeId, NodeState, RelationKind, RelationName, quote_ident, quote_literal,
};

/// The message prefix a reader turns into a marker.
pub const MARKER_PREFIX: &str = "lepis.move";

/// One piece of a move, as both nodes' markers say it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MoveMarker {
	/// What moves: `<keyspace>#<chunk number>` (a chunk of every table of the keyspace),
	/// `<keyspace>#r<lo>..<hi>` (a hash slice), `<keyspace>#p<value>` (a pinned value),
	/// `<schema.table>#all` (a table distributed from one node).
	pub chunk: String,
	/// `lepis.node.name` of the node it leaves and of the node it joins.
	pub from: String,
	pub to: String,
	/// The catalog epoch the move's cutover writes.
	pub epoch: i64,
}

impl MoveMarker {
	pub fn new(
		c: &Catalog,
		chunk: String,
		from: NodeId,
		to: NodeId,
		epoch: i64,
	) -> Result<MoveMarker, OpError> {
		let name = |n: NodeId| {
			c.nodes
				.get(&n)
				.map(|x| x.name.clone())
				.ok_or_else(|| OpError::new(format!("{n} is not in the catalog")))
		};
		Ok(MoveMarker {
			chunk,
			from: name(from)?,
			to: name(to)?,
			epoch,
		})
	}

	pub fn content(&self) -> String {
		json!({"chunk": self.chunk, "from": self.from, "to": self.to, "epoch": self.epoch})
			.to_string()
	}
}

/// The prefix of the message a node's removal writes once no row is left on it.
pub const RETIRE_PREFIX: &str = "lepis.retire";

/// `lepis.marker`'s definition, also made at catalog setup (`catalog_jobs.sql`). `xid` is the
/// writing transaction's id (`pg_current_xact_id()`), the same transaction as the message, so a
/// reader matches it with the message's own (the low 32 bits are pgoutput's xid).
pub const MARKER_DDL: &str = "create table if not exists lepis.marker (prefix text not null, chunk text not null, \
epoch bigint not null, from_node text not null, to_node text not null, \
at timestamptz not null default now(), xid xid8 not null default pg_current_xact_id(), \
primary key (prefix, chunk, epoch, to_node, from_node))";

/// `lepis.origin`'s definition, also made at catalog setup.
pub const ORIGIN_DDL: &str = "create table if not exists lepis.origin (name text primary key, job bigint not null, \
at timestamptz not null default now())";

/// Lepis's two node-local tables for a change stream's reader, made if missing (they are made at
/// catalog setup, at `node.add`, and by the leader's reconcile on every node, so their absence
/// says a node is not Lepis's), owned by Lepis's login (or a superuser) with no grant but SELECT
/// (and usage on `lepis`) to `snout_pheme`: a table another role made first is taken over (owner
/// changed, which fails loudly if Lepis's login may not; every other grant revoked), and `snout_pheme`'s grants are put back whenever one is missing
/// (a physical move's settle makes schema `lepis` again). Marker rows older than 30 days go, and
/// origin rows as old whose subscription is gone. With them the event trigger that puts a shell's
/// chunks in a publication the moment the shell joins it (`chunk::mirror_trigger_sql`). Under
/// `NODE_TABLES_LOCK`, so a reconcile never meets a physical move's settle half done.
///
/// - `lepis.marker`: one row per message Lepis writes, in the message's own transaction, so a
///   reader tells a marker Lepis wrote from one anybody could (`pg_logical_emit_message` is
///   PUBLIC).
/// - `lepis.origin`: the origin of each move subscription (`pg_<oid>`) and its job, written
///   before the subscription is enabled and kept after it is dropped, so a reader knows every row
///   applied under it was Lepis's.
pub fn node_tables_sql() -> String {
	format!(
		"{NODE_TABLES_LOCK}; do $lepis_marker$ declare t text; g record; pheme oid; begin \
	if to_regnamespace('lepis') is null then create schema lepis; end if; \
	if to_regclass('lepis.marker') is null then {MARKER_DDL}; end if; \
	if to_regclass('lepis.origin') is null then {ORIGIN_DDL}; end if; \
	if not exists (select from pg_attribute where attrelid = 'lepis.marker'::regclass \
		and attname = 'xid' and not attisdropped) then \
		alter table lepis.marker add column xid xid8 not null default pg_current_xact_id(); \
	end if; \
	select oid into pheme from pg_roles where rolname = 'snout_pheme'; \
	foreach t in array array['lepis.marker', 'lepis.origin'] loop \
		if exists (select from pg_class c join pg_roles r on r.oid = c.relowner \
			where c.oid = t::regclass and r.rolname <> current_user and not r.rolsuper) then \
			execute format('alter table %s owner to %I', t, current_user); \
		end if; \
		for g in select a.grantee, a.privilege_type from pg_class c, aclexplode(c.relacl) a \
			where c.oid = t::regclass and a.grantee <> c.relowner \
				and not (a.grantee = pheme and a.privilege_type = 'SELECT') loop \
			execute format('revoke %s on %s from %s', g.privilege_type, t, \
				case when g.grantee = 0 then 'public' else quote_ident(pg_get_userbyid(g.grantee)) end); \
		end loop; \
	end loop; \
	if pheme is not null and not (has_schema_privilege(pheme, 'lepis', 'usage') \
		and has_table_privilege(pheme, 'lepis.marker', 'select') \
		and has_table_privilege(pheme, 'lepis.origin', 'select')) then \
		grant usage on schema lepis to snout_pheme; \
		grant select on lepis.marker, lepis.origin to snout_pheme; \
	end if; \
end $lepis_marker$; \
{mirror}; \
delete from lepis.marker where at < now() - interval '30 days'; \
delete from lepis.origin o where o.at < now() - interval '30 days' \
	and not exists (select from pg_subscription s where 'pg_' || s.oid = o.name)",
		mirror = crate::chunk::mirror_trigger_sql(),
	)
}

/// Taken by whatever makes or remakes schema `lepis` on a node, for its transaction.
pub const NODE_TABLES_LOCK: &str = "select pg_advisory_xact_lock(hashtext('lepis.node_tables'))";

/// Clears both tables on a node joining a cluster (`node.add`): rows a cluster it was in before
/// left would vouch for that cluster's markers and origins.
pub const CLEAR_NODE_TABLES_SQL: &str = "drop table if exists lepis.marker, lepis.origin";

/// Whether a move marker of `epoch` is already on a node (a try given up after its markers, in
/// this job or one cancelled before it): its cutover moves the epoch first.
fn marked_sql(epoch: i64) -> String {
	format!(
		"{}; select count(*)::text from lepis.marker where prefix = {} and epoch = {epoch}",
		node_tables_sql(),
		quote_literal(MARKER_PREFIX)
	)
}

async fn marked_on(pg: &mut Pg, epoch: i64) -> Result<bool, OpError> {
	Ok(pg
		.simple(&marked_sql(epoch))
		.await?
		.last()
		.and_then(|r| r.first().cloned().flatten())
		.is_some_and(|n| n != "0"))
}

/// Run on the target after `create subscription ... enabled = false`: the subscription's origin
/// in `lepis.origin`, then the subscription enabled, in one transaction, so the row is there
/// before anything is applied under that origin. Run again on a resumed step (the row stays,
/// enabling is idempotent).
pub fn enable_subscription_sql(name: &str, job: i64) -> String {
	format!(
		"{}; insert into lepis.origin (name, job) select 'pg_' || oid, {job} \
		from pg_subscription where subname = {} on conflict (name) do nothing; \
		alter subscription {} enable",
		node_tables_sql(),
		quote_literal(name),
		quote_ident(name)
	)
}

/// One `lepis.marker` row per message, written with it.
fn marker_rows_sql(rows: &[(&str, &str, i64, &str, &str)]) -> String {
	let values: Vec<String> = rows
		.iter()
		.map(|(prefix, chunk, epoch, from, to)| {
			format!(
				"({}, {}, {epoch}, {}, {})",
				quote_literal(prefix),
				quote_literal(chunk),
				quote_literal(from),
				quote_literal(to)
			)
		})
		.collect();
	format!(
		"{}; insert into lepis.marker (prefix, chunk, epoch, from_node, to_node) values {} on conflict do nothing",
		node_tables_sql(),
		values.join(", ")
	)
}

/// The markers as one simple query, so one transaction: their `lepis.marker` rows, then one
/// message each.
pub fn markers_sql(markers: &[MoveMarker]) -> String {
	let contents: Vec<String> = markers
		.iter()
		.map(|m| quote_literal(&m.content()))
		.collect();
	let rows: Vec<(&str, &str, i64, &str, &str)> = markers
		.iter()
		.map(|m| {
			(
				MARKER_PREFIX,
				m.chunk.as_str(),
				m.epoch,
				m.from.as_str(),
				m.to.as_str(),
			)
		})
		.collect();
	format!(
		"{}; select count(pg_catalog.pg_logical_emit_message(true, {}, m)) from unnest(array[{}]::text[]) m",
		marker_rows_sql(&rows),
		quote_literal(MARKER_PREFIX),
		contents.join(", ")
	)
}

/// A node's retire message with its `lepis.marker` row (prefix `lepis.retire`, chunk empty, the
/// node as `from_node`, `to_node` empty, the catalog epoch), in one transaction; its position.
pub fn retire_sql(name: &str, epoch: i64) -> String {
	format!(
		"{}; select pg_catalog.pg_logical_emit_message(true, {}, {})::text",
		marker_rows_sql(&[(RETIRE_PREFIX, "", epoch, name, "")]),
		quote_literal(RETIRE_PREFIX),
		quote_literal(&json!({"node": name}).to_string())
	)
}

async fn retire(pg: &mut Pg, name: &str, epoch: i64) -> Result<String, OpError> {
	if pg.is_own() {
		return Err(OpError::new(format!(
			"{}: the retire message was to be written under the lepis origin",
			pg.label
		)));
	}
	pg.simple(&retire_sql(name, epoch))
		.await?
		.last()
		.and_then(|r| r.first().cloned().flatten())
		.ok_or_else(|| OpError::new("no position for the retire message"))
}

/// Writes `markers` on `pg`'s node in a transaction of their own. Refused on a session under the
/// `lepis` origin, where a reader would drop them with the transaction.
pub async fn emit_markers(pg: &mut Pg, markers: &[MoveMarker]) -> Result<(), OpError> {
	if markers.is_empty() {
		return Ok(());
	}
	if pg.is_own() {
		return Err(OpError::new(format!(
			"{}: a chunk-move marker was to be written under the lepis origin, where a change stream would drop it",
			pg.label
		)));
	}
	pg.simple(&markers_sql(markers)).await?;
	Ok(())
}

/// What a transfer from `source` gives each of `targets` between two catalogs, one marker each:
/// every hash slice of a keyspace whose owner goes from `source` to a target, every pinned value
/// that does, and every table of `tables` that becomes sharded (its rows leave `source` for each
/// target). A slice holding pinned values is one marker for all of it; pins inside it stay.
pub fn slice_markers(
	before: &Catalog,
	after: &Catalog,
	source: NodeId,
	targets: &[NodeId],
	tables: &[RelationName],
	epoch: i64,
) -> Result<Vec<MoveMarker>, OpError> {
	let mut out = Vec::new();
	let mut names: Vec<&String> = before.keyspaces.keys().collect();
	names.sort();
	for name in names {
		let (Some(b), Some(a)) = (before.keyspaces.get(name), after.keyspaces.get(name)) else {
			continue;
		};
		let mut starts: Vec<i64> = b.ranges.iter().chain(&a.ranges).map(|r| r.lo).collect();
		starts.sort_unstable();
		starts.dedup();
		let mut open: Option<(i64, i64, NodeId)> = None;
		let push = |s: (i64, i64, NodeId), out: &mut Vec<MoveMarker>| -> Result<(), OpError> {
			out.push(MoveMarker::new(
				before,
				format!("{name}#r{}..{}", s.0, s.1),
				source,
				s.2,
				epoch,
			)?);
			Ok(())
		};
		for (i, &lo) in starts.iter().enumerate() {
			let hi = starts.get(i + 1).map_or(i64::MAX, |n| n - 1);
			let (from, to) = (b.owner_of_hash(lo), a.owner_of_hash(lo));
			let moving = from == source && to != source && targets.contains(&to);
			open = match (open, moving) {
				(Some(o), true) if o.2 == to => Some((o.0, hi, to)),
				(o, m) => {
					if let Some(o) = o {
						push(o, &mut out)?;
					}
					m.then_some((lo, hi, to))
				}
			};
		}
		if let Some(o) = open {
			push(o, &mut out)?;
		}
		let mut values: Vec<&String> = b.pins.keys().chain(a.pins.keys()).collect();
		values.sort();
		values.dedup();
		for v in values {
			let owner = |c: &Catalog| c.owner(name, v).map_err(|e| OpError::new(e.to_string()));
			let (from, to) = (owner(before)?, owner(after)?);
			if from == source && to != source && targets.contains(&to) {
				out.push(MoveMarker::new(
					before,
					format!("{name}#p{v}"),
					source,
					to,
					epoch,
				)?);
			}
		}
	}
	for rel in tables {
		let sharded =
			|c: &Catalog| matches!(c.relations.get(rel), Some(RelationKind::Sharded { .. }));
		if sharded(after) && !sharded(before) {
			for &to in targets {
				out.push(MoveMarker::new(
					before,
					format!("{rel}#all"),
					source,
					to,
					epoch,
				)?);
			}
		}
	}
	Ok(out)
}

/// A cutover's markers, written just before its catalog write: on `source` while its writes to
/// what moves are stopped, on each target before anything routes there, each on a session with
/// no origin. `before` is what that write will start from and `after` it with `change` applied;
/// the markers carry the epoch the write commits (it refuses unless the epoch is still
/// `before`'s, and bumps it by one). A try given up after its markers leaves them behind, which a
/// reader passes by; the next try moves the epoch first (`marked_epoch` in the step), so no two
/// tries share one. Nothing when the catalog does not change.
#[allow(clippy::too_many_arguments)]
pub async fn mark_cutover(
	cx: &mut StepCtx,
	h: &mut Pg,
	before: &mut Catalog,
	after: &mut Catalog,
	change: &Change,
	plan: impl Fn(&Catalog, &Catalog, i64) -> Result<Vec<MoveMarker>, OpError>,
	source: (NodeId, &mut Pg),
	targets: Vec<(NodeId, &mut Pg)>,
) -> Result<(), OpError> {
	if same(before, after) {
		return Ok(());
	}
	let (s, src) = source;
	let mut targets = targets;
	// The epoch this cutover commits must carry no earlier try's markers, this step's
	// (`marked_epoch`) or any job's (rows on the nodes): moved past until it carries none.
	let mut clear = false;
	for _ in 0..5 {
		let next = before.epoch + 1;
		let mut taken = cx.get("marked_epoch").and_then(Value::as_i64) == Some(next)
			|| marked_on(src, next).await?;
		for (_, pg) in targets.iter_mut() {
			taken = taken || marked_on(pg, next).await?;
		}
		if !taken {
			clear = true;
			break;
		}
		h.simple("select lepis.bump()").await?;
		*before = load_catalog(h).await?;
		*after = before.clone();
		change.apply(after)?;
	}
	// Never markers at an epoch that carries others: the try is given up, and tried again.
	if !clear {
		return Err(OpError::new(format!(
			"epoch {} still carries move markers after five bumps",
			before.epoch + 1
		)));
	}
	let epoch = before.epoch + 1;
	let markers = plan(before, after, epoch)?;
	if markers.is_empty() {
		return Ok(());
	}
	cx.save(h, json!({"marked_epoch": epoch})).await?;
	let name = |n: NodeId| {
		before
			.nodes
			.get(&n)
			.map(|x| x.name.clone())
			.unwrap_or_default()
	};
	let of = |n: NodeId, side: fn(&MoveMarker) -> &String| -> Vec<MoveMarker> {
		let me = name(n);
		markers.iter().filter(|m| *side(m) == me).cloned().collect()
	};
	emit_markers(src, &of(s, |m| &m.from)).await?;
	for (n, pg) in targets {
		emit_markers(pg, &of(n, |m| &m.to)).await?;
	}
	Ok(())
}

/// The logical slots of a change stream: one per node, each confirmed past a node's retire before it goes.
const CDC_SLOTS: &str = "slot_type = 'logical' and slot_name like 'cdc\\_%'";

/// The nodes `change` removes (their state becomes `removed`).
pub fn removed_by(before: &Catalog, change: &Change) -> Result<Vec<NodeId>, OpError> {
	let mut after = before.clone();
	change.apply(&mut after)?;
	Ok(after
		.nodes
		.values()
		.filter(|n| {
			n.state == NodeState::Removed
				&& before
					.nodes
					.get(&n.id)
					.is_some_and(|b| b.state != NodeState::Removed)
		})
		.map(|n| n.id)
		.collect())
}

/// Waits, with no time limit, until every `cdc_*` slot on `node` has confirmed a position taken
/// once no row is left on it: a transactional `lepis.retire` message, written the first time and
/// kept in the step's detail (`retire_lsn_<id>`, kept whenever the node has such a slot, so the
/// slots are dropped with it), so a reader that confirmed it has every change the node ever sent.
/// Meanwhile the step's detail says which slot holds the removal and where it is, and the step is
/// parked (`steps::parked`): the runner goes on with other jobs and comes back. A node that cannot
/// be reached waits too (its slots cannot be read). Returns at once when it has no such slot.
/// Lepis never drops a slot to let a removal go ahead.
pub async fn wait_streams(
	cx: &mut StepCtx,
	h: &mut Pg,
	c: &Catalog,
	node: NodeId,
) -> Result<(), OpError> {
	let key = format!("retire_lsn_{}", node.0);
	let name = c
		.nodes
		.get(&node)
		.map(|n| n.name.clone())
		.unwrap_or_else(|| node.to_string());
	if cx.cancelling(h).await? {
		return Err(cancelled());
	}
	let said = cx
		.get("waiting_for_streams")
		.and_then(Value::as_str)
		.unwrap_or_default()
		.to_string();
	let words = match stream_hold(cx, c, node, &name, &key).await {
		Ok(hold) => {
			if let Some(lsn) = &hold.lsn
				&& cx.get(&key).and_then(Value::as_str) != Some(lsn.as_str())
			{
				cx.save(h, json!({ key.as_str(): lsn })).await?;
			}
			match hold.words {
				Some(w) => w,
				None => {
					if !said.is_empty() {
						cx.save(h, json!({"waiting_for_streams": null})).await?;
					}
					return Ok(());
				}
			}
		}
		Err(e) => format!(
			"Waiting: {name} cannot be reached to read its change stream slots ({e}); it is removed only once each has confirmed its last change."
		),
	};
	if words != said {
		tracing::info!(job = cx.job, step = cx.n, "{words}");
		cx.save(h, json!({"waiting_for_streams": words})).await?;
	}
	Err(super::steps::parked(words))
}

/// What holds a node's removal: its retire position (None when it has no `cdc_*` slot), and the
/// words while a slot has not confirmed it.
struct StreamHold {
	lsn: Option<String>,
	words: Option<String>,
}

/// What holds a removal whose node answers in recovery: nothing for a joining copy, else a wait.
fn in_recovery_hold(c: &Catalog, node: NodeId, name: &str) -> StreamHold {
	let joining = c
		.nodes
		.get(&node)
		.is_some_and(|n| n.state == NodeState::Joining);
	StreamHold {
		lsn: None,
		words: (!joining).then(|| {
			format!(
				"Waiting: {name} answers in recovery at its address, a standby there; its change streams are read once its primary answers (a readdress or failover)."
			)
		}),
	}
}

async fn stream_hold(
	cx: &StepCtx,
	c: &Catalog,
	node: NodeId,
	name: &str,
	key: &str,
) -> Result<StreamHold, OpError> {
	let mut pg = connect_node(&cx.app, c, node).await?;
	let r = async {
		// A joining copy in recovery writes no WAL of its own and has no reader: nothing to wait
		// for. Any other node answering in recovery is a standby at its address (a failover not yet
		// readdressed): its streams are read once its primary answers there.
		if in_recovery(&mut pg).await? {
			return Ok(in_recovery_hold(c, node, name));
		}
		let any = pg
			.value(&format!("select count(*)::text from pg_replication_slots where {CDC_SLOTS}"), &[])
			.await?;
		if any.as_deref() == Some("0") {
			return Ok(StreamHold {
				lsn: None,
				words: None,
			});
		}
		let lsn = match cx.get(key).and_then(Value::as_str) {
			Some(l) => l.to_string(),
			// A session with no origin: the message must reach the readers.
			None => retire(&mut pg, name, c.epoch).await?,
		};
		let behind = pg
			.query(
				&format!(
					"select slot_name::text, coalesce(confirmed_flush_lsn::text, 'nothing'), invalidation_reason 					from pg_replication_slots where {CDC_SLOTS} 					and (confirmed_flush_lsn is null or confirmed_flush_lsn < $1::pg_lsn) order by slot_name"
				),
				&[&lsn],
			)
			.await?;
		if behind.is_empty() {
			return Ok(StreamHold {
				lsn: Some(lsn),
				words: None,
			});
		}
		let slots: Vec<String> = behind
			.iter()
			.map(|r| {
				let get = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
				match r.get(2).cloned().flatten() {
					Some(why) => format!(
						"{} (at {}, invalidated: {why}; only a person can drop it)",
						get(0),
						get(1)
					),
					None => format!("{} (at {})", get(0), get(1)),
				}
			})
			.collect();
		let words = format!(
			"Waiting: {name} is removed only once every change stream on it has confirmed its last change ({lsn}); not yet: {}. It goes on by itself once they have.",
			slots.join(", ")
		);
		Ok(StreamHold {
			lsn: Some(lsn),
			words: Some(words),
		})
	}
	.await;
	pg.close().await;
	r
}

/// After the removal: drops `node`'s `cdc_*` slots that confirmed its retire position (a
/// reader still attached is ended first). One that did not is left, and named; with no retire
/// position (the node had no such slot while it was waited on), none is dropped: every one there
/// now is left, and named.
pub async fn drop_stream_slots(
	cx: &mut StepCtx,
	h: &mut Pg,
	c: &Catalog,
	node: NodeId,
) -> Result<(), OpError> {
	let key = format!("retire_lsn_{}", node.0);
	// No retire position: nothing confirmed one, so nothing is dropped (`ffffffff/ffffffff`).
	let lsn = cx
		.get(&key)
		.and_then(Value::as_str)
		.unwrap_or("FFFFFFFF/FFFFFFFF")
		.to_string();
	let mut pg = match connect_node(&cx.app, c, node).await {
		Ok(pg) => pg,
		Err(e) => {
			return cx
				.save(h, json!({ format!("slots_left_{}", node.0): format!("not dropped, the node cannot be reached: {e}") }))
				.await;
		}
	};
	let done = pg
		.query(
			&format!("select slot_name::text, confirmed_flush_lsn::text from pg_replication_slots where {CDC_SLOTS} and confirmed_flush_lsn >= $1::pg_lsn"),
			&[&lsn],
		)
		.await?;
	let mut dropped = Vec::new();
	// Where each confirmed when it was chosen, kept with the job: the proof it was past the retire position.
	let mut confirmed = serde_json::Map::new();
	for r in done {
		let slot = r.first().cloned().flatten().unwrap_or_default();
		confirmed.insert(
			slot.clone(),
			json!(r.get(1).cloned().flatten().unwrap_or_default()),
		);
		let mut last = None;
		for _ in 0..20 {
			pg.query(
				"select pg_terminate_backend(active_pid) from pg_replication_slots where slot_name = $1 and active_pid is not null",
				&[&slot],
			)
			.await?;
			match pg
				.query("select pg_drop_replication_slot($1)", &[&slot])
				.await
			{
				Ok(_) => {
					last = None;
					break;
				}
				Err(e) if e.is("55006") => last = Some(e),
				Err(e) => return Err(e),
			}
			tokio::time::sleep(Duration::from_millis(250)).await;
		}
		if let Some(e) = last {
			return Err(e);
		}
		dropped.push(slot);
	}
	let left = pg
		.value(
			&format!(
				"select string_agg(slot_name::text, ', ') from pg_replication_slots where {CDC_SLOTS}"
			),
			&[],
		)
		.await?;
	pg.close().await;
	cx.save(
		h,
		json!({
			format!("slots_dropped_{}", node.0): dropped,
			format!("slots_confirmed_{}", node.0): confirmed,
			format!("slots_left_{}", node.0): left
		}),
	)
	.await
}

/// The steps a hold stops: they move rows between nodes or drop chunk tables (`Step::kind`).
pub const HELD_KINDS: [&str; 4] = ["transfer", "dechunk", "dissolve", "cleanup"];

/// Whether `step` waits on a hold before it starts.
pub fn held_kind(step: &super::spec::Step) -> bool {
	HELD_KINDS.contains(&step.kind())
}

/// The statement that lets a step of `HELD_KINDS` start unless a hold is there, in one transaction
/// that locks `lepis.hold` against writers (SHARE): a holder's row committed before is seen, and
/// one written after finds the step started (`started_at`), which `lepis.moving()` reads. A step
/// left waiting is marked `held`, and `lepis.moving()` leaves its job out, so a holder waiting for
/// it to be false never waits on a job that waits on the hold. Returns the hold's words, or
/// nothing when the step may start. The lock waits `ADMIT_LOCK_TIMEOUT` at most (a holder's open
/// transaction), and the step is then left waiting as if held; a hold lasts at most an hour from
/// its last write (`lepis.hold_cap`).
pub fn admit_sql(job: i64, step: i32) -> String {
	format!(
		"begin; set local lock_timeout = '{ADMIT_LOCK_TIMEOUT}'; lock table lepis.hold in share mode; \
		with held as (select string_agg(format('%s (%s) until %s', holder, reason, \
			to_char(expires_at at time zone 'UTC', 'YYYY-MM-DD HH24:MI:SS \"UTC\"')), '; ' order by holder) as who \
			from lepis.hold where expires_at > now()) \
		update lepis.job_step set \
			started_at = case when held.who is null then coalesce(started_at, now()) else started_at end, \
			detail = case when held.who is null then detail - 'held' \
			else detail || jsonb_build_object('held', 'Waiting: moves are held by ' || held.who || '. It starts once the hold is gone.') end \
		from held where job_id = {job} and n = {step} returning held.who; commit"
	)
}

/// How long admission waits for `lepis.hold`'s lock.
pub const ADMIT_LOCK_TIMEOUT: &str = "5s";

/// Whether the transfer step may start: `Ok(None)` when it may (and is marked started), else
/// the words of the hold it waits on, kept in the step's detail as `held`.
pub async fn admit(h: &mut Pg, job: i64, step: i32) -> Result<Option<String>, OpError> {
	match h.simple(&admit_sql(job, step)).await {
		Ok(rows) => Ok(rows
			.first()
			.and_then(|r| r.first().cloned().flatten())
			.map(|who| format!("moves are held by {who}"))),
		Err(e) => {
			let _ = h.simple("rollback").await;
			// A writer of lepis.hold kept its lock: asked again at the next turn.
			if e.is("55P03") {
				return Ok(Some(format!(
					"lepis.hold is locked by a writer for over {ADMIT_LOCK_TIMEOUT}"
				)));
			}
			Err(e)
		}
	}
}

/// What `node` still owns in `c`, or None: a range or a pin of a keyspace.
pub fn owned(c: &Catalog, node: NodeId) -> Option<String> {
	let mut names: Vec<&String> = c.keyspaces.keys().collect();
	names.sort();
	names.into_iter().find_map(|name| {
		let k = &c.keyspaces[name];
		(k.ranges.iter().any(|r| r.node == node) || k.pins.values().any(|n| *n == node))
			.then(|| format!("{node} still owns rows of keyspace {name}"))
	})
}

/// The nodes a `node.remove` job not finished names (`lepis.job`), so nothing moves onto them.
pub async fn being_removed(h: &mut Pg, c: &Catalog) -> Result<Vec<NodeId>, OpError> {
	let rows = h
		.simple(
			"select args::text from lepis.job where op = 'node.remove' \
			and state in ('pending', 'running', 'cancelling')",
		)
		.await?;
	let mut out = Vec::new();
	for r in rows {
		let args: Value = r
			.first()
			.cloned()
			.flatten()
			.and_then(|t| serde_json::from_str(&t).ok())
			.unwrap_or(Value::Null);
		if let Ok(super::spec::Op::NodeRemove { node }) = super::spec::Op::from_json(&args)
			&& let Ok(id) = node.resolve(c)
		{
			out.push(id);
		}
	}
	Ok(out)
}

/// A move onto a node that is draining, removed, or named by a `node.remove` not finished is
/// refused (`plan` and the transfer step before it starts).
pub async fn refuse_removing_targets(
	h: &mut Pg,
	c: &Catalog,
	targets: &[NodeId],
) -> Result<(), OpError> {
	let removing = being_removed(h, c).await?;
	for t in targets {
		let Some(n) = c.nodes.get(t) else {
			continue;
		};
		if matches!(n.state, NodeState::Draining | NodeState::Removed) || removing.contains(t) {
			return Err(OpError::refused(
				super::Kind::NodeUnsuitable,
				format!(
					"{} is {}; nothing moves onto a node that is leaving",
					n.name,
					if removing.contains(t) {
						"being removed"
					} else {
						super::state_name(n.state)
					}
				),
			));
		}
	}
	Ok(())
}

/// How often the leader puts every node's chunks in their shells' publications and makes its
/// stream tables (`reconcile`).
pub const RECONCILE_EVERY: Duration = Duration::from_secs(300);

/// On every node of the cluster that is not removed and not in recovery: `node_tables_sql`, then
/// `chunk::mirror_all_sql` for each chunked table there, so a publication that gained a shell
/// outside Lepis's DDL path, or a node set up before these tables, is put right. A node that
/// fails is logged and the rest go on. Returns how many nodes were done.
pub async fn reconcile(app: &std::sync::Arc<crate::server::App>, h: &mut Pg) -> usize {
	let c = match load_catalog(h).await {
		Ok(c) => c,
		Err(e) => {
			tracing::warn!("reconcile: {e}");
			return 0;
		}
	};
	let mut tables: Vec<&RelationName> = c.chunked.iter().collect();
	tables.sort_by_key(|t| t.to_string());
	let mut done = 0;
	for n in c.nodes.values().filter(|n| n.state != NodeState::Removed) {
		let r = async {
			let mut pg = connect_node(app, &c, n.id).await?;
			let r = async {
				if in_recovery(&mut pg).await? {
					return Ok(false);
				}
				// Each in a transaction of its own: NODE_TABLES_LOCK is held only while the
				// tables are made, and one table's publications never wait on another's.
				pg.simple(&node_tables_sql()).await?;
				let mut left = Vec::new();
				for t in &tables {
					pg.simple(&crate::chunk::mirror_all_sql(t)).await?;
					pg.simple(&crate::chunk::inherited_all_sql(t)).await?;
					left.extend(pg.simple(&crate::chunk::left_behind_sql(t)).await?);
				}
				note_left_behind(h, n, &left).await?;
				Ok::<bool, OpError>(true)
			}
			.await;
			pg.close().await;
			r
		}
		.await;
		match r {
			Ok(true) => done += 1,
			Ok(false) => {}
			Err(e) => tracing::warn!(node = %n.name, "reconcile: {e}"),
		}
	}
	done
}

/// Notes on the home (`lepis.chunk_left`, which the status lists) what an old schema change left in a
/// node's chunk tables (`chunk::left_behind_sql`), and logs what is new; what is gone is taken off.
async fn note_left_behind(
	h: &mut Pg,
	n: &crate::catalog::Node,
	left: &[Vec<Option<String>>],
) -> Result<(), OpError> {
	let cell = |r: &[Option<String>], i: usize| {
		quote_literal(r.get(i).and_then(Option::as_deref).unwrap_or_default())
	};
	let values: Vec<String> = left
		.iter()
		.map(|r| {
			let c: Vec<String> = (0..4).map(|i| cell(r, i)).collect();
			format!("({})", c.join(", "))
		})
		.collect();
	let there = h
		.value("select to_regclass('lepis.chunk_left') is not null", &[])
		.await?;
	if values.is_empty() {
		if there.as_deref() == Some("t") {
			h.simple(&format!(
				"delete from lepis.chunk_left where node_id = {}",
				n.id.0
			))
			.await?;
		}
		return Ok(());
	}
	let new = h
		.simple(&format!(
			"create table if not exists lepis.chunk_left (node_id int not null, chunk text not null, what text not null, command text not null, of_table text not null, \
				since timestamptz not null default now(), primary key (node_id, chunk, what)); \
			delete from lepis.chunk_left where node_id = {id} and (chunk, what, command, of_table) not in (values {v}); \
			insert into lepis.chunk_left (node_id, chunk, what, command, of_table) select {id}, * from (values {v}) x (chunk, what, command, of_table) \
				on conflict do nothing returning chunk, what, command",
			id = n.id.0,
			v = values.join(", ")
		))
		.await?;
	for r in new {
		let cell = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
		tracing::warn!(
			node = %n.name,
			chunk = cell(0),
			"a chunk table still has what its table no longer has, from a schema change before this version: {}. To take it away, run on that server: {}",
			cell(1),
			cell(2)
		);
	}
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_marker_is_the_json_the_reader_parses() {
		let m = MoveMarker {
			chunk: "orders#7".into(),
			from: "n1".into(),
			to: "n2".into(),
			epoch: 42,
		};
		let v: serde_json::Value = serde_json::from_str(&m.content()).unwrap();
		assert_eq!(
			v,
			json!({"chunk": "orders#7", "from": "n1", "to": "n2", "epoch": 42})
		);
		let s = markers_sql(&[m.clone(), m]);
		assert!(
			s.contains("; select count(pg_catalog.pg_logical_emit_message(true, 'lepis.move', m))"),
			"{s}"
		);
		assert_eq!(s.matches("\"chunk\"").count(), 2, "{s}");
		// Each message's row, in the same simple query (one transaction), before the messages.
		assert!(
			s.contains("insert into lepis.marker (prefix, chunk, epoch, from_node, to_node) values ('lepis.move', 'orders#7', 42, 'n1', 'n2'), ('lepis.move', 'orders#7', 42, 'n1', 'n2') on conflict do nothing"),
			"{s}"
		);
		assert!(s.find("insert into lepis.marker") < s.find("pg_logical_emit_message"));
		assert!(s.starts_with(&node_tables_sql()), "{s}");
		let e = enable_subscription_sql("lepis_j7_s1_n2", 7);
		let insert = e.find("insert into lepis.origin (name, job) select 'pg_' || oid, 7 from pg_subscription where subname = 'lepis_j7_s1_n2' on conflict (name) do nothing").expect(&e);
		assert!(
			e.ends_with("alter subscription \"lepis_j7_s1_n2\" enable"),
			"{e}"
		);
		assert!(e.starts_with(&node_tables_sql()), "{e}");
		assert!(
			insert < e.find("alter subscription").unwrap(),
			"the row before the enable"
		);
		let r = retire_sql("n3", 9);
		assert!(
			r.contains("values ('lepis.retire', '', 9, 'n3', '')"),
			"{r}"
		);
		assert!(
			r.ends_with("pg_logical_emit_message(true, 'lepis.retire', '{\"node\":\"n3\"}')::text"),
			"{r}"
		);
	}

	#[test]
	fn a_range_move_marks_each_slice_and_pin_that_leaves_the_source() {
		use crate::ops::tests::cat;
		let before = cat(3, 3);
		let r = before.keyspaces["k"].ranges[0];
		assert_eq!(r.node, NodeId(1));
		let mut after = before.clone();
		Change::Many(vec![
			Change::Split {
				keyspace: "k".into(),
				lo: r.lo,
				at: r.lo + 100,
			},
			Change::RangeOwner {
				keyspace: "k".into(),
				lo: r.lo,
				hi: r.lo + 99,
				to: NodeId(2),
			},
			Change::Pin {
				keyspace: "k".into(),
				value: "42".into(),
				node: NodeId(3),
			},
		])
		.apply(&mut after)
		.unwrap();
		let from_n1 = before.owner("k", "42").unwrap() == NodeId(1);
		let m = slice_markers(&before, &after, NodeId(1), &[NodeId(2), NodeId(3)], &[], 8).unwrap();
		assert_eq!(m[0].chunk, format!("k#r{}..{}", r.lo, r.lo + 99));
		assert_eq!(
			(m[0].from.as_str(), m[0].to.as_str(), m[0].epoch),
			("n1", "n2", 8)
		);
		assert_eq!(m.len(), if from_n1 { 2 } else { 1 }, "{m:?}");
		if from_n1 {
			assert_eq!((m[1].chunk.as_str(), m[1].to.as_str()), ("k#p42", "n3"));
		}
		// Nothing leaves another node, and nothing moves when the catalog does not.
		assert!(
			slice_markers(&before, &after, NodeId(3), &[NodeId(2)], &[], 8)
				.unwrap()
				.is_empty()
		);
		assert!(
			slice_markers(&before, &before, NodeId(1), &[NodeId(2)], &[], 8)
				.unwrap()
				.is_empty()
		);
	}

	#[test]
	fn a_table_distributed_from_the_source_is_marked_per_target() {
		use crate::ops::tests::cat;
		let before = cat(2, 2);
		let rel = crate::ops::relation_name("app.t").unwrap();
		let mut after = before.clone();
		after.relations.insert(
			rel.clone(),
			RelationKind::Sharded {
				keyspace: "k".into(),
				key_column: "id".into(),
			},
		);
		let m = slice_markers(&before, &after, NodeId(1), &[NodeId(2)], &[rel], 3).unwrap();
		assert_eq!(m.len(), 1);
		assert_eq!((m[0].chunk.as_str(), m[0].to.as_str()), ("app.t#all", "n2"));
	}

	#[test]
	fn a_removal_names_the_nodes_it_removes() {
		use crate::ops::tests::cat;
		let mut c = cat(3, 3);
		let remove = |n: i32| Change::NodeState {
			node: NodeId(n),
			state: NodeState::Removed,
		};
		assert_eq!(removed_by(&c, &remove(3)).unwrap(), vec![NodeId(3)]);
		assert!(removed_by(&c, &Change::None).unwrap().is_empty());
		c.nodes.get_mut(&NodeId(3)).unwrap().state = NodeState::Removed;
		assert!(removed_by(&c, &remove(3)).unwrap().is_empty());
	}

	#[test]
	fn admission_locks_the_hold_and_reads_only_unexpired_rows() {
		let s = admit_sql(3, 1);
		assert!(s.contains("lock table lepis.hold in share mode"), "{s}");
		assert!(
			s.contains("set local lock_timeout = '5s'; lock table"),
			"the lock waits a while only: {s}"
		);
		assert!(s.contains("expires_at > now()"), "{s}");
		assert!(s.contains("job_id = 3 and n = 1"), "{s}");
		assert!(s.contains("coalesce(started_at, now())"), "{s}");
		// Every such step is admitted on its own, a job's later ones too; one left waiting says so.
		assert!(!s.contains("o.job_id"), "{s}");
		assert!(s.contains("jsonb_build_object('held'"), "{s}");
	}

	#[test]
	fn the_stream_tables_are_lepiss_alone_and_made_at_catalog_setup_too() {
		let t = node_tables_sql();
		// The marker row carries its transaction's id, the message's own.
		assert!(
			MARKER_DDL.contains("xid xid8 not null default pg_current_xact_id()"),
			"{MARKER_DDL}"
		);
		assert!(
			t.contains("alter table lepis.marker add column xid xid8"),
			"{t}"
		);
		// The home makes both at catalog setup, with the same definitions.
		assert!(crate::ops::JOBS_SQL.contains(MARKER_DDL));
		assert!(crate::ops::JOBS_SQL.contains(ORIGIN_DDL));
		// Taken over when another role made it; every grant but snout_pheme's SELECT revoked.
		assert!(t.contains("alter table %s owner to %I"), "{t}");
		assert!(
			t.contains("not (a.grantee = pheme and a.privilege_type = 'SELECT')"),
			"{t}"
		);
		// snout_pheme's usage on the schema is put back too (a settle makes the schema again).
		assert!(
			t.contains("not (has_schema_privilege(pheme, 'lepis', 'usage')"),
			"{t}"
		);
		assert!(
			t.contains("grant usage on schema lepis to snout_pheme"),
			"{t}"
		);
		assert!(
			t.contains("grant select on lepis.marker, lepis.origin to snout_pheme"),
			"{t}"
		);
		// Markers go at 30 days; origins at 30 days once their subscription is gone.
		assert!(
			t.contains("delete from lepis.marker where at < now() - interval '30 days'"),
			"{t}"
		);
		assert!(t.contains("delete from lepis.origin o where o.at < now() - interval '30 days' and not exists (select from pg_subscription s where 'pg_' || s.oid = o.name)"), "{t}");
		// A cutover looks for an earlier try's markers at its epoch.
		assert!(
			marked_sql(12).ends_with("where prefix = 'lepis.move' and epoch = 12"),
			"{}",
			marked_sql(12)
		);
	}

	#[test]
	fn only_a_joining_copy_in_recovery_holds_nothing() {
		let mut c = crate::ops::tests::cat(3, 3);
		let hold = in_recovery_hold(&c, NodeId(2), "n2");
		assert!(hold.lsn.is_none());
		assert!(
			hold.words
				.as_deref()
				.is_some_and(|w| w.contains("in recovery")),
			"an active node answering in recovery is waited on"
		);
		c.nodes.get_mut(&NodeId(2)).unwrap().state = NodeState::Joining;
		let hold = in_recovery_hold(&c, NodeId(2), "n2");
		assert!(
			hold.lsn.is_none() && hold.words.is_none(),
			"a joining copy: nothing to wait for"
		);
	}

	#[test]
	fn a_node_owns_nothing_only_without_ranges_or_pins() {
		let mut c = crate::ops::tests::cat(3, 3);
		let r = c.keyspaces["k"].ranges[0];
		assert!(owned(&c, r.node).is_some());
		let nobody = NodeId(99);
		assert!(owned(&c, nobody).is_none());
		for r in c.keyspaces.get_mut("k").unwrap().ranges.iter_mut() {
			r.node = NodeId(1);
		}
		assert!(owned(&c, NodeId(2)).is_none());
		c.keyspaces
			.get_mut("k")
			.unwrap()
			.pins
			.insert("7".into(), NodeId(2));
		assert!(owned(&c, NodeId(2)).unwrap().contains("keyspace k"));
	}

	#[test]
	fn node_add_refuses_an_address_already_a_nodes() {
		use crate::ops::spec::NodeSpec;
		use crate::ops::steps::address_taken;
		let mut c = crate::ops::tests::cat(3, 3);
		let n2 = c.nodes[&NodeId(2)].clone();
		let at = |host: &str, port: u16, db: &str| {
			NodeSpec::from_json(
				&json!({"name": "n9", "host": host, "port": port, "dbname": db, "sslmode": "disable"}),
			)
			.unwrap()
		};
		let same = at(&n2.host, n2.port, &n2.dbname);
		assert_eq!(
			address_taken(&c, &same, None).unwrap().kind,
			Some(crate::ops::Kind::NodeNameTaken)
		);
		// A rerun of the insert of that node itself, another database, another port: not taken.
		assert!(address_taken(&c, &same, Some(NodeId(2))).is_none());
		assert!(address_taken(&c, &at(&n2.host, n2.port, "other"), None).is_none());
		assert!(address_taken(&c, &at(&n2.host, n2.port + 1, &n2.dbname), None).is_none());
		// A removed node's address is free.
		c.nodes.get_mut(&NodeId(2)).unwrap().state = NodeState::Removed;
		assert!(address_taken(&c, &same, None).is_none());
	}

	#[test]
	fn a_hold_stops_every_step_that_moves_rows_or_drops_chunks() {
		use crate::ops::relation_name;
		use crate::ops::spec::Step;
		let t = relation_name("app.t").unwrap();
		assert!(held_kind(&Step::Dechunk { table: t.clone() }));
		assert!(held_kind(&Step::Dissolve));
		assert!(held_kind(&Step::Cleanup {
			node: Some(NodeId(2))
		}));
		assert!(!held_kind(&Step::Fences {
			keyspace: "k".into()
		}));
		assert!(!held_kind(&Step::TableDrop {
			node: NodeId(2),
			table: t
		}));
		assert!(!held_kind(&Step::RestorePoint { name: "r".into() }));
	}
}
