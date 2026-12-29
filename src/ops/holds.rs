//! Whether a job's plan still holds. A plan is made when the job is asked for, and names the
//! server its rows come from; other jobs may run before it does. So the catalog as it is now is
//! put beside what the job's change makes of it: rows of a table may only be looked for on
//! another server than today if this very job brings them there.

use super::spec::TransferSpec;
use super::{Change, Kind, OpError};
use crate::catalog::{Catalog, Keyspace, NodeId, NodeState, RelationKind, RelationName};

/// Refuses a change (`before` with it applied is `after`) that would have rows looked for where
/// nobody brings them. `t` is the transfer that brings some; None for a change of the catalog alone.
pub fn check(before: &Catalog, after: &Catalog, t: Option<&TransferSpec>) -> Result<(), OpError> {
	let Some((rel, way)) = astray(before, after, t) else {
		return Ok(());
	};
	let table = rel.to_string();
	let name = |n: NodeId| after.nodes.get(&n).map_or("?", |x| x.name.as_str());
	// No fault and no alert: a plan that got old.
	tracing::info!(
		table,
		planned_from = t.map_or("", |t| name(t.source)),
		rows_on = way.map_or("", |w| name(w.0)),
		wanted_on = way.map_or("", |w| name(w.1)),
		"a job stops: another one came between its plan and now"
	);
	let copy = after.relations.get(&rel) == Some(&RelationKind::Reference);
	Err(OpError::refused(
		Kind::StaleEpoch,
		match (t, way) {
			(_, Some((_, to))) if copy => not_there_yet(&table, name(to)),
			(Some(t), _) if t.tables.contains(&rel) => moved_since(&table),
			(Some(_), _) => joined_since(&table),
			(None, _) => moved_since_job(&table),
		},
	))
}

fn serving(c: &Catalog) -> Vec<NodeId> {
	(c.nodes.values())
		.filter(|n| matches!(n.state, NodeState::Active | NodeState::Draining))
		.map(|n| n.id)
		.collect()
}

type Way = (NodeId, NodeId);

/// The first table, by name, with rows that `after` looks for on another server than `before`
/// without `t` bringing them from the one to the other; and from where to where, when that is to
/// be told.
fn astray(
	before: &Catalog,
	after: &Catalog,
	t: Option<&TransferSpec>,
) -> Option<(RelationName, Option<Way>)> {
	let mut tables: Vec<&RelationName> = before.relations.keys().collect();
	tables.extend(
		after
			.relations
			.keys()
			.filter(|r| !before.relations.contains_key(*r)),
	);
	tables.sort();
	tables.into_iter().find_map(|rel| {
		let Some(ways) = goes(before, after, rel) else {
			return Some((rel.clone(), None));
		};
		let everywhere = before.relations.get(rel) == Some(&RelationKind::Reference);
		let brings = |(from, to): &Way| {
			t.is_some_and(|t| {
				// A standby that its move promotes has all that its source has.
				let promoted = everywhere && !matches!(t.change, Change::NodeState { .. });
				t.targets.contains(to)
					&& (promoted || (t.source == *from && t.tables.contains(rel)))
			})
		};
		(ways.into_iter())
			.find(|way| way.0 != way.1 && !brings(way))
			.map(|way| (rel.clone(), Some(way)))
	})
}

/// From which server to which the rows of `rel` go. None: not to be told from the two catalogs.
fn goes(before: &Catalog, after: &Catalog, rel: &RelationName) -> Option<Vec<Way>> {
	use RelationKind::{Global, Reference, Sharded};
	let home = before.home()?.id;
	let from_home = |to: Vec<NodeId>| Some(to.into_iter().map(|n| (home, n)).collect());
	match (before.relations.get(rel), after.relations.get(rel)) {
		// Every server has all of it: right for the home alone too, never for pieces.
		(Some(Reference), None | Some(Global)) => Some(Vec::new()),
		(Some(Reference), Some(Reference)) => {
			let old = serving(before);
			from_home(
				(serving(after).into_iter())
					.filter(|n| !old.contains(n))
					.collect(),
			)
		}
		(Some(Reference), Some(Sharded { .. })) => None,
		// All of it is on the home.
		(None | Some(Global), None | Some(Global)) => Some(Vec::new()),
		(None | Some(Global), Some(Sharded { keyspace, .. })) => {
			from_home(after.nodes_of(keyspace))
		}
		(None | Some(Global), Some(Reference)) => from_home(serving(after)),
		(Some(Sharded { keyspace, .. }), None | Some(Global)) => Some(
			(before.nodes_of(keyspace).into_iter())
				.map(|n| (n, home))
				.collect(),
		),
		(Some(a @ Sharded { keyspace, .. }), Some(b)) if a == b => {
			if before.second_keys.get(rel) != after.second_keys.get(rel) {
				return None;
			}
			owners(before, after, keyspace)
		}
		// Placed by another key or keyspace, or copied to every server from several.
		(Some(Sharded { .. }), Some(_)) => None,
	}
}

/// The owner before and after of each piece of a keyspace and of each pinned value.
fn owners(before: &Catalog, after: &Catalog, keyspace: &str) -> Option<Vec<Way>> {
	let (a, b): (&Keyspace, &Keyspace) = (
		before.keyspaces.get(keyspace)?,
		after.keyspaces.get(keyspace)?,
	);
	if a.ranges.is_empty() || b.ranges.is_empty() {
		return None;
	}
	let mut out: Vec<_> = (a.ranges.iter().chain(&b.ranges))
		.map(|r| (a.owner_of_hash(r.lo), b.owner_of_hash(r.lo)))
		.collect();
	for value in a.pins.keys().chain(b.pins.keys()) {
		out.push((
			before.owner(keyspace, value).ok()?,
			after.owner(keyspace, value).ok()?,
		));
	}
	Some(out)
}

/// For the owner (snout-review, 2026-12-28), as the next one.
fn moved_since(table: &str) -> String {
	format!(
		"The rows of {table} that this move was planned for have moved since. Nothing was changed. Start the move again."
	)
}

/// A table of the keyspace that the transfer does not bring.
fn joined_since(table: &str) -> String {
	format!(
		"{table} was added to this group after the move was planned, so its rows were not copied. Nothing was changed. Start the move again."
	)
}

/// The same for a job that moves nothing.
fn moved_since_job(table: &str) -> String {
	format!(
		"The rows of {table} have moved since this job was planned. Nothing was changed. Start the job again."
	)
}

/// A reference table and a server of which one is newer than the plan of the other.
fn not_there_yet(table: &str, server: &str) -> String {
	format!(
		"{table} and {server} were added at the same time, so {table} isn't on {server} yet. No row was changed. Start this job again."
	)
}

#[cfg(test)]
#[path = "holds_tests.rs"]
mod tests;
