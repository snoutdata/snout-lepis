//! What lives on a server today. A step works by a plan made when it was asked for, and keeps
//! what it worked out for its reruns; the tables may have moved since. So right before a step
//! empties, refills or drops one, the catalog is read again, and what lives on that server by it
//! is left as it is: the step stops there, with nothing of it touched.

use super::steps::StepCtx;
use super::{Kind, OpError, Pg, load_catalog, qualified};
use crate::catalog::{Catalog, NodeId, NodeState, RelationKind, RelationName};

/// Whether `node` holds chunk `number` of `rel` by `c`. Never for a table that is not in chunks
/// there, nor for a chunk the catalog does not have (one a split is still making).
pub fn chunk_lives(c: &Catalog, rel: &RelationName, number: u32, node: NodeId) -> bool {
	let Some(RelationKind::Sharded { keyspace, .. }) = c.relations.get(rel) else {
		return false;
	};
	c.chunked.contains(rel)
		&& c.keyspaces.get(keyspace).is_some_and(|k| {
			(k.chunks.iter())
				.find(|x| x.number == number)
				.is_some_and(|x| k.owner_of_hash(x.lo) == node)
		})
}

/// Whether `node` serves rows of `rel` by `c`: some of a sharded table's, all of a reference
/// table's once the node is no longer joining, and a global one's on the home alone.
pub fn table_lives(c: &Catalog, rel: &RelationName, node: NodeId) -> bool {
	match c.relations.get(rel) {
		Some(RelationKind::Sharded { keyspace, .. }) => {
			c.keyspaces.get(keyspace).is_some_and(|k| {
				k.ranges.iter().any(|r| r.node == node) || k.pins.values().any(|n| *n == node)
			})
		}
		Some(RelationKind::Reference) => (c.nodes.get(&node))
			.is_some_and(|n| matches!(n.state, NodeState::Active | NodeState::Draining)),
		_ => c.home().is_some_and(|n| n.id == node),
	}
}

/// The chunks a step is about to empty, refill or drop, each with the server it is on: none of
/// them may live there. `what` is for our log, which gets no names and only how many.
pub async fn chunks(
	cx: &StepCtx,
	h: &mut Pg,
	of: &[(RelationName, u32, NodeId)],
	what: &str,
) -> Result<(), OpError> {
	let c = load_catalog(h).await?;
	let live: Vec<_> = (of.iter())
		.filter(|(rel, number, node)| chunk_lives(&c, rel, *number, *node))
		.collect();
	match live.first() {
		None => Ok(()),
		Some((rel, _, node)) => Err(stopped(cx, &c, rel, *node, what, live.len() as u64)),
	}
}

/// The same for a whole table on `node`.
pub async fn table(
	cx: &StepCtx,
	h: &mut Pg,
	rel: &RelationName,
	node: NodeId,
	what: &str,
) -> Result<(), OpError> {
	let c = load_catalog(h).await?;
	if table_lives(&c, rel, node) {
		return Err(stopped(cx, &c, rel, node, what, 1));
	}
	Ok(())
}

/// The same for the rows of `rel` on `node` that `filter` names, in a table that may hold others
/// of the node's own: none of them may be the node's by today's catalog.
pub async fn rows(
	cx: &StepCtx,
	c: &Catalog,
	pg: &mut Pg,
	(rel, filter): (&RelationName, &str),
	node: NodeId,
	what: &str,
) -> Result<(), OpError> {
	if filter == "false" || !table_lives(c, rel, node) {
		return Ok(());
	}
	let version = super::steps::version(pg).await?;
	let owns = super::steps::owns_expr(c, rel, node, version, &|x| crate::catalog::quote_ident(x))?;
	let n: u64 = pg
		.simple(&format!(
			"{}; select pg_catalog.count(*) from {} where ({filter}) and ({owns})",
			super::pg::APPS_PATH,
			qualified(rel)
		))
		.await?
		.last()
		.and_then(|r| r.first().cloned().flatten())
		.and_then(|v| v.parse().ok())
		.ok_or_else(|| OpError::new("the rows that live there could not be counted"))?;
	if n > 0 {
		return Err(stopped(cx, c, rel, node, what, n));
	}
	Ok(())
}

fn stopped(
	cx: &StepCtx,
	c: &Catalog,
	rel: &RelationName,
	node: NodeId,
	what: &str,
	n: u64,
) -> OpError {
	tracing::error!(
		job = cx.job,
		step = cx.n,
		node = node.0,
		live = n,
		"ALERT: {what} left undone: what it was about to change lives there now"
	);
	let server = c.nodes.get(&node).map_or("another server", |x| &x.name);
	OpError::refused(
		Kind::StaleEpoch,
		left_where_it_lives(&rel.to_string(), server),
	)
}

/// For the owner (snout-review, 2026-12-28).
fn left_where_it_lives(table: &str, server: &str) -> String {
	format!(
		"{table}: now on {server}, so this job left everything there as it is and stopped. Nothing of yours was changed."
	)
}

#[cfg(test)]
#[path = "floor_tests.rs"]
mod tests;
