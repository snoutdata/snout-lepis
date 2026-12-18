//! The data API's reload on a cluster of several nodes.
//!
//! PostgREST reads the schema once and again on `notify pgrst`, sent by its two documented event
//! triggers (`pgrst_ddl_watch`, `pgrst_drop_watch`) at every schema change. On a cluster a schema
//! change goes to every node in a two-phase transaction, and Postgres refuses to PREPARE one that
//! notified, so with those triggers on no such change could be made. While there is more than one
//! node they are switched off on each (`hold_sql`); the home writes the change down in the
//! transaction that makes it (catalog_notices.sql); and the home's router notifies when it has
//! committed. A router that stops in between loses nothing: the next one finds the row.
//!
//! Back to one node, they are switched on again in the transaction that removes the last other node
//! (`ops::write_catalog`), so a router stopped right after leaves them on.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::catalog::{Catalog, Node, NodeId};
use crate::live;
use crate::server::App;
use crate::twopc;

pub const NOTICES_SQL: &str = include_str!("catalog_notices.sql");

/// How often the home is asked for changes nobody nudged about (made inside a function, or on a
/// direct connection).
const LOOK: Duration = Duration::from_secs(2);
/// After a schema change through this router: its commit follows within a moment.
const SOON: [Duration; 4] = [
	Duration::from_millis(50),
	Duration::from_millis(150),
	Duration::from_millis(400),
	Duration::from_millis(1000),
];
/// How often the triggers are looked at again: one may have been made or switched on by hand.
const AGAIN: Duration = Duration::from_secs(60);

const TELL: &str = "with told as (delete from lepis.schema_change where id in \
	(select id from lepis.schema_change for update skip locked) returning 1) \
	select pg_notify('pgrst', 'reload schema') where exists (select from told)";

/// Switches the two triggers off (`hold`) or on again, where they exist and are not so already.
pub fn hold_sql(hold: bool) -> String {
	let (found, set) = if hold {
		("<> 'D'", "disable")
	} else {
		("= 'D'", "enable")
	};
	format!(
		"do $lepis$ declare t name; begin \
		for t in select evtname from pg_catalog.pg_event_trigger \
		where evtname in ('pgrst_ddl_watch', 'pgrst_drop_watch') and evtenabled {found} loop \
		execute pg_catalog.format('alter event trigger %I {set}', t); end loop; end $lepis$"
	)
}

/// `hold_sql(false)` for a transaction that must not fail over it.
pub fn release_or_warn_sql() -> String {
	format!(
		"do $outer$ begin execute $sql${}$sql$; exception when others then \
		raise warning 'the data API will not see schema changes: %', sqlerrm; end $outer$;\n",
		hold_sql(false)
	)
}

/// Whether a schema change takes part in a two-phase commit.
pub fn held(catalog: &Catalog) -> bool {
	twopc::writable_nodes(catalog).len() > 1
}

async fn set(app: &App, node: &Node, hold: bool) -> Result<(), String> {
	let e = |e: crate::backend::BackendError| format!("{}: {e}", node.name);
	let mut b = twopc::node_service(app, node, "data API notices")
		.await
		.map_err(e)?;
	b.simple(&hold_sql(hold)).await.map_err(e)?;
	Ok(())
}

async fn serve_once(app: &Arc<App>) -> Result<(), String> {
	if !app.catalog().is_some_and(|c| held(&c)) {
		return Ok(());
	}
	let mut b = live::service_conn(app).await?;
	// Before any trigger is off: from then on a change is written down or announced, never neither.
	live::one(&mut b, NOTICES_SQL).await?;
	let mut off: BTreeMap<NodeId, Node> = BTreeMap::new();
	let mut looked: Option<(i64, Instant)> = None;
	let mut soon = SOON.iter();
	loop {
		let Some(catalog) = app.catalog() else {
			return Ok(());
		};
		let split = held(&catalog);
		if looked.is_none_or(|(epoch, at)| epoch != catalog.epoch || at.elapsed() > AGAIN) {
			let now = if split {
				twopc::writable_nodes(&catalog)
			} else {
				Vec::new()
			};
			let mut all = true;
			for n in now.iter().filter_map(|id| catalog.nodes.get(id)) {
				match set(app, n, true).await {
					Ok(()) => {
						off.insert(n.id, n.clone());
					}
					Err(e) => {
						all = false;
						tracing::warn!(
							"a schema change on every node may be refused: the data API's event triggers are still on: {e}"
						);
					}
				}
			}
			// A node that left is a database of its own again, when it is still there.
			let left: Vec<NodeId> = off.keys().filter(|id| !now.contains(id)).copied().collect();
			for id in left {
				if let Some(n) = off.remove(&id)
					&& let Err(e) = set(app, &n, false).await
				{
					tracing::debug!("the data API's event triggers of a node that left: {e}");
				}
			}
			looked = all.then(|| (catalog.epoch, Instant::now()));
		}
		live::one(&mut b, TELL).await?;
		if !split {
			return Ok(());
		}
		tokio::select! {
			() = app.schema_changed.notified() => soon = SOON.iter(),
			() = tokio::time::sleep(soon.next().copied().unwrap_or(LOOK)) => {}
		}
	}
}

/// Keeps the data API told of schema changes while the cluster has several nodes; the home's router
/// runs it for as long as it lives.
pub async fn run(app: Arc<App>) {
	loop {
		if let Err(e) = serve_once(&app).await {
			tracing::warn!("data API notices: {e}; trying again");
		}
		tokio::time::sleep(LOOK).await;
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn only_the_data_apis_own_triggers_are_switched() {
		let (off, on) = (hold_sql(true), hold_sql(false));
		for s in [&off, &on] {
			assert!(s.contains("evtname in ('pgrst_ddl_watch', 'pgrst_drop_watch')"));
		}
		assert!(off.contains("evtenabled <> 'D'") && off.contains("%I disable"));
		assert!(on.contains("evtenabled = 'D'") && on.contains("%I enable"));
		assert!(release_or_warn_sql().contains(&on));
	}
}
