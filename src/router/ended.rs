//! Who ended a statement that a server cancelled (57014). Its client, the server's owner and a timeout end it, and the
//! client hears that as the server says it. A move's switch cancels what waits behind it, and that isn't the client's to
//! hear: the statement runs again where its rows are now. The server's sentence doesn't tell them apart (it comes in the
//! server's language), so the switch writes down whom it cancels before it does (`ops::chunkmove::cancel_waiters`), and
//! the router looks there for its own session.

use super::*;
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum EndedBy {
	/// A move's switch: nothing of it was carried out. And the router has the catalog that switch wrote, so the
	/// statement can run again.
	Switch,
	/// Its client, the server's owner or a timeout. Or it wasn't cancelled at all.
	Other,
	/// The server couldn't be asked, or the router doesn't have the switch's catalog: told as a retry, but nothing
	/// runs again by itself.
	Unknown,
}

/// How long a statement's end waits for the answer, and for the catalog.
pub(super) const ASK_FOR: Duration = Duration::from_secs(2);

/// How much longer than `ack_timeout` after a new catalog came a cancel can still be its switch's. The switch waits
/// that long for the other routers, counted from its write of the catalog, and then cancels. The rest is for the way
/// here and a server under load, and for a job with an `ack_timeout_ms` of its own, which the router doesn't know.
const AFTER_ACKS: Duration = Duration::from_secs(28);

/// The SQLSTATE of an error.
pub(super) fn code_of(m: &Message) -> Option<String> {
	(wire::parse_error_fields(&m.body).into_iter())
		.find(|(k, _)| *k == b'C')
		.map(|(_, v)| v)
}

impl Router {
	/// Who ended the statement sent at `since` to `node`, when `m` is that server's 57014. The client's own cancel comes
	/// first, whatever else happened to the statement.
	///
	/// A switch cancels after it wrote the catalog, and not only what was planned by the old one: a write to a table
	/// that every server has goes to the main server by the new one too, and waits there until the switch lets go. So
	/// the server is asked when there is a newer catalog, and for a while after this one came. After that nobody is
	/// asked: an overloaded database ends statements by the thousand.
	pub(super) async fn ended_by(&mut self, m: &Message, node: NodeId, since: Instant) -> EndedBy {
		if code_of(m).as_deref() != Some("57014") {
			return EndedBy::Other;
		}
		let by_client = || crate::cancel::client_cancelled_since(self.cancel_pid, since);
		let changed = (self.app.catalog()).is_some_and(|c| c.epoch > self.catalog.epoch)
			|| (self.app).catalog_came_within(self.settings.ack_timeout + AFTER_ACKS);
		let Some(pid) = self.conns.get(&node).map(|c| c.pid) else {
			return EndedBy::Other;
		};
		if by_client()
			|| !changed
			|| !self.catalog.nodes.contains_key(&node)
			|| self.catalog.nodes.len() < 2
		{
			return EndedBy::Other;
		}
		let until = tokio::time::Instant::now() + ASK_FOR;
		let ask = asked(&self.app, &self.catalog, (node, self.home()), (pid, since));
		let by = match tokio::time::timeout_at(until, ask).await {
			Ok(Ok(Some(epoch))) => by_switch(&self.app, epoch, until).await,
			Ok(Ok(None)) => EndedBy::Other,
			Ok(Err(e)) => {
				tracing::info!(%node, "who cancelled a statement could not be asked: {e}");
				EndedBy::Unknown
			}
			Err(_) => {
				tracing::info!(%node, "who cancelled a statement was not answered in time");
				EndedBy::Unknown
			}
		};
		if by_client() { EndedBy::Other } else { by }
	}
}

/// What a switch's cancel means here, when `epoch` is the newest catalog's number after it. A statement put back is
/// planned by the catalog this router has. A router that stood still hears of the cancel before it hears of the
/// catalog: by the old one a write would miss the server that has just joined, and no switch is left to stop it.
pub(super) async fn by_switch(app: &App, epoch: i64, until: tokio::time::Instant) -> EndedBy {
	let mut changes = app.catalog_changes();
	let has = |c: &Option<Arc<Catalog>>| c.as_ref().is_some_and(|c| c.epoch >= epoch);
	if !has(&changes.borrow()) {
		tracing::debug!(
			epoch,
			"a cancelled statement waits for the switch's catalog"
		);
	}
	let came = tokio::time::timeout_at(until, changes.wait_for(has)).await;
	if matches!(came, Ok(Ok(_))) {
		return EndedBy::Switch;
	}
	tracing::info!(
		epoch,
		"the catalog of a switch didn't come in time; its cancel is told as a retry"
	);
	EndedBy::Unknown
}

/// Whether `node` has it that a switch cancelled its session `of.0` since `of.1`: the newest catalog's number then, from
/// `home`.
async fn asked(
	app: &Arc<App>,
	c: &Arc<Catalog>,
	(node, home): (NodeId, NodeId),
	of: (i32, Instant),
) -> Result<Option<i64>, String> {
	let mut answer = askers::ask(app, c, (node, node == home), Some(of)).await?;
	if !answer.by_switch {
		return Ok(None);
	}
	if node != home {
		answer = askers::ask(app, c, (home, true), None).await?;
	}
	(answer.epoch.map(Some)).ok_or_else(|| "the main server has no catalog".into())
}
