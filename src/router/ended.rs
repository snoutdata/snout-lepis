//! Who ended a statement that a server cancelled (57014). Its client, the server's owner and a timeout end it, and the
//! client hears that as the server says it. A move's switch cancels what waits behind it, and that isn't the client's to
//! hear: the statement runs again where its rows are now. The server's sentence doesn't tell them apart (it comes in the
//! server's language), so the switch writes down whom it cancels before it does (`ops::chunkmove::cancel_waiters`), and
//! the router looks there for its own session.

use super::*;
use crate::ops::steps::connect_node;
use crate::ops::{OpError, Pg};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum EndedBy {
	/// A move's switch: nothing of it was carried out.
	Switch,
	/// Its client, the server's owner or a timeout. Or it wasn't cancelled at all.
	Other,
	/// The server couldn't be asked: told as a retry, but nothing runs again by itself.
	Unknown,
}

/// For each server the one session that asks there, open only while somebody asks.
pub type Askers = std::sync::Mutex<HashMap<NodeId, Arc<tokio::sync::Mutex<Option<Pg>>>>>;

/// How long a statement's end waits for the answer.
const ASK_FOR: Duration = Duration::from_secs(2);

/// How much longer than `ack_timeout` after a new catalog came a cancel can still be its switch's. The switch waits
/// that long for the other routers, counted from its write of the catalog, and then cancels. The rest is for the way
/// here and a server under load, and for a job with an `ack_timeout_ms` of its own, which the router doesn't know.
const AFTER_ACKS: Duration = Duration::from_secs(28);

/// Whether a switch cancelled session $1 in the last $2 ms. A row explains one cancel: it is taken out. A process id is
/// given out again, so the session's beginning has to fit too.
const ASK_SQL: &str = "with mine as (delete from lepis_move.cancelled c using pg_catalog.pg_stat_get_activity($1::int) a \
	where c.pid = $1::int and a.backend_start = c.begun returning c.at) \
	select (exists (select from mine where at >= pg_catalog.clock_timestamp() - $2::int8 * interval '1 millisecond'))::text";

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
	/// asked: an overloaded database ends statements by the thousand, and they would all ask over one session.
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
		// A task of its own: who stops waiting leaves no session half asked.
		let ask = tokio::spawn(asked(
			self.app.clone(),
			self.catalog.clone(),
			node,
			pid,
			since,
		));
		let by = match tokio::time::timeout(ASK_FOR, ask).await {
			Ok(Ok(Ok(true))) => EndedBy::Switch,
			Ok(Ok(Ok(false))) => EndedBy::Other,
			Ok(Ok(Err(e))) => {
				tracing::info!(%node, "who cancelled a statement could not be asked: {e}");
				EndedBy::Unknown
			}
			_ => {
				tracing::info!(%node, "who cancelled a statement was not answered in time");
				EndedBy::Unknown
			}
		};
		if by_client() { EndedBy::Other } else { by }
	}
}

/// Whether `node` has it that a switch cancelled its session `pid` since then. A switch can cancel many at once, and
/// they all ask over one session, one after another; the last one closes it.
async fn asked(
	app: Arc<App>,
	c: Arc<Catalog>,
	node: NodeId,
	pid: i32,
	since: Instant,
) -> Result<bool, OpError> {
	let seat = {
		let mut all = app.askers.lock().unwrap_or_else(|e| e.into_inner());
		all.entry(node).or_default().clone()
	};
	let mut kept = seat.lock().await;
	let mut pg = match kept.take() {
		Some(pg) => pg,
		None => {
			let mut pg = connect_node(&app, &c, node).await?;
			// Taking a row out waits for no standby: a client waits for the answer.
			pg.simple("set synchronous_commit = local").await?;
			pg
		}
	};
	let ms = since.elapsed().as_millis().to_string();
	let r = pg.value(ASK_SQL, &[&pid.to_string(), &ms]).await;
	// The map's, this one's, and those who wait.
	if r.is_ok() && Arc::strong_count(&seat) > 2 {
		*kept = Some(pg);
	} else {
		pg.close().await;
	}
	match r {
		Ok(v) => Ok(v.as_deref() == Some("true")),
		// No switch of this version has been on that server.
		Err(e) if e.is("42P01") || e.is("3F000") => Ok(false),
		Err(e) => Err(e),
	}
}
