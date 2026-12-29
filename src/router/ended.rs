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
	/// A move's switch: nothing of it was carried out. And the router has the catalog that switch wrote, so the
	/// statement can run again.
	Switch,
	/// Its client, the server's owner or a timeout. Or it wasn't cancelled at all.
	Other,
	/// The server couldn't be asked, or the router doesn't have the switch's catalog: told as a retry, but nothing
	/// runs again by itself.
	Unknown,
}

/// For each server the one session that asks there, open only while somebody asks.
pub type Askers = std::sync::Mutex<HashMap<NodeId, Arc<tokio::sync::Mutex<Option<Pg>>>>>;

/// How long a statement's end waits for the answer, and for the catalog.
const ASK_FOR: Duration = Duration::from_secs(2);

/// How much longer than `ack_timeout` after a new catalog came a cancel can still be its switch's. The switch waits
/// that long for the other routers, counted from its write of the catalog, and then cancels. The rest is for the way
/// here and a server under load, and for a job with an `ack_timeout_ms` of its own, which the router doesn't know.
const AFTER_ACKS: Duration = Duration::from_secs(28);

/// Whether a switch cancelled what session $1 ran last, or anything of it in the last $2 microseconds. A row explains
/// one cancel: it is taken out. A process id is given out again, so the session's beginning has to fit too.
///
/// A row is written while the statement waits, so one from before the statement is another's. The first comparison is
/// between two times of that server's; the second is for where this router has sent its ROLLBACK there meanwhile.
const ASK_SQL: &str = "with mine as (delete from lepis_move.cancelled c using pg_catalog.pg_stat_get_activity($1::int) a \
	where c.pid = $1::int and a.backend_start = c.begun returning c.at, a.query_start) \
	select (exists (select from mine where at >= query_start \
	or at >= pg_catalog.clock_timestamp() - $2::int8 * interval '1 microsecond'))::text";

/// The newest catalog's number, on the main server. Asked after the cancel, so it is the switch's or a later one: a
/// switch writes the catalog before it cancels.
const EPOCH_SQL: &str = "select epoch::text from lepis.cluster where id = 1";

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
		let until = tokio::time::Instant::now() + ASK_FOR;
		// A task of its own: who stops waiting leaves no session half asked.
		let ask = tokio::spawn(asked(
			self.app.clone(),
			self.catalog.clone(),
			(node, self.home()),
			pid,
			since,
		));
		let by = match tokio::time::timeout_at(until, ask).await {
			Ok(Ok(Ok(Some(epoch)))) => by_switch(&self.app, epoch, until).await,
			Ok(Ok(Ok(None))) => EndedBy::Other,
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

/// Whether `node` has it that a switch cancelled its session `pid` since then: the newest catalog's number then, from
/// `home`. A switch can cancel many at once, and they all ask over one session, one after another; the last one
/// closes it.
async fn asked(
	app: Arc<App>,
	c: Arc<Catalog>,
	(node, home): (NodeId, NodeId),
	pid: i32,
	since: Instant,
) -> Result<Option<i64>, OpError> {
	// On the main server both in one question.
	let both = format!("{ASK_SQL}, ({EPOCH_SQL})");
	let sql = if node == home { &both } else { ASK_SQL };
	let mut row = match ask(&app, &c, node, sql, Some((pid, since))).await {
		Ok(row) => row.into_iter(),
		// No switch of this version has been on that server.
		Err(e) if e.is("42P01") || e.is("3F000") => return Ok(None),
		Err(e) => return Err(e),
	};
	if row.next().flatten().as_deref() != Some("true") {
		return Ok(None);
	}
	let epoch = match row.next() {
		Some(epoch) => epoch,
		None => {
			let row = ask(&app, &c, home, EPOCH_SQL, None).await?;
			row.into_iter().next().flatten()
		}
	};
	(epoch.and_then(|e| e.parse().ok()).map(Some))
		.ok_or_else(|| OpError::new("the main server has no catalog"))
}

/// The first row of an answer, over the one session that asks on `node`. `of`: the session asked about, and since when
/// its statement is on its way. How long that is, is measured last: a wait for the turn or for the sign-in would make
/// the statement look younger than it is, and what the switch wrote down older.
async fn ask(
	app: &Arc<App>,
	c: &Catalog,
	node: NodeId,
	sql: &str,
	of: Option<(i32, Instant)>,
) -> Result<Vec<Option<String>>, OpError> {
	let seat = {
		let mut all = app.askers.lock().unwrap_or_else(|e| e.into_inner());
		all.entry(node).or_default().clone()
	};
	let mut kept = seat.lock().await;
	let mut pg = match kept.take() {
		Some(pg) => pg,
		None => {
			let mut pg = connect_node(app, c, node).await?;
			// Taking a row out waits for no standby: a client waits for the answer.
			pg.simple("set synchronous_commit = local").await?;
			pg
		}
	};
	let r = match of {
		Some((pid, since)) => {
			let age = since.elapsed().as_micros().to_string();
			pg.query(sql, &[&pid.to_string(), &age]).await
		}
		None => pg.query(sql, &[]).await,
	};
	// The map's, this one's, and those who wait.
	if r.is_ok() && Arc::strong_count(&seat) > 2 {
		*kept = Some(pg);
	} else {
		pg.close().await;
	}
	Ok(r?.into_iter().next().unwrap_or_default())
}
