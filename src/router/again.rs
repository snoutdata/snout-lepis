//! A write to several servers that a move's switch overtook while nothing of it stands: it is
//! planned by the newer catalog and runs again, and its client hears nothing of that.
//!
//! Nothing of it stands before the first of its servers was told to commit or prepare. All
//! that has run until then is a transaction of the write's own, and each of its servers has to say
//! that it is rolled back. Its rows are kept until all servers are through, so the client has none
//! of them; the notices of that try are taken back.

use std::time::{Duration, Instant};

use super::{Part, REPLAN_TRIES, Router, WireError, refusal_message};
use crate::catalog::NodeId;
use crate::wire::Message;

/// The tries of the statement at the front of the queue.
#[derive(Default)]
pub(super) struct Turned {
	/// How often it was put back.
	pub times: u8,
	/// When its first try began.
	since: Option<Instant>,
}

/// What is left of the client's `statement_timeout` (in ms, 0 is none) after `gone`: None once it
/// is over, Some(None) without a limit.
fn left(limit: u64, gone: Duration) -> Option<Option<u64>> {
	if limit == 0 {
		return Some(None);
	}
	let gone = u64::try_from(gone.as_millis()).unwrap_or(u64::MAX);
	limit.checked_sub(gone).filter(|ms| *ms > 0).map(Some)
}

/// Takes back what a try that is undone wrote for the client after `heard`. Another session's
/// notification stays: it was sent, whatever became of this statement.
fn take_back(out: &mut Vec<u8>, heard: usize) {
	let tail = out.split_off(heard);
	let mut rest = &tail[..];
	while let [tag, a, b, c, d, ..] = *rest {
		let end = 1 + u32::from_be_bytes([a, b, c, d]) as usize;
		let Some(m) = rest.get(..end) else {
			break;
		};
		if tag == b'A' {
			out.extend_from_slice(m);
		}
		rest = &rest[end..];
	}
}

impl Router {
	/// Whether the router has a newer catalog than the statement was planned by. A move's switch
	/// lets nobody go on before every router has the new one, so who waited at its locks sees it.
	pub(super) fn planned_by_old(&self) -> bool {
		(self.app.catalog()).is_some_and(|c| c.epoch > self.catalog.epoch && c.home().is_some())
	}

	/// Puts a statement back of which nothing stands, to be planned by the newer catalog. `since`:
	/// when this try began. `heard`: how much was waiting for the client then. False when it was
	/// put back too often: its client hears that it should try again.
	pub(super) fn turn_back(&mut self, batch: &[Message], since: Instant, heard: usize) -> bool {
		if self.turned.times >= REPLAN_TRIES || !self.inflight.is_empty() || self.out.len() < heard
		{
			return false;
		}
		take_back(&mut self.out, heard);
		self.turned.times += 1;
		self.turned.since.get_or_insert(since);
		self.queued.push_front(batch.to_vec());
		tracing::debug!(times = self.turned.times, "a statement is planned again");
		true
	}

	/// Whether the statement at the front of the queue has been put back before.
	pub(super) fn runs_again(&self) -> bool {
		self.turned.since.is_some()
	}

	/// How a transaction of the statement's own begins. A server counts the client's
	/// `statement_timeout` anew for every try, and to the client they are one: from the second on
	/// it gets what is left. Err: what the client hears instead, because its time is over or it
	/// has cancelled between two tries.
	pub(super) async fn begin_sql(&mut self) -> Result<Result<String, Message>, WireError> {
		let Some(since) = self.turned.since else {
			return Ok(Ok("begin".into()));
		};
		let ended =
			|by: &str| refusal_message("57014", &format!("canceling statement due to {by}"), "");
		if crate::cancel::client_cancelled_since(self.cancel_pid, since) {
			return Ok(Err(ended("user request")));
		}
		let rows = self
			.home_query(
				"select setting from pg_catalog.pg_settings where name = 'statement_timeout'",
				&[],
			)
			.await?;
		let limit = match rows {
			Ok(rows) => (rows.into_iter().flatten().next().flatten())
				.and_then(|v| v.parse().ok())
				.unwrap_or(0),
			Err(e) => return Ok(Err(e)),
		};
		Ok(match left(limit, since.elapsed()) {
			Some(None) => Ok("begin".into()),
			Some(Some(ms)) => Ok(format!("begin; set local statement_timeout = {ms}")),
			None => Err(ended("statement timeout")),
		})
	}

	/// Rolls back the transaction the write had of its own on each of `nodes`, and says whether
	/// every one of them confirmed it.
	pub(super) async fn rollback_nodes(&mut self, nodes: &[NodeId]) -> bool {
		let mut all = true;
		for n in nodes {
			let done = match self.conns.get_mut(n) {
				Some(conn) => Part { node: *n, conn }.execute_sql("rollback").await.ok(),
				None => None,
			};
			all &= done.as_deref() == Some("ROLLBACK");
		}
		all
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::router::put_message;

	#[test]
	fn a_try_that_is_undone_takes_its_notices_along_and_no_notification() {
		let mut out = b"before".to_vec();
		let notification = Message::new(b'A', b"\0\0\0\x01orders\0new\0".to_vec());
		for m in [
			Message::new(b'N', b"SNOTICE\0\0".to_vec()),
			notification.clone(),
			Message::new(b'S', b"DateStyle\0ISO\0".to_vec()),
		] {
			put_message(&mut out, &m);
		}
		take_back(&mut out, 6);
		let mut wanted = b"before".to_vec();
		put_message(&mut wanted, &notification);
		assert_eq!(out, wanted);
	}

	#[test]
	fn all_tries_together_have_the_time_the_client_gave_one_statement() {
		let ms = Duration::from_millis;
		assert_eq!(left(0, ms(90_000)), Some(None));
		assert_eq!(left(5_000, ms(0)), Some(Some(5_000)));
		assert_eq!(left(5_000, ms(1_200)), Some(Some(3_800)));
		// 0 would be no limit at all.
		assert_eq!(left(5_000, ms(5_000)), None);
		assert_eq!(left(5_000, ms(7_000)), None);
	}
}
