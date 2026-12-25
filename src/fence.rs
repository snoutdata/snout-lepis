//! A statement refused as read-only (25006) in the moment of a planned switch.
//!
//! A guard's fence (L21, `guard/run.rs`) makes the old primary read-only and then ends its sessions. A
//! write that arrives in between is refused with 25006, which tells a driver nothing about connecting
//! again, while every other session of that moment is ended with FATAL 57P01, which does. So the router
//! asks the server that refused: is it fenced? Then this session is ended as the others are. A primary
//! that is read-only for a reason of its own (a project over its storage, a role or a transaction that
//! asked for it) and a server in recovery keep their 25006, and the session goes on.
//!
//! The question needs a login, which the fence ends too, up to four times within 170 ms, and which takes
//! long on a busy server (2026-12-25: 266 ms each, and no answer within the second it then had). But the
//! fence ends the refused session as well, so that one is watched meanwhile (`ended`): what the server
//! does to it is the answer, and needs no login.
//!
//! A project over its storage may be refused thousands of times a minute, so there is one question at a
//! time for each server, whoever needs it, and its answer holds for `KEPT`. A refusal waits `ASK` for it
//! at most, and passes as it is without one, or when the server refuses the question itself.

use std::collections::HashMap;
use std::ops::Deref;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::BufMut;
use tokio::io::{AsyncRead, AsyncReadExt};

use crate::backend::{self, BackendError};
use crate::config::NodeAddress;
use crate::frame::FrameReader;
use crate::scram::ClientCredential;
use crate::server::App;
use crate::wire::{self, ErrorFields, Message};

/// How long a refusal waits for the answer. A server that works says it in milliseconds: only one that
/// does not makes a client wait this long.
const ASK: Duration = Duration::from_secs(5);
/// How long an answer holds, no answer included.
const KEPT: Duration = Duration::from_secs(1);
/// Between two tries of one question: the fence ends the router's own session too, more than once.
const AGAIN: Duration = Duration::from_millis(30);

type Kept = Arc<tokio::sync::Mutex<Option<(Instant, bool)>>>;

/// How much of what a server says after a refusal is read ahead of the answer.
const AHEAD: usize = 256 * 1024;

/// The last answer of each server (`App::fences`).
#[derive(Default)]
pub struct Fences(Mutex<HashMap<String, Kept>>);

/// The server a session is on, for asking whether it is fenced.
#[derive(Clone)]
pub struct Server {
	pub app: Arc<App>,
	pub address: NodeAddress,
	pub database: String,
}

impl Server {
	/// The home, as the router's own sessions reach it.
	pub fn home(app: &Arc<App>, address: NodeAddress) -> Server {
		Server {
			app: app.clone(),
			address,
			database: app.config.service.database.clone(),
		}
	}

	/// Whether the session a write was refused on is over: its server is fenced, or has ended it while
	/// that was asked (`ended`, of the same session).
	pub async fn ends(&self, ended: impl Future<Output = ()>) -> bool {
		tokio::select! {
			() = ended => true,
			fenced = self.fenced() => fenced,
		}
	}

	/// Whether the server is fenced now, or was within `KEPT`. False when it does not say in time.
	async fn fenced(&self) -> bool {
		let server = self.clone();
		let kept = {
			let mut all = self.app.fences.0.lock().expect("fences");
			all.entry(self.address.to_string()).or_default().clone()
		};
		// A task of its own: a client that leaves meanwhile does not take the answer from the others.
		let asked = tokio::spawn(async move {
			let mut kept = kept.lock().await;
			if let Some((at, fenced)) = *kept
				&& at.elapsed() < KEPT
			{
				return fenced;
			}
			let began = Instant::now();
			let fenced = tokio::time::timeout(ASK, server.ask())
				.await
				.unwrap_or_else(|_| {
					tracing::warn!(server = %server.address, "a server that refused a write as read-only did not say in time whether it is fenced");
					false
				});
			tracing::debug!(server = %server.address, fenced, took = ?began.elapsed(), "asked whether it is fenced");
			*kept = Some((Instant::now(), fenced));
			fenced
		});
		matches!(tokio::time::timeout(ASK, asked).await, Ok(Ok(true)))
	}

	/// Asks until there is an answer, or the server refuses the question itself.
	async fn ask(&self) -> bool {
		loop {
			match self.ask_once().await {
				Ok(Some(fenced)) => return fenced,
				Ok(None) => return false,
				Err(e) => {
					tracing::debug!(server = %self.address, "asking whether it is fenced: {e}")
				}
			}
			tokio::time::sleep(AGAIN).await;
		}
	}

	/// None: refused for a reason that is no fence's (too many connections). Err: ended by one, perhaps.
	async fn ask_once(&self) -> Result<Option<bool>, String> {
		let service = &self.app.config.service;
		let params = vec![
			("user".to_string(), service.user.clone()),
			("database".to_string(), self.database.clone()),
			(
				"application_name".to_string(),
				"snout-lepis fence".to_string(),
			),
		];
		let tls = crate::tls::client_config(&self.address)?;
		let password = ClientCredential::Password(service.password.clone());
		let opened = backend::connect(&self.address, tls.as_ref(), &params, password).await;
		if let Err(BackendError::Refused(m)) = &opened
			&& !(wire::parse_error_fields(&m.body).iter())
				.any(|(k, v)| *k == b'C' && v.starts_with("57P"))
		{
			return Ok(None);
		}
		let mut b = FrameReader::of_server(opened.map_err(|e| e.to_string())?.stream);
		let sql = "select current_setting('synchronous_standby_names') = 'lepis_fenced'";
		let rows = crate::live::one(&mut b, sql).await?;
		let _ = tokio::io::AsyncWriteExt::shutdown(b.get_mut()).await;
		let said = rows.first().and_then(|r| r.first().cloned().flatten());
		Ok(Some(said.ok_or("no row")? == "t"))
	}
}

/// Whether a server refused a statement as read-only.
pub fn refused_as_read_only(m: &Message) -> bool {
	m.tag == b'E'
		&& wire::parse_error_fields(&m.body)
			.iter()
			.any(|(k, v)| *k == b'C' && v == crate::replica::READ_ONLY)
}

/// Where the first such refusal starts among the whole messages of `out`.
pub fn refusal_in(out: &[u8]) -> Option<usize> {
	error_in(out, refused_as_read_only)
}

/// Returns once the server has ended the session of `from`, by its last message or by closing it. What it
/// sends meanwhile is read into `ahead`, which starts with what is already here of whole messages.
/// Cancellation safe: `ahead` has all that was read.
pub async fn ended<R: AsyncRead + Unpin, B: BufMut + Deref<Target = [u8]>>(
	from: &mut R,
	ahead: &mut B,
) {
	while error_in(ahead, wire::ends_the_session).is_none() {
		if ahead.len() >= AHEAD {
			return std::future::pending().await;
		}
		if !matches!(from.read_buf(ahead).await, Ok(1..)) {
			return;
		}
	}
}

/// Where the first error or notice that is `what` starts among the whole messages of `out`.
fn error_in(out: &[u8], what: fn(&Message) -> bool) -> Option<usize> {
	let mut at = 0;
	while let Some(header) = out.get(at..at + 5) {
		let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
		let end = at + 1 + len;
		if matches!(header[0], b'E' | b'N')
			&& let Some(body) = out.get(at + 5..end)
			&& what(&Message::new(header[0], body.to_vec()))
		{
			return Some(at);
		}
		at = end;
	}
	None
}

/// What the client is told instead: Postgres's own words to a session the fence ends.
pub fn ended_message() -> Message {
	ErrorFields::fatal(
		"57P01",
		"terminating connection due to administrator command",
	)
	.message()
}

#[cfg(test)]
mod tests {
	use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

	use super::*;
	use crate::live::fake;
	use crate::server::Shutdown;
	use crate::session::relay;
	use crate::wire::Body;

	/// What a server answers to a write it refuses, inside a transaction or out of one.
	fn refused(status: u8) -> Vec<u8> {
		let error = ErrorFields::error("25006", "cannot execute INSERT in a read-only transaction");
		let ready = Body::new().byte(status).message(b'Z');
		[error.message().encode(), ready.encode()].concat()
	}

	/// A client and a server with the pass-through between them.
	fn passed_through(app: &Arc<App>) -> (DuplexStream, DuplexStream) {
		let (client, router_side) = tokio::io::duplex(1 << 16);
		let (node_side, node) = tokio::io::duplex(1 << 16);
		let server = Server::home(app, app.config.home());
		tokio::spawn(relay(
			Box::new(router_side),
			Box::new(node_side),
			server,
			Shutdown::never(),
		));
		(client, node)
	}

	/// What the client has been sent within `ms`, and whether its connection was closed.
	async fn heard(client: &mut DuplexStream, ms: u64) -> (Vec<u8>, bool) {
		let mut got = Vec::new();
		let read = client.read_to_end(&mut got);
		let closed = tokio::time::timeout(Duration::from_millis(ms), read).await;
		(got, closed.is_ok())
	}

	#[tokio::test]
	async fn a_write_refused_by_a_fenced_copy_ends_the_session_as_the_fence_does() {
		let home = fake::Home::new().await;
		home.fence();
		let app = fake::router(&[&home], 10_000);
		for status in *b"IE" {
			let (mut client, mut node) = passed_through(&app);
			let before = Message::new(b'C', b"SELECT 1\0".to_vec()).encode();
			node.write_all(&before).await.unwrap();
			node.write_all(&refused(status)).await.unwrap();
			let (got, closed) = heard(&mut client, 5000).await;
			assert_eq!(got, [before, ended_message().encode()].concat());
			assert!(closed, "the session goes on");
		}
	}

	#[tokio::test]
	async fn a_fenced_copy_slow_to_answer_is_waited_for() {
		let home = fake::Home::new().await;
		home.fence();
		home.slow(Duration::from_millis(1500));
		let app = fake::router(&[&home], 10_000);
		let (mut client, mut node) = passed_through(&app);
		node.write_all(&refused(b'I')).await.unwrap();
		let (got, closed) = heard(&mut client, 5000).await;
		assert_eq!(got, ended_message().encode());
		assert!(closed, "the session goes on");
	}

	#[tokio::test]
	async fn a_session_the_server_ends_after_its_refusal_is_ended_with_no_answer_at_all() {
		let home = fake::Home::new().await;
		home.fence();
		home.slow(Duration::from_secs(30));
		let app = fake::router(&[&home], 10_000);
		// Its last word and stuck on its way out, the same in one read with the refusal, or closed.
		for how in ["word", "at once", "closed"] {
			let (mut client, mut node) = passed_through(&app);
			let last = ended_message().encode();
			let mut first = refused(b'I');
			if how == "at once" {
				first.extend_from_slice(&last);
			}
			let began = Instant::now();
			node.write_all(&first).await.unwrap();
			tokio::time::sleep(Duration::from_millis(100)).await;
			let kept = match how {
				"word" => {
					// In two halves, as a network may bring it.
					node.write_all(&last[..9]).await.unwrap();
					tokio::time::sleep(Duration::from_millis(20)).await;
					node.write_all(&last[9..]).await.unwrap();
					Some(node)
				}
				"at once" => Some(node),
				_ => {
					drop(node);
					None
				}
			};
			let (got, closed) = heard(&mut client, 3000).await;
			assert_eq!(got, last, "{how}");
			assert!(closed, "{how}: the session goes on");
			assert!(began.elapsed() < Duration::from_millis(800), "{how}");
			drop(kept);
		}
	}

	#[tokio::test]
	async fn what_the_server_says_while_a_refusal_waits_comes_after_it() {
		let home = fake::Home::new().await;
		home.read_only();
		home.slow(Duration::from_millis(300));
		let app = fake::router(&[&home], 10_000);
		let (mut client, mut node) = passed_through(&app);
		let answers: Vec<u8> = (0..400)
			.flat_map(|i| Message::new(b'D', vec![i as u8; 1000]).encode())
			.collect();
		let sent = [refused(b'I'), answers].concat();
		let want = sent.clone();
		let writer = tokio::spawn(async move {
			for part in sent.chunks(3001) {
				node.write_all(part).await.unwrap();
			}
			node
		});
		let mut got = vec![0; want.len()];
		let read = client.read_exact(&mut got);
		tokio::time::timeout(Duration::from_secs(3), read)
			.await
			.expect("all of it")
			.unwrap();
		assert!(got == want, "bytes lost, twice or out of order");
		drop(writer.await);
	}

	#[tokio::test]
	async fn a_question_refused_for_another_reason_lets_the_refusal_pass_at_once() {
		let home = fake::Home::new().await;
		home.read_only();
		home.full();
		let app = fake::router(&[&home], 10_000);
		let (mut client, mut node) = passed_through(&app);
		node.write_all(&refused(b'I')).await.unwrap();
		let mut got = vec![0; refused(b'I').len()];
		let read = client.read_exact(&mut got);
		tokio::time::timeout(Duration::from_millis(500), read)
			.await
			.expect("at once")
			.unwrap();
		assert_eq!(got, refused(b'I'));
	}

	#[tokio::test]
	async fn a_primary_read_only_for_its_own_reason_or_a_standby_keeps_its_refusal_and_the_session()
	{
		for set in [fake::Home::read_only, fake::Home::demote] {
			let home = fake::Home::new().await;
			set(&home);
			let app = fake::router(&[&home], 10_000);
			let (mut client, mut node) = passed_through(&app);
			for status in *b"IE" {
				node.write_all(&refused(status)).await.unwrap();
				let mut got = vec![0; refused(status).len()];
				client.read_exact(&mut got).await.unwrap();
				assert_eq!(got, refused(status));
			}
			client.write_all(b"more").await.unwrap();
			let mut up = [0; 4];
			node.read_exact(&mut up).await.unwrap();
			assert_eq!(&up, b"more");
		}
	}

	#[tokio::test]
	async fn a_thousand_refusals_ask_once_and_a_second_later_once_more() {
		let home = fake::Home::new().await;
		home.read_only();
		home.slow(Duration::from_millis(100));
		let app = fake::router(&[&home], 10_000);
		let round = async || {
			let mut sessions = Vec::new();
			for _ in 0..20 {
				let (mut client, mut node) = passed_through(&app);
				sessions.push(tokio::spawn(async move {
					for _ in 0..50 {
						node.write_all(&refused(b'I')).await.unwrap();
						let mut got = vec![0; refused(b'I').len()];
						client.read_exact(&mut got).await.unwrap();
						assert_eq!(got, refused(b'I'));
					}
				}));
			}
			for s in sessions {
				s.await.unwrap();
			}
		};
		round().await;
		assert_eq!(home.asked(), 1);
		tokio::time::sleep(KEPT).await;
		round().await;
		assert_eq!(home.asked(), 2);
	}

	#[tokio::test]
	async fn no_answer_within_five_seconds_lets_the_refusal_pass() {
		let home = fake::Home::new().await;
		home.fence();
		home.slow(Duration::from_secs(30));
		let app = fake::router(&[&home], 10_000);
		let (mut client, mut node) = passed_through(&app);
		let began = Instant::now();
		node.write_all(&refused(b'I')).await.unwrap();
		let mut got = vec![0; refused(b'I').len()];
		client.read_exact(&mut got).await.unwrap();
		assert_eq!(got, refused(b'I'));
		assert!(began.elapsed() >= Duration::from_millis(4900));
		assert!(began.elapsed() < Duration::from_millis(5500));
		// Nor is a server that does not answer asked again at once.
		node.write_all(&refused(b'I')).await.unwrap();
		client.read_exact(&mut got).await.unwrap();
		assert!(began.elapsed() < Duration::from_millis(5700));
		assert_eq!(home.asked(), 1);
	}

	#[test]
	fn the_refusal_is_found_among_other_answers() {
		let row = Message::new(b'D', vec![b'E'; 300]).encode();
		let other = ErrorFields::error("42P01", "no such thing")
			.message()
			.encode();
		let before = [row, other].concat();
		assert_eq!(refusal_in(&before), None);
		let all = [before.clone(), refused(b'I')].concat();
		assert_eq!(refusal_in(&all), Some(before.len()));
		assert_eq!(refusal_in(&all[..before.len() + 20]), None);
	}
}
