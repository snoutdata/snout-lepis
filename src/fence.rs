//! A statement refused as read-only (25006) in the moment of a planned switch.
//!
//! A guard's fence (L21, `guard/run.rs`) makes the old primary read-only and then ends its sessions. A
//! write that arrives in between is refused with 25006, which tells a driver nothing about connecting
//! again, while every other session of that moment is ended with FATAL 57P01, which does. So the router
//! asks the server that refused: is it fenced? Then this session is ended as the others are. A primary
//! that is read-only for a reason of its own (a project over its storage, a role or a transaction that
//! asked for it) and a server in recovery keep their 25006, and the session goes on.
//!
//! A project over its storage may be refused thousands of times a minute, so there is one question at a
//! time for each server, whoever needs it, and its answer holds for `KEPT`. A refusal waits `ASK` for it
//! at most, and passes as it is without one.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::backend;
use crate::config::NodeAddress;
use crate::frame::FrameReader;
use crate::scram::ClientCredential;
use crate::server::App;
use crate::wire::{self, ErrorFields, Message};

/// How long a refusal waits for the answer.
const ASK: Duration = Duration::from_secs(1);
/// How long an answer holds, no answer included.
const KEPT: Duration = Duration::from_secs(1);
/// Between two tries of one question: the fence ends the router's own session too, more than once.
const AGAIN: Duration = Duration::from_millis(30);

type Kept = Arc<tokio::sync::Mutex<Option<(Instant, bool)>>>;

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

	/// Whether the server is fenced now, or was within `KEPT`. False when it does not say in time.
	pub async fn fenced(&self) -> bool {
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
			let fenced = tokio::time::timeout(ASK, server.ask())
				.await
				.unwrap_or(false);
			*kept = Some((Instant::now(), fenced));
			fenced
		});
		matches!(tokio::time::timeout(ASK, asked).await, Ok(Ok(true)))
	}

	/// Asks until there is an answer.
	async fn ask(&self) -> bool {
		loop {
			match self.ask_once().await {
				Ok(fenced) => return fenced,
				Err(e) => {
					tracing::debug!(server = %self.address, "asking whether it is fenced: {e}")
				}
			}
			tokio::time::sleep(AGAIN).await;
		}
	}

	async fn ask_once(&self) -> Result<bool, String> {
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
		let mut b = backend::connect(&self.address, tls.as_ref(), &params, password)
			.await
			.map(|b| FrameReader::of_server(b.stream))
			.map_err(|e| e.to_string())?;
		let sql = "select current_setting('synchronous_standby_names') = 'lepis_fenced'";
		let rows = crate::live::one(&mut b, sql).await?;
		let _ = tokio::io::AsyncWriteExt::shutdown(b.get_mut()).await;
		let said = rows.first().and_then(|r| r.first().cloned().flatten());
		Ok(said.ok_or("no row")? == "t")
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
	let mut at = 0;
	while let Some(header) = out.get(at..at + 5) {
		let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
		let end = at + 1 + len;
		if header[0] == b'E'
			&& let Some(body) = out.get(at + 5..end)
			&& refused_as_read_only(&Message::new(b'E', body.to_vec()))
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
	async fn no_answer_within_a_second_lets_the_refusal_pass() {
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
		assert!(began.elapsed() < Duration::from_millis(1500));
		// Nor is a server that does not answer asked again at once.
		node.write_all(&refused(b'I')).await.unwrap();
		client.read_exact(&mut got).await.unwrap();
		assert!(began.elapsed() < Duration::from_millis(1700));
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
