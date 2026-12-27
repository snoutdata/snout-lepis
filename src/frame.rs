//! Message framing that survives `tokio::select!`.
//!
//! The router waits on the client and on several nodes at once. `wire::read_message` reads with
//! `read_exact`, which loses whatever it had read if the select picks another branch; this reader
//! keeps its bytes in its own buffer and fills it with `read_buf`, which is cancellation safe, so
//! a message is never torn.

use bytes::{Buf, BufMut, BytesMut};
use tokio::io::{AsyncRead, AsyncReadExt};

use crate::wire::{self, Message, WireError};

/// Postgres's own ceiling for one message.
pub const MAX_MESSAGE_LEN: usize = 1 << 30;
/// How far ahead of the bytes received the buffer grows for a long message.
const RESERVE_STEP: usize = 1 << 20;
/// A message longer than this that isn't here yet is read into a place of its own, which goes with it: the buffer, which
/// stays as long as the connection does, stays small.
const LONG: usize = 64 * 1024;

/// A long message, as far as it has arrived.
struct Long {
	tag: u8,
	body: Vec<u8>,
	len: usize,
}

pub struct FrameReader<R> {
	inner: R,
	buf: BytesMut,
	long: Option<Long>,
	/// The peer is a Postgres server, and it said its session is over (`of_server`).
	server: bool,
	over: bool,
	/// It refused a statement as read-only since `forget_refusal` (`fence.rs`).
	refused: bool,
}

impl<R: AsyncRead + Unpin> FrameReader<R> {
	pub fn new(inner: R) -> Self {
		FrameReader {
			inner,
			buf: BytesMut::with_capacity(16 * 1024),
			long: None,
			server: false,
			over: false,
			refused: false,
		}
	}

	/// A reader of a server's messages: after the session's last one (`wire::ends_the_session`) it
	/// reads as closed, whether or not the server closes the connection.
	pub fn of_server(inner: R) -> Self {
		FrameReader {
			server: true,
			..FrameReader::new(inner)
		}
	}

	/// Whether the server refused a statement as read-only and nobody has asked it why yet.
	pub fn refused(&self) -> bool {
		self.refused
	}

	pub fn forget_refusal(&mut self) {
		self.refused = false;
	}

	/// Returns once the server has ended its session; what it says meanwhile stays to be read.
	/// Cancellation safe.
	pub async fn ended(&mut self) {
		if self.long.is_some() {
			// In the middle of a row: it has not.
			std::future::pending::<()>().await;
		}
		if !self.over {
			crate::fence::ended(&mut self.inner, &mut self.buf).await;
		}
	}

	/// The stream underneath, for writing.
	pub fn get_mut(&mut self) -> &mut R {
		&mut self.inner
	}

	/// The next whole message. Cancellation safe.
	pub async fn next(&mut self) -> Result<Message, WireError> {
		loop {
			if let Some(m) = self.take()? {
				return Ok(m);
			}
			let read = match &mut self.long {
				Some(l) => {
					let left = l.len - l.body.len();
					if l.body.capacity() == l.body.len() {
						l.body.reserve_exact(left.min(RESERVE_STEP));
					}
					self.inner.read_buf(&mut (&mut l.body).limit(left)).await?
				}
				None if self.over => 0,
				None => self.inner.read_buf(&mut self.buf).await?,
			};
			if read == 0 {
				return Err(WireError::Io(std::io::Error::new(
					std::io::ErrorKind::UnexpectedEof,
					"connection closed",
				)));
			}
		}
	}

	/// A whole message already buffered, if there is one; never waits.
	pub fn take(&mut self) -> Result<Option<Message>, WireError> {
		if let Some(l) = self.long.take_if(|l| l.body.len() == l.len) {
			return Ok(Some(self.whole(l.tag, l.body)));
		}
		if self.long.is_some() || self.buf.len() < 5 {
			return Ok(None);
		}
		let len = u32::from_be_bytes([self.buf[1], self.buf[2], self.buf[3], self.buf[4]]) as usize;
		if !(4..=MAX_MESSAGE_LEN).contains(&len) {
			return Err(WireError::Protocol(format!(
				"message '{}' of {len} bytes",
				char::from(self.buf[0])
			)));
		}
		if self.buf.len() < len + 1 && len > LONG {
			let tag = self.buf[0];
			self.buf.advance(5);
			self.long = Some(Long {
				tag,
				body: self.buf.split().to_vec(),
				len: len - 4,
			});
			return Ok(None);
		}
		if self.buf.len() < len + 1 {
			// Room for what is announced, but never more than RESERVE_STEP ahead of the bytes
			// that have arrived: a header claiming 1 GB must not allocate 1 GB before the peer
			// has sent any of it (one such allocation failing aborts the process).
			self.buf
				.reserve((len + 1 - self.buf.len()).min(RESERVE_STEP));
			return Ok(None);
		}
		let tag = self.buf[0];
		self.buf.advance(5);
		let body = self.buf.split_to(len - 4).to_vec();
		Ok(Some(self.whole(tag, body)))
	}

	fn whole(&mut self, tag: u8, body: Vec<u8>) -> Message {
		let m = Message { tag, body };
		if self.server && wire::ends_the_session(&m) {
			self.over = true;
			self.buf.clear();
		}
		self.refused |= self.server && crate::fence::refused_as_read_only(&m);
		m
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn reads_messages_split_across_reads() {
		let a = Message::new(b'Q', b"select 1\0".to_vec()).encode();
		let b = Message::new(b'S', vec![]).encode();
		let mut all = a.clone();
		all.extend_from_slice(&b);
		let (mut tx, rx) = tokio::io::duplex(3);
		let writer = tokio::spawn(async move {
			use tokio::io::AsyncWriteExt;
			for chunk in all.chunks(2) {
				tx.write_all(chunk).await.unwrap();
			}
		});
		let mut r = FrameReader::new(rx);
		assert_eq!(r.next().await.unwrap().tag, b'Q');
		assert_eq!(r.next().await.unwrap().tag, b'S');
		writer.await.unwrap();
	}

	#[tokio::test]
	async fn a_servers_last_word_is_read_as_the_end_though_it_stays_connected() {
		let fatal = wire::shutting_down_message().encode();
		let (mut tx, rx) = tokio::io::duplex(1 << 16);
		tokio::io::AsyncWriteExt::write_all(&mut tx, &fatal)
			.await
			.unwrap();
		let mut r = FrameReader::of_server(rx);
		assert_eq!(r.next().await.unwrap().tag, b'E');
		assert!(r.take().unwrap().is_none());
		assert!(r.next().await.is_err());
		// A client's Execute has the same tag, and is only that.
		let execute = Message::new(b'E', fatal[5..].to_vec()).encode();
		let twice = [execute.clone(), execute].concat();
		let mut r = FrameReader::new(&twice[..]);
		assert_eq!(r.next().await.unwrap().tag, b'E');
		assert_eq!(r.next().await.unwrap().tag, b'E');
	}

	#[tokio::test]
	async fn a_long_message_between_two_short_ones() {
		let long: Vec<u8> = (0..3 * RESERVE_STEP + 7).map(|n| n as u8).collect();
		let fatal = wire::shutting_down_message();
		let all = [
			Message::new(b'S', vec![]).encode(),
			Message::new(b'D', long.clone()).encode(),
			fatal.encode(),
		]
		.concat();
		for server in [false, true] {
			let (mut tx, rx) = tokio::io::duplex(70_000);
			let sent = all.clone();
			let writer = tokio::spawn(async move {
				for chunk in sent.chunks(99_991) {
					let w = tokio::io::AsyncWriteExt::write_all(&mut tx, chunk);
					w.await.unwrap();
				}
			});
			let mut r = match server {
				true => FrameReader::of_server(rx),
				false => FrameReader::new(rx),
			};
			assert_eq!(r.next().await.unwrap().tag, b'S');
			// Left and taken up again, as `select!` does.
			let m = loop {
				tokio::select! {
					biased;
					m = r.next() => break m.unwrap(),
					() = tokio::task::yield_now() => {}
				}
			};
			assert!(m.tag == b'D' && m.body == long);
			assert_eq!(r.next().await.unwrap(), fatal);
			assert_eq!(r.over, server);
			assert!(r.buf.capacity() <= 16 * 1024);
			writer.await.unwrap();
		}
	}

	#[tokio::test]
	async fn a_long_header_does_not_allocate_ahead_of_its_bytes() {
		let mut header = vec![b'Q'];
		header.extend_from_slice(&(MAX_MESSAGE_LEN as u32).to_be_bytes());
		let mut r = FrameReader::new(&header[..]);
		assert!(r.next().await.is_err());
		assert!(r.buf.capacity() <= 16 * 1024);
		assert!(r.long.unwrap().body.capacity() <= RESERVE_STEP);
	}
}
