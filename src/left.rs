//! A session on a server that is not the one any more.
//!
//! A server that dies or whose network goes away says nothing. What a session had sent it and was never
//! confirmed waits for as long as TCP tries again, about 15 minutes, and so does whoever waits for the
//! answer: the client, or one of this router's own questions, a two-phase commit's decision among them.
//! Meanwhile the follower (`follow.rs`) has found the new primary, or a data node's guard has written its
//! new address into the catalog, so it is known that nothing more will come.
//!
//! Every connection a session waits on is therefore told when its server is not the one any more
//! (`Watch::home`, `Watch::node`), and from then on reads as broken, `LAST_WORDS` later. There is no timer
//! on a server that stays: one that is slow, or that holds a COPY behind a lock, is left alone.

use std::io;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::backend::{Backend, BackendError, BoxStream};
use crate::catalog::Node;
use crate::config::Homes;
use crate::router;
use crate::server::App;
use crate::wire::{ErrorFields, Message, WireError};

/// What a server that still runs has for its own last words: a fence ends its sessions itself, and says
/// more exactly what became of each.
const LAST_WORDS: Duration = Duration::from_secs(1);

/// Why such a connection reads as broken.
#[derive(Debug)]
struct Left;

impl std::fmt::Display for Left {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		f.write_str("another server has taken its place")
	}
}

impl std::error::Error for Left {}

/// Whether a session's connection was given up because its server is not the one any more.
pub fn left(e: &WireError) -> bool {
	matches!(e, WireError::Io(e) if e.get_ref().is_some_and(|e| e.is::<Left>()))
}

/// Told when the server of a connection made now is not the one any more. Made before the connection, so
/// that a move meanwhile is not missed.
pub struct Watch(Pin<Box<dyn Future<Output = ()> + Send>>);

impl Watch {
	/// The home in use.
	pub fn home(app: &App) -> Watch {
		Watch::homes(&app.config.homes)
	}

	pub fn homes(homes: &Homes) -> Watch {
		let (homes, now) = (homes.clone(), homes.current());
		Watch(Box::pin(async move { homes.left(&now).await }))
	}

	/// A node of the catalog: another address for it. One that leaves the catalog is let finish.
	pub fn node(app: &App, node: &Node) -> Watch {
		if node.home {
			return Watch::home(app);
		}
		let (config, id) = (app.config.clone(), node.id);
		let at = config.address_of(node).ok().map(|a| (a.host, a.port));
		let mut catalog = app.catalog_changes();
		Watch(Box::pin(async move {
			loop {
				let now = (catalog.borrow_and_update().as_ref())
					.and_then(|c| config.address_of(c.nodes.get(&id)?).ok())
					.map(|a| (a.host, a.port));
				if now.is_some() && now != at {
					return;
				}
				if catalog.changed().await.is_err() {
					return std::future::pending().await;
				}
			}
		}))
	}

	/// What `making` a connection to the server came to, given up at once when the server is left meanwhile.
	pub async fn until_left<T>(
		&mut self,
		making: impl Future<Output = Result<T, BackendError>>,
	) -> Result<T, BackendError> {
		tokio::select! {
			biased;
			made = making => made,
			() = &mut self.0 => {
				// Told already; the next one to ask is told again.
				self.0 = Box::pin(std::future::ready(()));
				Err(BackendError::Unreachable(Left.to_string()))
			}
		}
	}

	/// A session `making`, watched from the first moment on.
	pub async fn session(
		mut self,
		making: impl Future<Output = Result<Backend, BackendError>>,
	) -> Result<Backend, BackendError> {
		let mut b = self.until_left(making).await?;
		b.stream = self.over(b.stream);
		Ok(b)
	}

	/// `stream`, which reads and writes as broken once its server is left.
	pub fn over(self, stream: BoxStream) -> BoxStream {
		Box::new(Session {
			inner: stream,
			left: Box::pin(async move {
				self.0.await;
				tokio::time::sleep(LAST_WORDS).await;
			}),
			told: Arc::new(Told {
				yes: AtomicBool::new(true),
				task: Mutex::new(Waker::noop().clone()),
			}),
			gone: false,
		})
	}
}

struct Session {
	inner: BoxStream,
	left: Pin<Box<dyn Future<Output = ()> + Send>>,
	told: Arc<Told>,
	gone: bool,
}

/// `Session::left` is asked once, and again only when it has something to say: asking takes a lock every
/// session of the router shares, and a session waits several times for each statement.
struct Told {
	yes: AtomicBool,
	/// Who waits for this session.
	task: Mutex<Waker>,
}

impl Wake for Told {
	fn wake(self: Arc<Self>) {
		self.yes.store(true, Ordering::Release);
		let task = self.task.lock().expect("who waits").clone();
		task.wake();
	}
}

impl Session {
	fn is_left(&mut self, cx: &mut Context<'_>) -> bool {
		// Who waits first, then the flag: a word in between is seen in the one or wakes the other.
		self.told
			.task
			.lock()
			.expect("who waits")
			.clone_from(cx.waker());
		if !self.told.yes.swap(false, Ordering::AcqRel) {
			return false;
		}
		let waker = Waker::from(self.told.clone());
		self.left
			.as_mut()
			.poll(&mut Context::from_waker(&waker))
			.is_ready()
	}

	/// `did` of the connection itself; only when that has to wait is it asked whether its server is left.
	fn unless_left<T>(
		&mut self,
		cx: &mut Context<'_>,
		did: impl FnOnce(Pin<&mut BoxStream>, &mut Context<'_>) -> Poll<io::Result<T>>,
	) -> Poll<io::Result<T>> {
		if !self.gone {
			if let Poll::Ready(done) = did(Pin::new(&mut self.inner), cx) {
				return Poll::Ready(done);
			}
			if !self.is_left(cx) {
				return Poll::Pending;
			}
			self.gone = true;
		}
		Poll::Ready(Err(io::Error::new(io::ErrorKind::ConnectionReset, Left)))
	}
}

impl AsyncRead for Session {
	fn poll_read(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &mut ReadBuf<'_>,
	) -> Poll<io::Result<()>> {
		self.unless_left(cx, |s, cx| s.poll_read(cx, buf))
	}
}

impl AsyncWrite for Session {
	fn poll_write(
		mut self: Pin<&mut Self>,
		cx: &mut Context<'_>,
		buf: &[u8],
	) -> Poll<io::Result<usize>> {
		self.unless_left(cx, |s, cx| s.poll_write(cx, buf))
	}

	fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		self.unless_left(cx, |s, cx| s.poll_flush(cx))
	}

	fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
		self.unless_left(cx, |s, cx| s.poll_shutdown(cx))
	}
}

/// What a client is told whose session's server is not the one any more: FATAL 08007 when a commit was
/// under way, which may have happened, else 08006.
pub fn ended_message(committing: bool) -> Message {
	if committing {
		return ErrorFields::fatal(
			"08007",
			"the database moved to another server while a commit was under way, so it is not known whether it was committed",
		)
		.with_hint("Connect again and check whether the transaction's changes are there before retrying it.")
		.message();
	}
	ErrorFields::fatal(
		"08006",
		"the database moved to another server, and the one this session was on does not answer",
	)
	.with_hint(format!("Connect again and retry. {}", router::SENT_ALONE))
	.message()
}

/// What the client has sent since the server last said it is ready, as far as it takes to see a COMMIT in
/// it: the pass-through relays bytes and reads no statement.
#[derive(Default)]
pub struct Sent {
	last: Vec<u8>,
	answered: bool,
}

/// A COMMIT is short, and what follows a long first message is not looked at.
const LOOKED_AT: usize = 4096;

impl Sent {
	pub fn client_sent(&mut self, bytes: &[u8]) {
		if std::mem::take(&mut self.answered) {
			self.last.clear();
		}
		let room = LOOKED_AT.saturating_sub(self.last.len()).min(bytes.len());
		self.last.extend_from_slice(&bytes[..room]);
	}

	/// The server's ReadyForQuery.
	pub fn answered(&mut self) {
		self.answered = true;
	}

	/// Whether a COMMIT was sent and is not answered.
	pub fn committing(&self) -> bool {
		!self.answered && commits(&self.last)
	}
}

/// Whether a COMMIT is among the messages of `sent`. Yes too for a statement longer than what was kept.
fn commits(mut sent: &[u8]) -> bool {
	while let Some(header) = sent.get(..5) {
		let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
		let statement = matches!(header[0], b'Q' | b'P');
		let Some(body) = sent.get(5..(1 + len).max(5)) else {
			return statement;
		};
		let sql = match header[0] {
			b'Q' => router::cstr(body),
			b'P' => router::parse_parse(body).map_or(String::new(), |(_, sql)| sql),
			_ => String::new(),
		};
		if statement && commits_text(&sql) {
			return true;
		}
		sent = &sent[5 + body.len()..];
	}
	false
}

fn commits_text(sql: &str) -> bool {
	use pg_query::NodeEnum;
	use pg_query::protobuf::TransactionStmtKind::TransStmtCommit;
	crate::parse::parse(sql).is_ok_and(|p| {
		(p.protobuf.stmts.iter())
			.filter_map(|s| s.stmt.as_ref()?.node.as_ref())
			.any(|n| matches!(n, NodeEnum::TransactionStmt(t) if t.kind == TransStmtCommit as i32))
	})
}

#[cfg(test)]
mod tests {
	use std::sync::Arc;
	use std::time::Instant;

	use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

	use super::*;
	use crate::live::fake;
	use crate::server::Shutdown;
	use crate::session::relay;
	use crate::wire::{self, Body};

	/// Two homes, a client passed through to a session on the first, and that server's side.
	async fn session() -> (Arc<App>, DuplexStream, DuplexStream) {
		let homes = [fake::Home::new().await, fake::Home::new().await];
		let app = fake::router(&[&homes[0], &homes[1]], 10_000);
		let (client, router_side) = tokio::io::duplex(1 << 16);
		let (node_side, node) = tokio::io::duplex(1 << 10);
		tokio::spawn(relay(
			Box::new(router_side),
			Watch::home(&app).over(Box::new(node_side)),
			crate::fence::Server::home(&app, app.config.home()),
			Shutdown::never(),
		));
		(app, client, node)
	}

	/// What the client is told once the home has moved, and how long after.
	async fn told(app: &App, client: &mut DuplexStream) -> (Vec<u8>, Duration) {
		let from = Instant::now();
		app.config.homes.set(1);
		let mut got = Vec::new();
		tokio::time::timeout(Duration::from_secs(3), client.read_to_end(&mut got))
			.await
			.expect("the session is still open")
			.unwrap();
		(got, from.elapsed())
	}

	fn ready(status: u8) -> Vec<u8> {
		Body::new().byte(status).message(b'Z').encode()
	}

	#[tokio::test]
	async fn a_session_on_a_silent_home_ends_when_the_home_has_moved_and_not_before() {
		let parse = |sql: &str| Body::new().cstr("").cstr(sql).bytes(&[0, 0]).message(b'P');
		let long = format!("insert into t values ('{}')", "x".repeat(200_000));
		for (sent, committing) in [
			(None, false),
			(Some(wire::query("select 1")), false),
			(Some(wire::query("insert into t values ('commit')")), false),
			(Some(wire::query("COMMIT")), true),
			(
				Some(wire::query("begin; insert into t values (1); end")),
				true,
			),
			(Some(parse("commit")), true),
			// More than the connection takes: the write itself waits.
			(Some(wire::query(&long)), true),
		] {
			let (app, mut client, mut node) = session().await;
			let what = sent
				.as_ref()
				.map(|m| router::cstr(&m.body[..m.body.len().min(60)]));
			// A COMMIT that was answered is not under way.
			let commit = wire::query("commit").encode();
			client.write_all(&commit).await.unwrap();
			node.read_exact(&mut vec![0; commit.len()]).await.unwrap();
			node.write_all(&ready(b'I')).await.unwrap();
			let mut first = [0; 6];
			client.read_exact(&mut first).await.unwrap();
			let (mut from_app, mut to_app) = tokio::io::split(client);
			let writer = sent.map(|m| {
				tokio::spawn(async move {
					let _ = to_app.write_all(&m.encode()).await;
					to_app
				})
			});
			let mut one = [0; 1];
			let early = tokio::time::timeout(Duration::from_millis(1500), from_app.read(&mut one));
			assert!(
				early.await.is_err(),
				"{what:?}: ended with its server there"
			);
			let from = Instant::now();
			app.config.homes.set(1);
			let mut got = Vec::new();
			tokio::time::timeout(Duration::from_secs(3), from_app.read_to_end(&mut got))
				.await
				.unwrap_or_else(|_| panic!("{what:?}: the session is still open"))
				.unwrap();
			assert_eq!(got, ended_message(committing).encode(), "{what:?}");
			assert!(
				from.elapsed() >= LAST_WORDS,
				"{what:?}: no time for a last word"
			);
			drop((writer, node));
		}
	}

	#[tokio::test]
	async fn a_home_that_still_runs_has_the_last_word() {
		let (app, mut client, mut node) = session().await;
		client
			.write_all(&wire::query("select 1").encode())
			.await
			.unwrap();
		let word = crate::fence::ended_message().encode();
		let theirs = word.clone();
		let kept = tokio::spawn(async move {
			tokio::time::sleep(Duration::from_millis(300)).await;
			node.write_all(&theirs).await.unwrap();
			node
		});
		let (got, after) = told(&app, &mut client).await;
		assert_eq!(got, word);
		assert!(after < LAST_WORDS);
		drop(kept.await);
	}

	#[tokio::test]
	async fn a_message_cut_in_the_middle_is_followed_by_nothing() {
		let (app, mut client, mut node) = session().await;
		client
			.write_all(&wire::query("select 1").encode())
			.await
			.unwrap();
		let half = &Message::new(b'D', vec![7; 100]).encode()[..50];
		node.write_all(half).await.unwrap();
		let (got, _) = told(&app, &mut client).await;
		assert_eq!(got, half);
	}

	#[tokio::test]
	async fn a_data_node_is_left_when_it_has_another_address_and_not_when_the_catalog_changes() {
		use crate::catalog::{Catalog, NodeId, NodeState};
		let home = fake::Home::new().await;
		let app = fake::router(&[&home], 10_000);
		let node = |id: i32, port: u16| Node {
			id: NodeId(id),
			name: format!("n{id}"),
			host: "10.0.0.1".into(),
			port,
			dbname: "app".into(),
			sslmode: crate::config::SslMode::Disable,
			home: false,
			state: NodeState::Active,
			server_version_num: None,
			pod: None,
		};
		let load = |nodes: &[Node]| {
			let mut c = Catalog::default();
			c.nodes.extend(nodes.iter().map(|n| (n.id, n.clone())));
			app.set_catalog(Some(c));
		};
		load(&[node(2, 1), node(3, 1)]);
		let mut watch = Watch::node(&app, &node(2, 1)).0;
		let mut left = async || {
			tokio::time::timeout(Duration::from_millis(50), &mut watch)
				.await
				.is_ok()
		};
		assert!(!left().await);
		// Another node's address, one node more, the node gone from the catalog, and back as it was.
		for nodes in [
			vec![node(2, 1), node(3, 9), node(4, 1)],
			vec![node(3, 9)],
			vec![node(2, 1)],
		] {
			load(&nodes);
			assert!(!left().await, "{nodes:?}");
		}
		app.set_catalog(None);
		assert!(!left().await, "no catalog");
		load(&[node(2, 9)]);
		assert!(left().await, "it has another address");
	}

	#[tokio::test]
	async fn a_login_on_a_silent_home_is_let_in_by_the_new_one_when_the_home_moves() {
		// It takes connections and never answers.
		let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let new = fake::Home::new().await;
		let app = fake::router_of(&[&silent.local_addr().unwrap().to_string(), &new.address]);
		let making = Watch::home(&app).session(async {
			let home = app.config.home();
			let password = crate::scram::ClientCredential::Password("x".into());
			let user = [("user".to_string(), "app".to_string())];
			crate::backend::connect(&home, None, &user, password).await
		});
		let asked = async {
			tokio::time::sleep(Duration::from_millis(300)).await;
			app.config.homes.set(1);
		};
		let from = Instant::now();
		let (made, ()) = tokio::join!(making, asked);
		assert!(matches!(made, Err(BackendError::Unreachable(_))));
		assert!(from.elapsed() < Duration::from_secs(1));
		// The lookup of a password likewise, which goes on at the new home by itself.
		new.verifier(&crate::scram::Verifier::from_password("x", b"the new salt", 4096).encode());
		app.config.homes.set(0);
		let asked = tokio::spawn({
			let app = app.clone();
			async move { app.verifiers.verifier("app").await.map(|v| v.0.salt) }
		});
		tokio::time::sleep(Duration::from_millis(300)).await;
		app.config.homes.set(1);
		let salt = tokio::time::timeout(Duration::from_secs(1), asked).await;
		assert_eq!(
			salt.expect("it still waits").unwrap().unwrap(),
			b"the new salt"
		);
	}

	#[tokio::test]
	async fn one_of_our_own_questions_ends_too() {
		let homes = [fake::Home::new().await, fake::Home::new().await];
		let app = fake::router(&[&homes[0], &homes[1]], 10_000);
		let (ours, _silent) = tokio::io::duplex(1 << 10);
		let mut b = Backend {
			stream: Watch::home(&app).over(Box::new(ours)),
			pid: 1,
			key: Vec::new(),
			minor: 0,
			opening: Vec::new(),
			ready: Message::new(b'Z', vec![b'I']),
		};
		let asked = tokio::spawn(async move { b.simple("commit prepared 'x'").await });
		tokio::time::sleep(Duration::from_millis(200)).await;
		assert!(!asked.is_finished());
		app.config.homes.set(1);
		let said = tokio::time::timeout(Duration::from_secs(3), asked).await;
		let said = said.expect("it still waits").unwrap();
		assert!(matches!(said, Err(BackendError::Unreachable(_))));
	}
}
