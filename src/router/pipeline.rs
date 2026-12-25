//! What a client sends before it was answered: a Flush, and a COPY's rows.
//!
//! **Flush** (`H`) asks for the answers so far without ending what Sync ends. asyncpg prepares every
//! statement so, and psycopg's pipeline reads its rows so. A node is sent a Sync in its place, whose
//! ReadyForQuery the client is not told: a node at a Sync is one the session can leave for another.
//! Where the batch only parsed, described or closed statements, or the client has a transaction block
//! open, a Sync ends nothing. Elsewhere it would commit what one Postgres still counts as one
//! transaction, up to the client's own Sync; there Lepis opens a block of its own (`own_block`), which
//! that Sync commits, on every node it reached, or rolls back if anything in it failed. After an error
//! the client's messages up to its Sync are dropped, as Postgres drops them. Nothing behind a Flush is
//! sent before its answer: it may be an error.
//!
//! **A COPY's rows** may come right after the COPY, before a node said it takes them (pgx does this).
//! They wait in the queue, in their place, until it says so, or until it is clear that no COPY runs,
//! when they are dropped, as Postgres does. Past `HELD_MAX` bytes waiting, the client is not read.

use super::*;

/// Bytes of COPY rows that wait for a node's go-ahead before the client is no longer read.
pub(super) const HELD_MAX: usize = 1 << 20;

/// A batch whose ReadyForQuery is not the client's.
#[derive(Clone, Copy, Default)]
pub(super) struct Flushing {
	/// It was answered with an error.
	pub(super) failed: bool,
	/// The client's own Sync (or simple Query) was in it: Lepis's own block ends with it.
	ends: bool,
}

/// What `in_pipeline` makes of the batch whose turn it is.
pub(super) enum Turned {
	/// Plan it and send it.
	Go(Vec<Message>),
	/// Nothing is left to do for it.
	Done,
	/// Not before what is in flight has been answered.
	Wait(Vec<Message>),
}

/// Takes the CommandComplete of a COMMIT or ROLLBACK off the end of `out`, and nothing else: a notice
/// before it, or the error that came in its place, is for the client.
fn drop_completion(out: &mut Vec<u8>) {
	for tag in ["COMMIT", "ROLLBACK"] {
		if out.ends_with(&Body::new().cstr(tag).message(b'C').encode()) {
			out.truncate(out.len() - (tag.len() + 6));
			return;
		}
	}
}

impl Router {
	/// One message of the client's, into the batch it belongs to.
	pub(super) fn enqueue(&mut self, m: Message) {
		match m.tag {
			b'Q' | b'F' | b'c' | b'f' => self.queued.push_back(vec![m]),
			b'd' => {
				self.held += m.body.len();
				self.queued.push_back(vec![m]);
			}
			b'S' | b'H' => {
				self.batch.push(m);
				let b = std::mem::take(&mut self.batch);
				self.queued.push_back(b);
			}
			_ => self.batch.push(m),
		}
	}

	/// One message of a COPY that runs on `node`.
	pub(super) async fn copy_to(&mut self, node: NodeId, m: Message) -> Result<(), WireError> {
		if matches!(m.tag, b'c' | b'f') {
			self.copy_in = None;
		}
		self.send(node, &[m]).await
	}

	/// One message of a COPY Lepis splits across nodes.
	pub(super) async fn copy_across(&mut self, m: Message) -> Result<(), WireError> {
		self.copy_message(m).await?;
		self.answered_here().await
	}

	/// A COPY's rows to the COPY that takes them, and a Flush as the Sync that stands for it.
	pub(super) async fn in_pipeline(
		&mut self,
		mut batch: Vec<Message>,
	) -> Result<Turned, WireError> {
		let copying = self.copy_split.is_some() || self.copy_in.is_some();
		if let [m] = batch.as_slice()
			&& (matches!(m.tag, b'd' | b'c' | b'f') || (copying && matches!(m.tag, b'H' | b'S')))
		{
			if !copying && !self.inflight.is_empty() {
				// The COPY they are for may be among what is in flight.
				return Ok(Turned::Wait(batch));
			}
			let m = batch.remove(0);
			if m.tag == b'd' {
				self.held -= m.body.len();
			}
			if self.copy_split.is_some() {
				self.copy_across(m).await?;
			} else if let Some(node) = self.copy_in {
				self.copy_to(node, m).await?;
			}
			// With no COPY running they are ignored, as Postgres does.
			return Ok(Turned::Done);
		}
		if self.flushing.is_some() {
			// The flushed batch itself, waiting for its turn, or one behind it: if the flushed one
			// fails, nothing behind it may run.
			return Ok(if self.inflight.is_empty() {
				Turned::Go(batch)
			} else {
				Turned::Wait(batch)
			});
		}
		let flush = batch.last().is_some_and(|m| m.tag == b'H');
		if !flush && !self.own_block {
			return Ok(Turned::Go(batch));
		}
		if !self.inflight.is_empty() {
			return Ok(Turned::Wait(batch));
		}
		if let [m] = batch.as_slice()
			&& matches!(m.tag, b'H' | b'S')
		{
			if !flush {
				self.end_own_block(true).await?;
			}
			return Ok(Turned::Done);
		}
		if flush {
			batch.pop();
			batch.push(Message::new(b'S', vec![]));
		}
		if self.opens_block(&batch) {
			// From here on the block is the client's.
			self.own_block = false;
			if !flush {
				return Ok(Turned::Go(batch));
			}
		} else if !self.in_tx() && batch.iter().any(|m| matches!(m.tag, b'B' | b'E')) {
			self.own_block = true;
			self.unbound_begin = Some("BEGIN".into());
		}
		// The answers before it leave now, so what `out` holds after it is its own.
		self.flush_client().await?;
		self.flushing = Some(Flushing {
			failed: false,
			ends: !flush,
		});
		Ok(Turned::Go(batch))
	}

	/// Whether a transaction block the client opens in this batch is open after it.
	fn opens_block(&self, batch: &[Message]) -> bool {
		let mut open = false;
		for sql in self.batch_statements(batch).unwrap_or_default() {
			if let Ok(stmts) = &*self.analyze(&sql) {
				for s in stmts {
					match s.tx {
						Some(TxVerb::Begin) => open = true,
						Some(TxVerb::Commit | TxVerb::Rollback) => open = false,
						_ => {}
					}
				}
			}
		}
		open
	}

	/// The end of Lepis's own block, at the client's Sync: committed on every node it reached, or
	/// rolled back. The client is told what stopped the commit, if anything did, and is ready.
	async fn end_own_block(&mut self, commit: bool) -> Result<(), WireError> {
		self.own_block = false;
		// Unless a COMMIT or ROLLBACK of the client's own ended it before.
		if self.in_tx() {
			// As `end_tx` answers an Execute of COMMIT, without the completion nobody asked for.
			self.end_tx(commit, &[execute_message()]).await?;
			drop_completion(&mut self.out);
		}
		self.local(&[], b'I')
	}

	/// The client's Sync after an error it was told at a Flush.
	pub(super) async fn sync_after_error(&mut self) -> Result<(), WireError> {
		if self.own_block {
			self.end_own_block(false).await
		} else {
			self.local(&[], self.tx_status_now())
		}
	}

	/// `flush_answered` for a batch Lepis answered itself, once it has: all of `out` is its answer.
	pub(super) async fn answered_here(&mut self) -> Result<(), WireError> {
		if self.copy_split.is_some() {
			return Ok(());
		}
		let Some(mut f) = self.flushing.take() else {
			return Ok(());
		};
		if let Some(at) = last_ready(&self.out) {
			self.out.truncate(at);
		}
		let mut at = 0;
		while let Some(h) = self.out.get(at..at + 5) {
			f.failed |= h[0] == b'E';
			at += 1 + u32::from_be_bytes([h[1], h[2], h[3], h[4]]) as usize;
		}
		self.flush_answered(f).await
	}

	/// A batch whose ReadyForQuery is not the client's has its answer. An error drops the client's
	/// messages up to its own Sync, which is answered here: the node has had one.
	pub(super) async fn flush_answered(&mut self, f: Flushing) -> Result<(), WireError> {
		self.flush_due = true;
		if f.ends {
			return self.end_own_block(!f.failed).await;
		}
		if !f.failed {
			return Ok(());
		}
		let mut rest: VecDeque<Message> = self.queued.drain(..).flatten().collect();
		rest.extend(self.batch.drain(..));
		self.held = 0;
		match rest.iter().position(|m| m.tag == b'S') {
			Some(at) => {
				rest.drain(..=at);
				self.sync_after_error().await?;
			}
			None => {
				rest.clear();
				self.skip_until_sync = true;
			}
		}
		rest.into_iter().for_each(|m| self.enqueue(m));
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::time::Duration;
	use tokio::io::DuplexStream;

	/// A routed session between a client and a node made of in-memory pipes. The node answers as
	/// Postgres does, a statement naming `nothing` with an error, and says what it was sent.
	fn session() -> (Reader, tokio::sync::mpsc::UnboundedReceiver<String>) {
		session_on("127.0.0.1:1")
	}

	/// The same, with the node's address for what the router asks it on a connection of its own.
	fn session_on(address: &str) -> (Reader, tokio::sync::mpsc::UnboundedReceiver<String>) {
		let (_, client, told) = session_of(address);
		(client, told)
	}

	/// The same, with the router. `homes`: the node's address, and any other copy's after it.
	fn session_of(
		homes: &str,
	) -> (
		Arc<App>,
		Reader,
		tokio::sync::mpsc::UnboundedReceiver<String>,
	) {
		let address = homes.split(',').next().unwrap();
		use crate::catalog::NodeState;
		use crate::config::{Config, SslMode};
		let config: HashMap<String, String> = [
			("LEPIS_HOMES", homes),
			("LEPIS_HOME_SSLMODE", "disable"),
			("LEPIS_SERVICE_USER", "postgres"),
			("LEPIS_SERVICE_PASSWORD", "x"),
			("LEPIS_SESSION_ROLES", "app"),
		]
		.into_iter()
		.map(|(k, v)| (k.to_string(), v.to_string()))
		.collect();
		let app = App::new(Config::from_map(&config).unwrap()).unwrap();
		let mut c = Catalog {
			epoch: 1,
			..Default::default()
		};
		c.nodes.insert(
			NodeId(1),
			Node {
				id: NodeId(1),
				name: "n1".into(),
				host: "127.0.0.1".into(),
				port: address.rsplit_once(':').unwrap().1.parse().unwrap(),
				dbname: "app".into(),
				sslmode: SslMode::Disable,
				home: true,
				state: NodeState::Active,
				server_version_num: Some(190_000),
				pod: None,
			},
		);
		app.set_catalog(Some(c.clone()));
		app.freshness.heard(std::time::Instant::now());
		let (client, router_side) = tokio::io::duplex(1 << 16);
		let (node_side, node) = tokio::io::duplex(1 << 16);
		let home = Backend {
			stream: crate::left::Watch::home(&app).over(Box::new(node_side)),
			pid: 7,
			key: vec![0; 4],
			minor: 0,
			opening: Vec::new(),
			ready: Body::new().byte(b'I').message(b'Z'),
		};
		let router = Router::new(
			app.clone(),
			Arc::new(c),
			ClientSecret::from_password("x", b"salt", 4096),
			vec![("user".into(), "app".into())],
			Box::new(router_side),
			home,
			None,
			NodeId(1),
			1,
			vec![0; 4],
		);
		tokio::spawn(router.run());
		let (tell, told) = tokio::sync::mpsc::unbounded_channel();
		tokio::spawn(postgres(node, tell));
		(app, FrameReader::new(Box::new(client)), told)
	}

	async fn postgres(node: DuplexStream, tell: tokio::sync::mpsc::UnboundedSender<String>) {
		let mut r = FrameReader::new(node);
		let (mut out, mut status) = (Vec::new(), b'I');
		let (mut failed, mut copying, mut refuse) = (false, false, false);
		while let Ok(m) = r.next().await {
			let text = String::from_utf8_lossy(&m.body).to_lowercase();
			if !text.contains("current_schemas") {
				let _ = tell.send(match m.tag {
					b'Q' => text.trim_end_matches('\0').to_string(),
					t => char::from(t).to_string(),
				});
			}
			let mut say = |m: Message| put_message(&mut out, &m);
			let error = || ErrorFields::error("42P01", "no such thing").message();
			let read_only = || {
				ErrorFields::error("25006", "cannot execute INSERT in a read-only transaction")
					.message()
			};
			let ready = |s: u8| Body::new().byte(s).message(b'Z');
			match m.tag {
				b'd' => {}
				b'f' if copying => {
					copying = false;
					say(error());
					say(ready(status));
				}
				b'c' if copying => {
					copying = false;
					say(Body::new().cstr("COPY 2").message(b'C'));
					say(ready(status));
				}
				b'S' if !copying => {
					if std::mem::take(&mut failed) && status == b'T' {
						status = b'E';
					}
					say(ready(status));
				}
				_ if failed => {}
				b'Q' if text.contains("nothing") => {
					if status == b'T' {
						status = b'E';
					}
					say(error());
					say(ready(status));
				}
				b'Q' if text.contains("refused") => {
					if status == b'T' {
						status = b'E';
					}
					say(read_only());
					say(ready(status));
					if text.contains("then ended") {
						let refused = std::mem::take(&mut out);
						r.get_mut().write_all(&refused).await.unwrap();
						tokio::time::sleep(Duration::from_millis(100)).await;
						let last = crate::fence::ended_message().encode();
						r.get_mut().write_all(&last).await.unwrap();
						std::future::pending::<()>().await;
					}
				}
				// Its server is gone without a word.
				_ if text.contains("silent") => std::future::pending::<()>().await,
				// Ended by a fence, and stuck on its way out: its last word, and its connection stays
				// open (dropping a temp table waits for a standby that never comes).
				b'Q' if text.contains("fenced") => {
					let last = if text.contains("commit") {
						Body::new()
							.byte(b'S')
							.cstr("WARNING")
							.byte(b'C')
							.cstr("57P01")
							.byte(b'M')
							.cstr("canceling the wait for synchronous replication and terminating connection due to administrator command")
							.byte(0)
							.message(b'N')
					} else {
						ErrorFields::fatal(
							"57P01",
							"terminating connection due to administrator command",
						)
						.message()
					};
					r.get_mut().write_all(&last.encode()).await.unwrap();
					std::future::pending::<()>().await;
				}
				b'Q' if text.contains("copy") => {
					copying = true;
					// The go-ahead takes a moment: what the client sent meanwhile must wait.
					tokio::time::sleep(Duration::from_millis(30)).await;
					say(Body::new().byte(1).bytes(&[0, 1, 0, 1]).message(b'G'));
				}
				b'Q' => {
					if text.contains("begin") {
						status = b'T';
					} else if text.contains("commit") || text.contains("rollback") {
						status = b'I';
					}
					let verb = text.trim_end_matches('\0').to_uppercase();
					if matches!(verb.as_str(), "BEGIN" | "COMMIT" | "ROLLBACK") {
						say(Body::new().cstr(&verb).message(b'C'));
					} else {
						say(data_row(&[Some(b"public".to_vec())]));
						say(Body::new().cstr("SELECT 1").message(b'C'));
					}
					say(ready(status));
				}
				b'P' if text.contains("nothing") => {
					failed = true;
					say(error());
				}
				b'P' => {
					if text.contains("begin") {
						status = b'T';
					}
					refuse = text.contains("refused");
					say(Message::new(b'1', vec![]));
				}
				b'B' => say(Message::new(b'2', vec![])),
				b'D' => {
					say(parameter_description(&[]));
					say(Field::message(&[Field::text("x")], |_| 0));
				}
				b'E' if refuse => {
					failed = true;
					say(read_only());
				}
				b'E' => {
					say(data_row(&[Some(b"1".to_vec())]));
					say(Body::new().cstr("SELECT 1").message(b'C'));
				}
				_ => {}
			}
			// Postgres writes when its buffer fills, at a Flush, or when it waits for the client.
			if (matches!(m.tag, b'H' | b'S' | b'Q') || matches!(m.tag, b'c' | b'f'))
				&& r.get_mut()
					.write_all(&std::mem::take(&mut out))
					.await
					.is_err()
			{
				return;
			}
		}
	}

	fn named(name: &str, sql: &str) -> Message {
		parse_message_named(name, sql, &[])
	}
	fn describe(name: &str) -> Message {
		Body::new().byte(b'S').cstr(name).message(b'D')
	}
	fn bind(name: &str) -> Message {
		Message::new(b'B', rename_bind(&bind_message(&[], &[], &[]).body, name))
	}
	fn just(tag: u8) -> Message {
		Message::new(tag, vec![])
	}
	async fn say(c: &mut Reader, msgs: &[Message]) {
		let mut b = Vec::new();
		msgs.iter().for_each(|m| put_message(&mut b, m));
		c.get_mut().write_all(&b).await.unwrap();
	}
	/// The tags the client is sent until `last`, or until nothing comes for a while.
	async fn told(c: &mut Reader, last: u8) -> String {
		let mut tags = String::new();
		while let Ok(m) = tokio::time::timeout(Duration::from_secs(2), c.next()).await {
			let m = m.expect("the session stands");
			let tag = m.tag;
			if tag == b'E' {
				eprintln!("{:?}", wire::parse_error_fields(&m.body));
			}
			tags.push(char::from(tag));
			if tag == last {
				return tags;
			}
		}
		tags + " and nothing more"
	}

	#[tokio::test]
	async fn a_session_its_node_ended_is_closed_though_the_nodes_connection_stays_open() {
		// As when the node closes the connection; a commit that was waiting for its standby is in doubt.
		for (sql, code) in [
			("select 'fenced'", "08006"),
			("select 'fenced in a commit'", "08007"),
		] {
			let (mut c, _) = session();
			say(&mut c, &[wire::query(sql)]).await;
			let mut codes = Vec::new();
			let closed = tokio::time::timeout(Duration::from_secs(3), async {
				while let Ok(m) = c.next().await {
					assert_eq!(m.tag, b'E', "{sql}: '{}'", char::from(m.tag));
					codes.extend(
						wire::parse_error_fields(&m.body)
							.into_iter()
							.filter(|(k, _)| *k == b'C')
							.map(|(_, v)| v),
					);
				}
			})
			.await;
			assert!(
				closed.is_ok(),
				"{sql}: told {codes:?}, and the session is still open"
			);
			assert_eq!(codes.first().map(String::as_str), Some(code), "{sql}");
		}
	}

	/// Every way to send a write: alone or in a transaction, simple, prepared, or up to a Flush.
	fn writes() -> Vec<(&'static str, Vec<Message>)> {
		let sql = "insert into refused values (1)";
		let begin = || wire::query("begin");
		let prepared = |end| vec![named("w", sql), bind("w"), execute_message(), just(end)];
		vec![
			("simple", vec![wire::query(sql)]),
			("simple in a transaction", vec![begin(), wire::query(sql)]),
			("prepared", prepared(b'S')),
			(
				"prepared in a transaction",
				[vec![begin()], prepared(b'S')].concat(),
			),
			("prepared, with a Flush", prepared(b'H')),
		]
	}

	#[tokio::test]
	async fn a_write_refused_by_a_fenced_node_ends_the_session_as_the_fence_does() {
		let home = crate::live::fake::Home::new().await;
		home.fence();
		for (way, sent) in writes() {
			let (mut c, _) = session_on(&home.address);
			say(&mut c, &sent).await;
			let mut errors = Vec::new();
			let closed = tokio::time::timeout(Duration::from_secs(3), async {
				while let Ok(m) = c.next().await {
					if m.tag == b'E' {
						errors.push(wire::parse_error_fields(&m.body));
					} else {
						assert!(errors.is_empty(), "{way}: '{}' after it", char::from(m.tag));
					}
				}
			})
			.await;
			let ended = wire::parse_error_fields(&crate::fence::ended_message().body);
			assert_eq!(errors, [ended], "{way}");
			assert!(closed.is_ok(), "{way}: the session is still open");
		}
	}

	#[tokio::test]
	async fn a_session_its_node_ends_after_the_refusal_is_ended_with_no_answer_at_all() {
		let home = crate::live::fake::Home::new().await;
		home.fence();
		home.slow(Duration::from_secs(30));
		let (mut c, _) = session_on(&home.address);
		let from = std::time::Instant::now();
		say(&mut c, &[wire::query("select 'refused, then ended'")]).await;
		let mut errors = Vec::new();
		let closed = tokio::time::timeout(Duration::from_secs(3), async {
			while let Ok(m) = c.next().await {
				if m.tag == b'E' {
					errors.push(wire::parse_error_fields(&m.body));
				}
			}
		})
		.await;
		let ended = wire::parse_error_fields(&crate::fence::ended_message().body);
		assert_eq!(errors, [ended]);
		assert!(closed.is_ok(), "the session is still open");
		assert!(from.elapsed() < Duration::from_millis(1000));
	}

	#[tokio::test]
	async fn a_session_whose_silent_node_was_replaced_ends_and_says_whether_a_commit_was_under_way()
	{
		for (sent, committing) in [
			(vec![], false),
			(vec![wire::query("select 'silent'")], false),
			(vec![wire::query("begin; select 'silent'; commit")], true),
			(
				vec![wire::query("commit"), wire::query("select 'silent'")],
				false,
			),
			(
				vec![named("", "select 'silent'"), bind(""), just(b'S')],
				false,
			),
		] {
			let (app, mut c, _) = session_of("127.0.0.1:1,127.0.0.1:2");
			say(&mut c, &sent).await;
			let what = sent.iter().map(|m| cstr(&m.body)).collect::<Vec<_>>();
			let mut errors = Vec::new();
			let early = tokio::time::timeout(Duration::from_millis(1500), async {
				while c.next().await.is_ok() {}
			});
			assert!(early.await.is_err(), "{what:?}: ended with its node there");
			app.config.homes.set(1);
			let closed = tokio::time::timeout(Duration::from_secs(3), async {
				while let Ok(m) = c.next().await {
					if m.tag == b'E' {
						errors.push(m);
					}
				}
			});
			assert!(closed.await.is_ok(), "{what:?}: the session is still open");
			let ended = crate::left::ended_message(committing);
			assert_eq!(errors, [ended], "{what:?}");
		}
	}

	#[tokio::test]
	async fn a_write_refused_by_a_read_only_project_is_told_so_and_the_session_goes_on() {
		let home = crate::live::fake::Home::new().await;
		home.read_only();
		for (way, sent) in writes() {
			let (mut c, mut node) = session_on(&home.address);
			say(&mut c, &sent).await;
			let mut errors = Vec::new();
			let mut readies = sent.iter().filter(|m| matches!(m.tag, b'Q' | b'S')).count();
			while readies > 0 || errors.is_empty() {
				let next = tokio::time::timeout(Duration::from_secs(3), c.next()).await;
				let m = next.expect("an answer").expect("the session stands");
				match m.tag {
					b'E' => errors.push(wire::parse_error_fields(&m.body)),
					b'Z' => readies -= 1,
					_ => {}
				}
			}
			assert_eq!(errors.len(), 1, "{way}");
			assert!(
				errors[0].contains(&(b'C', "25006".into())),
				"{way}: {errors:?}"
			);
			let mut next = vec![wire::query("rollback"), wire::query("select 1")];
			let mut want = "CZD".to_string();
			if sent.last().is_some_and(|m| m.tag == b'H') {
				next.insert(0, just(b'S'));
				want.insert(0, 'Z');
			}
			say(&mut c, &next).await;
			let got = told(&mut c, b'D').await;
			let mut at_node = Vec::new();
			while let Ok(m) = node.try_recv() {
				at_node.push(m);
			}
			assert_eq!(got, want, "{way}: the node was sent {at_node:?}");
		}
	}

	#[tokio::test]
	async fn a_statement_prepared_with_a_flush_is_answered_at_once() {
		let (mut c, _) = session();
		say(&mut c, &[named("s", "select 1"), describe("s"), just(b'H')]).await;
		assert_eq!(told(&mut c, b'T').await, "1tT");
		// No ReadyForQuery the client did not ask for comes first.
		say(&mut c, &[bind("s"), execute_message(), just(b'S')]).await;
		assert_eq!(told(&mut c, b'Z').await, "2DCZ");
		// A Flush with nothing before it asks for nothing.
		say(&mut c, &[just(b'H'), wire::query("select 1")]).await;
		assert_eq!(told(&mut c, b'Z').await, "DCZ");
	}

	/// The tags the client is sent until ReadyForQuery, with the transaction's state it gives.
	async fn ready(c: &mut Reader) -> (String, char) {
		let mut tags = String::new();
		loop {
			let m = tokio::time::timeout(Duration::from_secs(2), c.next()).await;
			let m = m.expect("an answer").expect("the session stands");
			tags.push(char::from(m.tag));
			if m.tag == b'Z' {
				return (tags, char::from(m.body[0]));
			}
		}
	}

	#[tokio::test]
	async fn in_a_failed_transaction_only_what_runs_something_is_refused() {
		let (mut c, _) = session();
		say(&mut c, &[named("s", "select 1"), just(b'S')]).await;
		assert_eq!(ready(&mut c).await, ("1Z".into(), 'I'));
		say(&mut c, &[wire::query("begin")]).await;
		assert_eq!(ready(&mut c).await, ("CZ".into(), 'T'));
		say(&mut c, &[wire::query("select nothing")]).await;
		assert_eq!(ready(&mut c).await, ("EZ".into(), 'E'));
		// A Sync on its own, and a statement closed: neither is an error, in Postgres either.
		say(&mut c, &[just(b'S')]).await;
		assert_eq!(ready(&mut c).await, ("Z".into(), 'E'));
		let close = Body::new().byte(b'S').cstr("s").message(b'C');
		say(&mut c, &[close, just(b'S')]).await;
		assert_eq!(ready(&mut c).await, ("3Z".into(), 'E'));
		say(&mut c, &[wire::query("rollback")]).await;
		assert_eq!(ready(&mut c).await, ("CZ".into(), 'I'));
		say(&mut c, &[wire::query("select 1")]).await;
		assert_eq!(ready(&mut c).await, ("DCZ".into(), 'I'));
		// And it is closed: its name is free, on the node too.
		say(&mut c, &[named("s", "select 2"), just(b'S')]).await;
		assert_eq!(ready(&mut c).await, ("1Z".into(), 'I'));
	}

	#[tokio::test]
	async fn after_an_error_at_a_flush_the_rest_is_dropped_to_the_sync() {
		let (mut c, _) = session();
		say(
			&mut c,
			&[named("s", "select nothing"), describe("s"), just(b'H')],
		)
		.await;
		assert_eq!(told(&mut c, b'E').await, "E");
		say(&mut c, &[bind("s"), execute_message(), just(b'S')]).await;
		assert_eq!(told(&mut c, b'Z').await, "Z");
		// The same, all sent at once: what follows the failure never reaches the node.
		say(
			&mut c,
			&[
				named("s", "select nothing"),
				just(b'H'),
				named("t", "select 1"),
				bind("t"),
				execute_message(),
				just(b'S'),
				wire::query("select 1"),
			],
		)
		.await;
		assert_eq!(told(&mut c, b'Z').await, "EZ");
		assert_eq!(told(&mut c, b'Z').await, "DCZ");
	}

	/// What the node was sent, without what the router asks for itself.
	fn sent(r: &mut tokio::sync::mpsc::UnboundedReceiver<String>) -> Vec<String> {
		std::iter::from_fn(|| r.try_recv().ok()).collect()
	}

	#[tokio::test]
	async fn flushes_after_an_execute_are_one_transaction_to_the_sync() {
		let (mut c, mut node) = session();
		say(&mut c, &[named("s", "select 1"), just(b'S')]).await;
		assert_eq!(told(&mut c, b'Z').await, "1Z");
		sent(&mut node);
		for _ in 0..3 {
			say(&mut c, &[bind("s"), execute_message(), just(b'H')]).await;
			assert_eq!(told(&mut c, b'C').await, "2DC");
		}
		assert!(
			!sent(&mut node).iter().any(|m| m == "commit"),
			"nothing is committed before the client's Sync"
		);
		say(&mut c, &[bind("s"), execute_message(), just(b'S')]).await;
		assert_eq!(told(&mut c, b'Z').await, "2DCZ");
		assert_eq!(sent(&mut node).last().unwrap(), "commit");
		// With the Sync alone, and with a simple Query, which ends the same.
		say(
			&mut c,
			&[bind("s"), execute_message(), just(b'H'), just(b'S')],
		)
		.await;
		assert_eq!(told(&mut c, b'Z').await, "2DCZ");
		assert_eq!(sent(&mut node).last().unwrap(), "commit");
		say(
			&mut c,
			&[
				bind("s"),
				execute_message(),
				just(b'H'),
				wire::query("select 2"),
			],
		)
		.await;
		assert_eq!(told(&mut c, b'Z').await, "2DCDCZ");
		assert_eq!(sent(&mut node).last().unwrap(), "commit");
		// Outside a pipeline nothing of this is sent.
		say(&mut c, &[bind("s"), execute_message(), just(b'S')]).await;
		assert_eq!(told(&mut c, b'Z').await, "2DCZ");
		assert_eq!(sent(&mut node), ["B", "E", "S"]);
	}

	#[tokio::test]
	async fn a_failed_pipeline_rolls_back_what_came_before_it() {
		let (mut c, mut node) = session();
		say(
			&mut c,
			&[
				named("s", "insert into t values (1)"),
				bind("s"),
				execute_message(),
				just(b'H'),
			],
		)
		.await;
		assert_eq!(told(&mut c, b'C').await, "12DC");
		say(
			&mut c,
			&[
				named("", "select nothing"),
				just(b'H'),
				bind("s"),
				execute_message(),
				just(b'S'),
				bind("s"),
				execute_message(),
				just(b'S'),
			],
		)
		.await;
		assert_eq!(told(&mut c, b'Z').await, "EZ");
		assert_eq!(
			told(&mut c, b'Z').await,
			"2DCZ",
			"the next pipeline is a new one"
		);
		let all = sent(&mut node);
		assert!(
			all.contains(&"rollback".to_string()) && !all.contains(&"commit".to_string()),
			"{all:?}"
		);
		// Failed, with the Sync sent only after the error was read.
		say(&mut c, &[bind("s"), execute_message(), just(b'H')]).await;
		assert_eq!(told(&mut c, b'C').await, "2DC");
		say(&mut c, &[named("", "select nothing"), just(b'H')]).await;
		assert_eq!(told(&mut c, b'E').await, "E");
		say(
			&mut c,
			&[bind("s"), execute_message(), just(b'H'), just(b'S')],
		)
		.await;
		assert_eq!(told(&mut c, b'Z').await, "Z");
		assert_eq!(sent(&mut node).last().unwrap(), "rollback");
	}

	#[tokio::test]
	async fn in_the_clients_own_transaction_a_flush_commits_nothing() {
		let (mut c, mut node) = session();
		say(&mut c, &[wire::query("begin")]).await;
		told(&mut c, b'Z').await;
		say(
			&mut c,
			&[
				named("s", "select 1"),
				bind("s"),
				execute_message(),
				just(b'H'),
			],
		)
		.await;
		assert_eq!(told(&mut c, b'C').await, "12DC");
		say(&mut c, &[bind("s"), execute_message(), just(b'S')]).await;
		assert_eq!(told(&mut c, b'Z').await, "2DCZ");
		say(&mut c, &[wire::query("commit")]).await;
		told(&mut c, b'Z').await;
		let all = sent(&mut node);
		assert_eq!(all.iter().filter(|m| *m == "commit").count(), 1, "{all:?}");
		// psycopg's way: the BEGIN is in the pipeline, and the block is the client's.
		say(
			&mut c,
			&[
				named("", "begin"),
				bind(""),
				execute_message(),
				bind("s"),
				execute_message(),
				just(b'H'),
			],
		)
		.await;
		assert_eq!(told(&mut c, b'D').await.pop(), Some('D'));
		assert_eq!(told(&mut c, b'C').await, "C");
		sent(&mut node);
		say(&mut c, &[bind("s"), execute_message(), just(b'S')]).await;
		assert!(told(&mut c, b'Z').await.ends_with("2DCZ"));
		assert!(!sent(&mut node).contains(&"commit".to_string()));
	}

	#[tokio::test]
	async fn copy_rows_sent_before_the_go_ahead_reach_the_node_in_their_place() {
		let (mut c, mut node) = session();
		say(
			&mut c,
			&[
				wire::query("select 1"),
				wire::query("copy t from stdin (format binary)"),
				Message::new(b'd', vec![1]),
				Message::new(b'd', vec![2]),
				just(b'c'),
				wire::query("select 2"),
			],
		)
		.await;
		assert_eq!(told(&mut c, b'Z').await, "DCZ");
		assert_eq!(told(&mut c, b'Z').await, "GCZ");
		assert_eq!(told(&mut c, b'Z').await, "DCZ");
		assert_eq!(
			sent(&mut node),
			[
				"select 1",
				"copy t from stdin (format binary)",
				"d",
				"d",
				"c",
				"select 2"
			]
		);
	}

	#[test]
	fn only_the_completion_of_the_blocks_end_is_dropped() {
		let notice = Body::new()
			.byte(b'S')
			.cstr("WARNING")
			.byte(0)
			.message(b'N')
			.encode();
		let error = Body::new()
			.byte(b'S')
			.cstr("ERROR")
			.byte(0)
			.message(b'E')
			.encode();
		for tag in ["COMMIT", "ROLLBACK"] {
			let mut out = [notice.clone(), Body::new().cstr(tag).message(b'C').encode()].concat();
			drop_completion(&mut out);
			assert_eq!(out, notice);
		}
		let mut out = [notice, error].concat();
		let all = out.clone();
		drop_completion(&mut out);
		assert_eq!(out, all);
	}

	#[tokio::test]
	async fn a_copy_after_a_flush_is_in_the_same_transaction() {
		let (mut c, mut node) = session();
		say(
			&mut c,
			&[
				named("s", "select 1"),
				bind("s"),
				execute_message(),
				just(b'H'),
			],
		)
		.await;
		assert_eq!(told(&mut c, b'C').await, "12DC");
		say(
			&mut c,
			&[
				wire::query("copy t from stdin"),
				Message::new(b'd', vec![1]),
				just(b'c'),
				wire::query("select 2"),
			],
		)
		.await;
		assert_eq!(told(&mut c, b'Z').await, "GCZ");
		assert_eq!(told(&mut c, b'Z').await, "DCZ");
		let all = sent(&mut node);
		assert_eq!(
			all[all.len() - 5..],
			["copy t from stdin", "d", "c", "commit", "select 2"]
		);
	}

	#[tokio::test]
	async fn a_copy_fail_sent_early_ends_the_copy() {
		let (mut c, mut node) = session();
		say(
			&mut c,
			&[
				wire::query("copy t from stdin"),
				Message::new(b'd', vec![1]),
				Body::new().cstr("no more").message(b'f'),
			],
		)
		.await;
		assert_eq!(told(&mut c, b'Z').await, "GEZ");
		assert_eq!(sent(&mut node), ["copy t from stdin", "d", "f"]);
	}

	#[tokio::test]
	async fn copy_rows_of_a_copy_that_failed_are_dropped() {
		let (mut c, mut node) = session();
		say(
			&mut c,
			&[
				wire::query("copy nothing from stdin"),
				Message::new(b'd', vec![0; 3 * HELD_MAX / 2]),
				Message::new(b'd', vec![0; HELD_MAX]),
				just(b'c'),
				wire::query("select 1"),
			],
		)
		.await;
		assert_eq!(told(&mut c, b'Z').await, "EZ");
		assert_eq!(told(&mut c, b'Z').await, "DCZ");
		assert_eq!(sent(&mut node), ["copy nothing from stdin", "select 1"]);
	}
}
