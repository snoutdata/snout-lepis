//! A transaction no server has seen yet. Lepis answers its BEGIN and sends it with the first statement that
//! needs a server. What a client may send before that is kept with it (a savepoint, a second BEGIN), or a server
//! answers it: nothing is answered and dropped.

use super::*;

/// An open transaction's opening text and its savepoints.
pub(super) type Block = (String, Vec<String>);

impl Router {
	/// The texts of what the batch runs: a statement that is only parsed in it is not among them.
	pub(super) fn batch_runs(&self, batch: &[Message]) -> Vec<String> {
		let mut out = Vec::new();
		let mut parsed: HashMap<String, String> = HashMap::new();
		for m in batch {
			match m.tag {
				b'Q' => out.push(cstr(&m.body)),
				b'P' => {
					if let Ok((name, sql)) = parse_parse(&m.body) {
						parsed.insert(name, sql);
					}
				}
				b'B' => {
					if let Ok((_, name)) = bind_names(&m.body)
						&& let Some(sql) = (parsed.get(&name))
							.or_else(|| self.statements.get(&name).map(|p| &p.sql))
					{
						out.push(sql.clone());
					}
				}
				_ => {}
			}
		}
		out
	}

	/// The BEGIN no server has seen after this batch of transaction control, with what the transaction's
	/// first server runs after it: savepoints, the options of a second BEGIN. None when a server has to
	/// answer: a savepoint with no block open or that is not there, a statement that is prepared for later
	/// or was, AND CHAIN, or a prepared transaction's end.
	pub(super) fn begun(&self, batch: &[Message]) -> Option<Option<String>> {
		let (mut parsed, mut bound) = (0, 0);
		for m in batch {
			let name = match m.tag {
				b'P' => {
					parsed += 1;
					parse_parse(&m.body).ok()?.0
				}
				b'B' => {
					bound += 1;
					bind_names(&m.body).ok()?.1
				}
				_ => continue,
			};
			if !name.is_empty() {
				return None;
			}
		}
		if parsed != bound {
			return None;
		}
		let mut block = (self.unbound_begin.clone())
			.map(|text| (text, self.saves.iter().map(|(n, _)| n.clone()).collect()));
		for sql in self.batch_runs(batch) {
			for s in self.analyze(&sql).as_ref().as_ref().ok()? {
				match s.tx? {
					TxVerb::Commit | TxVerb::Rollback if analyze::chains(&s.sql) => return None,
					TxVerb::Commit | TxVerb::Rollback => block = None,
					TxVerb::Begin if block.is_none() => block = Some((s.sql.clone(), Vec::new())),
					TxVerb::Begin | TxVerb::Other => goes_on(block.as_mut()?, &s.sql)?,
				}
			}
		}
		Some(block.map(|(text, _)| text))
	}

	/// Lepis answers a batch of transaction control: what it leaves open.
	pub(super) fn note_begun(&mut self, batch: &[Message]) {
		let Some(begin) = self.begun(batch) else {
			return;
		};
		for sql in self.batch_runs(batch) {
			for s in self.analyze(&sql).as_ref().as_ref().map_or(&[][..], |v| v) {
				match s.tx {
					Some(TxVerb::Other) => self.note_savepoint(&s.sql),
					Some(TxVerb::Commit | TxVerb::Rollback) => self.saves.clear(),
					_ => {}
				}
			}
		}
		self.unbound_begin = begin;
	}

	/// The client is told that a statement of its transaction failed, and it was Lepis that refused it or gave
	/// the answer: the transaction is a failed one from here, whatever its servers know (`answers_failed`).
	/// `batch` is what was refused whole. Where no server has the transaction, what the batch does to it
	/// before the first statement that runs counts: Postgres would have failed there.
	pub(super) fn fails_here(&mut self, batch: &[Message]) {
		if self.pinned.is_some() || !self.participants.is_empty() {
			self.tx_status = b'E';
			// Lepis's own block has its end told (`flush_answered`).
			self.failed_here = !self.own_block;
			return;
		}
		if self.own_block || self.failed_here {
			return;
		}
		// Opened for this statement, on a server that did not keep it (`join`).
		if self.unbound_begin.is_none() {
			self.unbound_begin = self.tx_begin.take();
		}
		let mut block = (self.unbound_begin.take())
			.map(|text| (text, self.saves.drain(..).map(|(n, _)| n).collect()));
		'runs: for sql in self.batch_runs(batch) {
			let analysed = self.analyze(&sql);
			let Ok(stmts) = &*analysed else {
				break;
			};
			for s in stmts {
				match s.tx {
					Some(TxVerb::Commit | TxVerb::Rollback) if !analyze::chains(&s.sql) => {
						block = None;
					}
					Some(TxVerb::Begin) if block.is_none() => {
						block = Some((s.sql.clone(), Vec::new()));
					}
					Some(TxVerb::Begin | TxVerb::Other)
						if (block.as_mut()).is_some_and(|b| goes_on(b, &s.sql).is_some()) => {}
					_ => break 'runs,
				}
			}
		}
		if let Some((text, saves)) = block {
			self.unbound_begin = Some(text);
			self.saves = saves.into_iter().map(|n| (n, 0)).collect();
			self.failed_here = true;
		}
	}

	/// The next batch of a transaction that failed in Lepis's answer alone. True: it is answered, for no server
	/// has the transaction and it is over with this batch, or back at a savepoint. Else its server has it and
	/// has it failed, and what runs there and what does not is Postgres's to say.
	pub(super) async fn answers_failed(&mut self, batch: &[Message]) -> Result<bool, WireError> {
		// Raised inside the transaction, so that it fails there.
		const FAILS: &str = "do $lepis$ begin raise exception using errcode = '25P02', \
			message = 'the router refused a statement of this transaction'; end $lepis$";
		if let Some(node) = self.pinned {
			// On several servers Lepis ends it, and lets nothing else through.
			if self.participants.len() < 2 {
				self.internal(node, FAILS).await?;
			}
			self.failed_here = false;
			return Ok(false);
		}
		if !self.participants.is_empty() {
			self.failed_here = false;
			return Ok(false);
		}
		if (batch.iter()).all(|m| matches!(m.tag, b'C' | b'S' | b'H')) {
			self.local(batch, b'E')?;
			return Ok(true);
		}
		// What is prepared under a name, or was, a server answers: it keeps the text.
		if let [sql] = self.batch_runs(batch).as_slice()
			&& self.begun(batch).is_some()
			&& let Ok(stmts) = &*self.analyze(sql)
			&& stmts.len() < 2
		{
			let back = |s: &str| match analyze::savepoint(s) {
				Some(Savepoint::BackTo(name)) => self.saves.iter().any(|(n, _)| *n == name),
				_ => false,
			};
			match stmts.first() {
				Some(s) if matches!(s.tx, Some(TxVerb::Commit | TxVerb::Rollback)) => {
					self.local(batch, b'I')?;
					self.end_tx_state();
					return Ok(true);
				}
				Some(s) if back(&s.sql) => {
					self.failed_here = false;
					self.note_begun(batch);
					self.local(batch, b'T')?;
					return Ok(true);
				}
				None if batch.iter().all(|m| m.tag == b'Q') => {
					self.local(batch, b'E')?;
					return Ok(true);
				}
				_ => {}
			}
		}
		// Nothing here could end it or go back: that needs no server, and leaves it to the first statement after
		// a ROLLBACK TO which one it is. The rest is Postgres's to answer, once the main server can be asked.
		let away = (self.app.freshness)
			.stale_at(std::time::Instant::now())
			.is_some();
		if away || self.stays_failed(batch) {
			let r = route::Refusal {
				code: "25P02",
				message: "current transaction is aborted, commands ignored until end of transaction block"
					.into(),
				hint: String::new(),
			};
			self.refuse(r, batch).await?;
			return Ok(true);
		}
		let home = self.home();
		self.ensure_conn(home).await?;
		self.catch_up_sets(home).await?;
		if let Some(begin) = self.unbound_begin.take() {
			self.tx_begin = Some(begin.clone());
			self.internal(home, &begin).await?;
			self.participants.push(home);
		}
		self.internal(home, FAILS).await?;
		self.failed_here = false;
		Ok(false)
	}

	/// Whether everything in the batch is what a failed transaction refuses: no end, no way back to a savepoint,
	/// and nothing that cannot be read, which is another error.
	fn stays_failed(&self, batch: &[Message]) -> bool {
		(self.batch_statements(batch)).is_some_and(|all| {
			let mut some = false;
			let refused = all.iter().all(|sql| match &*self.analyze(sql) {
				Ok(stmts) => stmts.iter().all(|s| {
					some = true;
					match s.tx {
						None | Some(TxVerb::Begin) => true,
						Some(TxVerb::Commit | TxVerb::Rollback) => false,
						Some(TxVerb::Other) => matches!(
							analyze::savepoint(&s.sql),
							Some(Savepoint::Made(_) | Savepoint::Released(_))
						),
					}
				}),
				Err(_) => false,
			});
			some && refused
		})
	}

	/// What a batch of transaction control leaves open after it ends the transaction on its server.
	pub(super) fn next_block(&self, runs: &[String]) -> Option<Block> {
		let (mut ended, mut next) = (false, None);
		for sql in runs {
			for s in self.analyze(sql).as_ref().as_ref().ok()? {
				match s.tx? {
					TxVerb::Commit | TxVerb::Rollback => {
						let was = (next.take()).map_or_else(
							|| self.tx_begin.clone().unwrap_or_else(|| "BEGIN".into()),
							|(text, _): Block| text,
						);
						next = analyze::chains(&s.sql).then(|| (self.begins_of(&was), Vec::new()));
						ended = true;
					}
					TxVerb::Begin if ended && next.is_none() => {
						next = Some((s.sql.clone(), Vec::new()));
					}
					TxVerb::Begin | TxVerb::Other => {
						if let Some(block) = next.as_mut() {
							goes_on(block, &s.sql)?;
						}
					}
				}
			}
		}
		next
	}

	/// What of a block's opening text opened it: without its savepoints.
	fn begins_of(&self, text: &str) -> String {
		match &*self.analyze(text) {
			Ok(stmts) => (stmts.iter())
				.filter(|s| s.tx == Some(TxVerb::Begin))
				.map(|s| s.sql.clone())
				.collect::<Vec<_>>()
				.join(";\n"),
			Err(_) => "BEGIN".into(),
		}
	}

	/// The transaction ended on `node`, its only server, and the next one is open there.
	pub(super) fn begin_next(&mut self, node: NodeId, (begin, saves): Block, undone: bool) {
		self.settle_pending(node, undone);
		self.end_tx_state();
		self.tx_savepoint = !saves.is_empty();
		self.saves = saves.into_iter().map(|s| (s, 0)).collect();
		self.tx_begin = Some(begin);
	}

	/// The transaction is over: its SETs stand if it committed, and the node that ran them already has them.
	pub(super) fn settle_pending(&mut self, node: NodeId, undone: bool) {
		if undone {
			self.pending_sets.clear();
		} else if !self.pending_sets.is_empty() {
			let up_to_date =
				(self.conns.get(&node)).is_some_and(|c| c.sets_applied == self.sets.len());
			self.sets.append(&mut self.pending_sets);
			if up_to_date && let Some(c) = self.conns.get_mut(&node) {
				c.sets_applied = self.sets.len();
			}
		}
	}

	/// SAVEPOINT, RELEASE and ROLLBACK TO: what the transaction set after the savepoint goes with it.
	pub(super) fn note_savepoint(&mut self, sql: &str) {
		let at = |saves: &[(String, usize)], name: &str| saves.iter().rposition(|(n, _)| n == name);
		match analyze::savepoint(sql) {
			Some(Savepoint::Made(name)) => self.saves.push((name, self.pending_sets.len())),
			Some(Savepoint::BackTo(name)) => {
				if let Some(at) = at(&self.saves, &name) {
					self.pending_sets.truncate(self.saves[at].1);
					self.saves.truncate(at + 1);
					self.search_path_dirty = true;
				}
			}
			Some(Savepoint::Released(name)) => {
				if let Some(at) = at(&self.saves, &name) {
					self.saves.truncate(at);
				}
			}
			None => {}
		}
	}
}

/// A savepoint's statement, or a second BEGIN, in a block no server has seen. None: a server has to say what
/// is wrong with it.
fn goes_on((text, open): &mut Block, sql: &str) -> Option<()> {
	match analyze::savepoint(sql) {
		Some(Savepoint::Made(name)) => open.push(name),
		Some(Savepoint::BackTo(name)) => {
			let at = open.iter().rposition(|n| *n == name)?;
			open.truncate(at + 1);
		}
		Some(Savepoint::Released(name)) => {
			let at = open.iter().rposition(|n| *n == name)?;
			open.truncate(at);
		}
		None => {
			analyze::begins(sql)?;
		}
	}
	text.push_str(";\n");
	text.push_str(sql);
	Some(())
}
