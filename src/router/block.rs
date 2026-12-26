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
