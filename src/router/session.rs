//! A session's settings, the same on every server it uses.
//!
//! Its SETs are one list (`sets`), in the order they came: a server runs those it has not run yet before its
//! next statement (`catch_up_sets`). RESET ALL and DISCARD ALL are entries of the list too, so a server that
//! ran none of them is cleaned as the first was, and one that is rolled back takes nothing away. What a batch
//! set stands when the batch did not fail (`settle_sets`). Of each setting only what still counts stays on it
//! (`standing`).

use super::*;

pub(super) const RESET_ALL: &str = "reset all";
/// What DISCARD ALL does to a session's settings: its user and role go back too.
pub(super) const DISCARD_ALL: &str = "set session authorization default;\nreset all";

/// By how many entries the list grows before it is shortened again.
const GROWS_BY: usize = 16;

/// Whether an entry of the list is a RESET ALL or a DISCARD ALL.
pub(super) fn resets(sql: &str) -> bool {
	sql == RESET_ALL || sql == DISCARD_ALL
}

/// What a client gave at its login that a RESET brings back, as one text: clients that gave the same can
/// take over each other's connections. The name an application gives itself is not part of it.
pub(super) fn given_at_login(startup: &[(String, String)]) -> String {
	let mut given: Vec<String> = startup
		.iter()
		.filter(|(k, _)| {
			!matches!(
				k.as_str(),
				"user" | "database" | "replication" | "application_name"
			)
		})
		.map(|(k, v)| format!("{k}\0{v}\0"))
		.collect();
	given.sort();
	given.concat()
}

/// What of these a RESET ALL leaves: the last user, and the last role set after it.
fn outliving(sets: &[String]) -> Vec<String> {
	let (mut user, mut role) = (None, None);
	for s in sets {
		match analyze::outlives_reset_all(s) {
			_ if s == DISCARD_ALL => (user, role) = (Some(s), None),
			Some(analyze::Outlives::User) => (user, role) = (Some(s), None),
			Some(analyze::Outlives::Role) => role = Some(s),
			None => {}
		}
	}
	user.into_iter().chain(role).cloned().collect()
}

/// A setting that something else in the list may lean on: what comes after it means what it does because of it.
const ROLE: &str = "role";
const USER: &str = "session_authorization";
const PATH: &str = "search_path";

/// An entry of the list, for `standing`.
#[derive(Debug, PartialEq, Eq)]
struct Entry {
	/// The setting, in small letters. Of what Lepis can't name: the whole text.
	name: String,
	/// It sets only a part of the setting: only the same text again replaces it.
	part: bool,
}

impl Entry {
	fn of(sql: &str) -> Entry {
		if resets(sql) {
			return Entry {
				name: sql.into(),
				part: true,
			};
		}
		if let Some(name) = plainly_named(sql) {
			return Entry {
				part: name == "datestyle",
				name,
			};
		}
		let claims = sql.starts_with("select pg_catalog.set_config('request.jwt.claims', ");
		let (name, part) = match analyze::sets(sql) {
			_ if claims => ("request.jwt.claims".into(), false),
			Some((name, whole)) => (name, !whole),
			None => (sql.into(), true),
		};
		Entry { name, part }
	}

	/// What replaces it when it comes later: one of the same.
	fn same<'a>(&'a self, sql: &'a str) -> (&'a str, &'a str) {
		(&self.name, if self.part { sql } else { "" })
	}

	/// Whether it may do something else, or fail, when `setting` is another.
	fn leans_on(&self, sql: &str, setting: &str) -> bool {
		match setting {
			// Who may set it. Anybody may set the search path, and the role is the user's.
			ROLE => !matches!(&*self.name, PATH | ROLE | USER),
			USER => !matches!(&*self.name, PATH | USER),
			// It is looked up when it is set.
			PATH => self.name == "default_text_search_config",
			// How its text is read.
			"standard_conforming_strings" | "backslash_quote" | "client_encoding" => {
				sql.contains('\\') || !sql.is_ascii()
			}
			"intervalstyle" => self.name == "timezone",
			// One of these can't go on while another is.
			_ => {
				let stats = |n: &str| n.starts_with("log_") && n.ends_with("_stats");
				stats(setting) && stats(&self.name) && *setting != *self.name
			}
		}
	}
}

/// The setting's name in a SET or RESET as most are written, without the parser. None: it has to look.
fn plainly_named(sql: &str) -> Option<String> {
	let is = |c: char| c.is_ascii_alphanumeric() || matches!(c, '_' | '.');
	let word = |s: &str| {
		let s = s.trim_start_matches(' ');
		let end = s.find(|c| !is(c)).unwrap_or(s.len());
		(s[..end].to_ascii_lowercase(), s.len() - end)
	};
	let rest = |left: usize| &sql[sql.len() - left..];
	let (verb, left) = word(sql);
	let (name, left) = word(rest(left));
	let after = rest(left).trim_start_matches(' ');
	let starts = |s: &str| s.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_');
	// Words that are more than a name there.
	let more = matches!(
		&*name,
		"session"
			| "local" | "time"
			| "role" | "names"
			| "schema"
			| "catalog"
			| "seed" | "xml"
			| "constraints"
			| "transaction"
			| "all"
	);
	let plain = match &*verb {
		"set" => after.starts_with('=') || word(after).0 == "to" && after[2..].starts_with(' '),
		"reset" => after.is_empty(),
		_ => false,
	};
	(plain && !more && name.split('.').all(starts)).then_some(name)
}

/// Which of the session's entries still count: an entry goes when a later one of the same setting takes its place and
/// nothing that stays between the two leans on it.
fn standing(sets: &[String]) -> Vec<bool> {
	let entries: Vec<Entry> = sets.iter().map(|s| Entry::of(s)).collect();
	// The entries seen so far, from the last on, by what they replace; whether one that stays leans on it since.
	let mut later: HashMap<(&str, &str), bool> = HashMap::new();
	let mut stays = vec![false; sets.len()];
	for (i, (e, sql)) in entries.iter().zip(sets).enumerate().rev() {
		let whole = later.get(&(&*e.name, "")).copied();
		let again = later.get(&e.same(sql)).copied();
		if sql.is_empty() || whole == Some(false) || again == Some(false) {
			continue;
		}
		stays[i] = true;
		for ((name, _), leant) in &mut later {
			*leant |= e.leans_on(sql, name);
		}
		later.insert(e.same(sql), false);
	}
	stays
}

/// How many of the entries that stay a server has run that had run the first `applied` of all.
fn still_applied(stays: &[bool], applied: usize) -> usize {
	stays.iter().take(applied).filter(|s| **s).count()
}

/// What a session statement is on the list as, and whether it outlives the transaction. None: it sets nothing.
fn listed<'a>(verb: &SessionVerb, sql: &'a str) -> Option<(&'a str, bool)> {
	match verb {
		SessionVerb::Set { .. } => Some((sql, true)),
		SessionVerb::SetLocal => Some((sql, false)),
		SessionVerb::ResetAll => Some((RESET_ALL, true)),
		SessionVerb::DiscardAll => Some((DISCARD_ALL, true)),
		SessionVerb::Other => None,
	}
}

/// What one statement of a string does to the session's settings.
pub(super) enum Step {
	Set(String),
	Commit,
	Rollback,
	Savepoint(analyze::Savepoint),
	Nothing,
}

/// The statements of a text that sets something and ends a transaction.
fn steps(stmts: &[Statement]) -> Vec<Step> {
	(stmts.iter())
		.map(|s| match (s.tx, &s.session) {
			(Some(TxVerb::Commit), _) => Step::Commit,
			(Some(TxVerb::Rollback), _) => Step::Rollback,
			(Some(TxVerb::Other), _) if analyze::prepares(&s.sql) => Step::Commit,
			(Some(TxVerb::Other), _) => {
				analyze::savepoint(&s.sql).map_or(Step::Nothing, Step::Savepoint)
			}
			(None, Some(verb)) => match listed(verb, &s.sql) {
				Some((sql, true)) => Step::Set(sql.into()),
				_ => Step::Nothing,
			},
			_ => Step::Nothing,
		})
		.collect()
}

/// The settings of an open transaction, and its savepoints with how many of them were before each.
type Pending = (Vec<String>, Vec<(String, usize)>);

/// Such a string or pipeline on its way. Where in it an error came decides what stands of it, as Postgres has it: what
/// was set before a COMMIT that was completed, and nothing after the last one.
pub(super) struct InOneBatch {
	steps: Vec<Step>,
	/// The transaction it was sent in, and whether that had failed.
	before: Pending,
	failed: bool,
}

impl InOneBatch {
	/// Of the first `completed` statements: what stands, and what is still open after them.
	fn after(self, completed: usize) -> (Vec<String>, Pending) {
		let (mut open, mut saves) = self.before;
		let (mut stands, mut failed) = (Vec::new(), self.failed);
		for step in self.steps.into_iter().take(completed) {
			match step {
				Step::Set(sql) => open.push(sql),
				Step::Savepoint(s) => {
					failed &= !matches!(s, analyze::Savepoint::BackTo(_));
					block::saved(&mut open, &mut saves, s);
				}
				Step::Commit | Step::Rollback => {
					if matches!(step, Step::Commit) && !failed {
						stands.append(&mut open);
					}
					open.clear();
					saves.clear();
					failed = false;
				}
				Step::Nothing => {}
			}
		}
		(stands, (open, saves))
	}
}

/// The entries of `Router::sets` one batch added, of the list they are in.
pub(super) struct Noted {
	list: u64,
	from: usize,
	to: usize,
}

impl Router {
	/// A session statement `node` is about to run in the batch, noted for the other servers: in the open
	/// transaction until it commits, or for the session.
	pub(super) fn note_set(&mut self, node: NodeId, verb: &SessionVerb, sql: &str, in_tx: bool) {
		let Some((sql, stays)) = listed(verb, sql) else {
			return;
		};
		self.search_path_dirty |= match verb {
			SessionVerb::Set {
				touches_search_path,
			} => *touches_search_path,
			_ => resets(sql),
		};
		if in_tx {
			// This node runs it in the batch; the other participants before their next.
			let n = self.tx_replay.len();
			self.tx_replay.push(sql.into());
			if let Some(c) = self.conns.get_mut(&node)
				&& c.tx_applied == n
			{
				c.tx_applied = n + 1;
			}
			if stays {
				self.pending_sets.push(sql.into());
			}
		} else if stays {
			let n = self.sets.len();
			self.sets.push(sql.into());
			if let Some(c) = self.conns.get_mut(&node)
				&& c.sets_list == self.sets_list
				&& c.sets_applied == n
			{
				c.sets_applied = n + 1;
			}
		}
	}

	/// The steps of a batch whose effect on the session's settings is known when it was answered: of several statements
	/// that begin or end a transaction, with something set among them or before, and of any of a savepoint, which a
	/// failed transaction refuses.
	pub(super) fn settled_later(
		&self,
		batch: &[Message],
		tx_verbs: &[TxVerb],
		sessions: &[(SessionVerb, String)],
	) -> Option<Vec<Step>> {
		let sets = |v: &SessionVerb| !matches!(v, SessionVerb::SetLocal | SessionVerb::Other);
		if tx_verbs.is_empty()
			|| self.pending_sets.is_empty()
				&& self.saves.is_empty()
				&& !tx_verbs.contains(&TxVerb::Other)
				&& !sessions.iter().any(|(v, _)| sets(v))
		{
			return None;
		}
		let steps = self.steps_of(batch);
		(steps.len() > 1 || matches!(steps[..], [Step::Savepoint(_)])).then_some(steps)
	}

	/// What each statement that `batch` runs does to the session's settings, in the order they are answered.
	pub(super) fn steps_of(&self, batch: &[Message]) -> Vec<Step> {
		let known = |sql: &str| steps(pieces::known(&self.analyze(sql)));
		let mut parsed: HashMap<String, String> = HashMap::new();
		let mut bound: HashMap<String, String> = HashMap::new();
		let mut out = Vec::new();
		for m in batch {
			match m.tag {
				b'Q' => out.extend(known(&cstr(&m.body))),
				b'P' => parsed.extend(parse_parse(&m.body).ok()),
				b'B' => {
					if let Ok((portal, name)) = bind_names(&m.body) {
						let of = || self.statements.get(&name).map(|p| p.sql.clone());
						let sql = parsed.get(&name).cloned().or_else(of);
						bound.insert(portal, sql.unwrap_or_default());
					}
				}
				// One that goes on with its rows, or was bound in an earlier batch, sets nothing.
				b'E' => match take_cstr(&m.body).ok().and_then(|(p, _)| bound.remove(&p)) {
					// One answer, whatever the text is.
					Some(sql) => out.push(known(&sql).pop().unwrap_or(Step::Nothing)),
					None => out.push(Step::Nothing),
				},
				_ => {}
			}
		}
		out
	}

	/// Takes back what `note_set` noted of a batch about to be sent to `node`: it is settled when it was answered.
	/// Before it the open transaction had set `before`, and `sets` had `from` entries.
	pub(super) fn note_batch(
		&mut self,
		node: NodeId,
		steps: Vec<Step>,
		before: Pending,
		from: usize,
	) {
		self.noted = None;
		self.sets.truncate(from);
		if let Some(c) = self.conns.get_mut(&node) {
			c.sets_applied = c.sets_applied.min(from);
		}
		// What it sets says so itself (`note_set`), and what fails (`settle_batch`).
		self.search_path_dirty |= steps.iter().any(|s| {
			let back = matches!(s, Step::Savepoint(analyze::Savepoint::BackTo(_)));
			back || matches!(s, Step::Commit | Step::Rollback)
		});
		(self.pending_sets, self.saves) = before.clone();
		self.in_one_batch = Some(InOneBatch {
			steps,
			before,
			failed: self.tx_status == b'E',
		});
	}

	/// `node` answered such a batch: this many of its statements were completed, or the whole of it.
	pub(super) fn settle_batch(
		&mut self,
		node: NodeId,
		batch: InOneBatch,
		completed: usize,
		whole: bool,
		status: u8,
	) {
		self.search_path_dirty |= !whole;
		let (mut stands, mut open) = batch.after(completed);
		if status == b'I' {
			// What came after its last end was a transaction of its own.
			if whole {
				stands.append(&mut open.0);
			}
			open = Pending::default();
		}
		self.pending_sets = stands;
		self.keep_pending(Some(node));
		(self.pending_sets, self.saves) = open;
	}

	/// What the batch added to `sets`, which had `from` entries before it.
	pub(super) fn noted_since(&self, from: usize) -> Option<Noted> {
		let to = self.sets.len();
		(from < to).then_some(Noted {
			list: self.sets_list,
			from,
			to,
		})
	}

	/// The batch that added these has ended. One that failed was rolled back whole, what it had set before
	/// the error included.
	pub(super) fn settle_sets(&mut self, n: Noted, failed: bool) {
		if failed {
			if n.list == self.sets_list {
				self.sets[n.from..n.to].iter_mut().for_each(String::clear);
			}
			self.search_path_dirty = true;
			return;
		}
		self.shorten_sets();
	}

	/// The transaction committed: what it set is the session's. `ran`: the only server it was on, which has it.
	pub(super) fn keep_pending(&mut self, ran: Option<NodeId>) {
		if self.pending_sets.is_empty() {
			return;
		}
		let had = self.sets.len();
		self.sets.append(&mut self.pending_sets);
		if let Some(c) = ran.and_then(|n| self.conns.get_mut(&n))
			&& c.sets_list == self.sets_list
			&& c.sets_applied == had
		{
			c.sets_applied = self.sets.len();
		}
		self.shorten_sets();
	}

	/// Leaves out what no longer counts, so that a client that sets something at every use does not make the list
	/// grow: each server it comes to runs all of it.
	fn shorten_sets(&mut self) {
		self.leave_out_reset();
		let noted = self.noted.is_some() || self.inflight.iter().any(|f| f.noted.is_some());
		if self.sets.len() < self.sets_stood.min(self.sets.len()) + GROWS_BY || noted {
			return;
		}
		let stays = standing(&self.sets);
		let mut each = stays.iter();
		self.sets.retain(|_| each.next() == Some(&true));
		self.sets_stood = self.sets.len();
		let old = self.sets_list;
		self.sets_list += 1;
		let parked = self.parked.iter_mut().map(|(_, c)| c);
		for c in self.conns.values_mut().chain(parked) {
			if c.sets_list == old {
				c.sets_list = self.sets_list;
				c.sets_applied = still_applied(&stays, c.sets_applied);
			}
		}
	}

	/// What a later RESET ALL took away goes, but the user and role of before it stay (`outlives_reset_all`).
	fn leave_out_reset(&mut self) {
		let Some(at) = self.sets.iter().rposition(|s| resets(s)) else {
			return;
		};
		let kept = if self.sets[at] == DISCARD_ALL {
			Vec::new()
		} else {
			outliving(&self.sets[..at])
		};
		let gone = at - kept.len();
		if gone == 0 {
			return;
		}
		self.sets.splice(..at, kept);
		let old = self.sets_list;
		self.sets_list += 1;
		let parked = self.parked.iter_mut().map(|(_, c)| c);
		for c in self.conns.values_mut().chain(parked) {
			if c.sets_list == old {
				c.sets_list = self.sets_list;
				c.sets_applied = if c.sets_applied > at {
					c.sets_applied - gone
				} else {
					0
				};
			}
		}
	}

	/// Brings `node` up to the session's settings before a statement of it runs there.
	pub(super) async fn catch_up_sets(&mut self, node: NodeId) -> Result<(), WireError> {
		// A SET still on its way to another server may fail: it is not one of the session's then.
		if (self.inflight.iter()).any(|f| f.noted.is_some() && f.node != node) {
			self.wait_idle().await?;
		}
		let Some(c) = self.conns.get_mut(&node) else {
			return Ok(());
		};
		if c.sets_list != self.sets_list {
			c.sets_list = self.sets_list;
			c.sets_applied = 0;
		}
		let applied = c.sets_applied;
		if applied < self.sets.len() {
			let due: Vec<String> = (self.sets[applied..].iter())
				.filter(|s| !s.is_empty())
				.cloned()
				.collect();
			// Each of them ran where the client's statement did. A session whose settings can't be the same
			// here ends, and this connection with it: its statement would run with another role or value.
			if !due.is_empty() && !self.internal_ok(node, &due.join(";\n")).await? {
				return Err(WireError::Protocol(
					"the session's settings could not be set on a server".into(),
				));
			}
			let n = self.sets.len();
			self.conns.get_mut(&node).expect("ensured").sets_applied = n;
		}
		Ok(())
	}
}

impl Conn {
	/// Runs DISCARD ALL here. False: it could not, and the connection is not to be used again.
	pub(super) async fn discard_all(&mut self) -> bool {
		let ran = async {
			let q = wire::query("DISCARD ALL").encode();
			self.reader.get_mut().write_all(&q).await?;
			self.reader.get_mut().flush().await?;
			let mut ok = true;
			loop {
				let m = self.reader.next().await?;
				match m.tag {
					b'E' => ok = false,
					b'Z' => return Ok::<bool, WireError>(ok && m.body.first() == Some(&b'I')),
					_ => {}
				}
			}
		};
		if !matches!(ran.await, Ok(true)) {
			return false;
		}
		self.prepared.clear();
		self.closes_owed.clear();
		self.sets_applied = 0;
		self.tx_applied = 0;
		true
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	/// What stands of a string, and what is still open, when this many of its statements were completed. It is sent in
	/// a transaction that has set `before`.
	fn after(before: &[&str], failed: bool, string: &str, completed: usize) -> (String, String) {
		let all = analyze::analyze(string, &Catalog::default(), &["public".into()]).unwrap();
		let before: Vec<String> = before.iter().map(|s| s.to_string()).collect();
		// The savepoint `b` was made after all of it.
		let saves = vec![("b".to_string(), before.len())];
		let string = InOneBatch {
			steps: steps(&all),
			before: (before, saves),
			failed,
		};
		let (stands, (open, _)) = string.after(completed);
		(stands.join(", "), open.join(", "))
	}

	#[test]
	fn a_string_leaves_what_was_set_before_its_last_completed_commit() {
		let two = "set a.a = 1; commit; begin; set a.b = 2; savepoint s; set a.c = 3; rollback to s; commit";
		for (completed, stands, open) in [
			(0, "", "set a.z = 0"),
			(1, "", "set a.z = 0, set a.a = 1"),
			(2, "set a.z = 0, set a.a = 1", ""),
			(4, "set a.z = 0, set a.a = 1", "set a.b = 2"),
			(6, "set a.z = 0, set a.a = 1", "set a.b = 2, set a.c = 3"),
			(7, "set a.z = 0, set a.a = 1", "set a.b = 2"),
			(8, "set a.z = 0, set a.a = 1, set a.b = 2", ""),
		] {
			let got = after(&["set a.z = 0"], false, two, completed);
			assert_eq!(got, (stands.into(), open.into()), "{completed} completed");
		}
		// A COMMIT of a transaction that had failed is a ROLLBACK; the next one is not.
		let next = "commit; set a.a = 1; commit";
		assert_eq!(
			after(&["set a.z = 0"], true, next, 3),
			("set a.a = 1".into(), String::new())
		);
		// Unless it went back to a savepoint before.
		assert_eq!(
			after(&["set a.z = 0"], true, "rollback to b; commit", 2),
			("set a.z = 0".into(), String::new())
		);
		let back = "set a.a = 1; rollback; set local a.b = 2; reset all";
		assert_eq!(
			after(&["set a.z = 0"], false, back, 4),
			(String::new(), RESET_ALL.into())
		);
	}

	#[test]
	fn clients_that_gave_the_same_at_their_login_share_connections() {
		let of = |v: &[(&str, &str)]| {
			let v: Vec<(String, String)> = v
				.iter()
				.map(|(k, v)| (k.to_string(), v.to_string()))
				.collect();
			given_at_login(&v)
		};
		let a = of(&[("user", "u"), ("timezone", "UTC"), ("search_path", "a")]);
		assert_eq!(
			a,
			of(&[
				("search_path", "a"),
				("application_name", "x"),
				("timezone", "UTC")
			])
		);
		assert_ne!(a, of(&[("timezone", "UTC"), ("search_path", "b")]));
		assert_ne!(
			a,
			of(&[("options", "-c search_path=a"), ("timezone", "UTC")])
		);
		assert_ne!(of(&[("a", "b"), ("c", "d")]), of(&[("a", "bc"), ("", "d")]));
	}

	#[test]
	fn the_last_user_and_role_outlive_reset_all_and_nothing_else_does() {
		let of = |v: &[&str]| outliving(&v.iter().map(|s| s.to_string()).collect::<Vec<_>>());
		assert_eq!(of(&["set role x"]), ["set role x"]);
		assert_eq!(of(&["set role x", "reset role"]), ["reset role"]);
		assert_eq!(
			of(&[
				"set role a",
				"SET SESSION AUTHORIZATION x",
				"set timezone = 'UTC'",
				"set role b",
				"set role c",
			]),
			["SET SESSION AUTHORIZATION x", "set role c"]
		);
		assert_eq!(of(&["set role a", DISCARD_ALL]), [DISCARD_ALL]);
		let nothing = [
			"set timezone = 'UTC'",
			"set search_path = role",
			"",
			RESET_ALL,
		];
		assert!(of(&nothing).is_empty());
	}

	/// A server as far as the list goes: who the user is, and what the settings are. An error is Postgres's.
	#[derive(Clone, Debug, PartialEq, Eq)]
	struct Model {
		user: &'static str,
		role: &'static str,
		of: std::collections::BTreeMap<&'static str, String>,
	}

	impl Model {
		fn new() -> Model {
			let of = [
				("path", "p"),
				("strings", "on"),
				("style", "ISO"),
				("order", "MDY"),
			];
			Model {
				user: "boss",
				role: "",
				of: of.map(|(k, v)| (k, v.to_string())).into(),
			}
		}

		fn run(&mut self, sql: &str) -> Result<(), ()> {
			let now = if self.role.is_empty() {
				self.user
			} else {
				self.role
			};
			let (path, plain) = (self.of["path"].clone(), self.of["strings"] == "on");
			let mut set = |k, v: &str| drop(self.of.insert(k, v.to_string()));
			match sql {
				"set role boss" => self.role = "boss",
				"set role low" => self.role = "low",
				"reset role" => self.role = "",
				"set session authorization low" => (self.user, self.role) = ("low", ""),
				"reset session authorization" => (self.user, self.role) = ("boss", ""),
				"set search_path = p" => set("path", "p"),
				"SET search_path TO q" => set("path", "q"),
				"set log_statement = 'all'" | "reset log_statement" if now != "boss" => {
					return Err(());
				}
				"set log_statement = 'all'" => set("log", "all"),
				"reset log_statement" => set("log", ""),
				"set default_text_search_config = 'c'" => {
					set("search", &format!("{path}.c"));
				}
				"set datestyle = 'SQL'" => set("style", "SQL"),
				"set datestyle = 'ISO'" => set("style", "ISO"),
				"set datestyle = 'DMY'" => set("order", "DMY"),
				"set datestyle = 'ISO, MDY'" => {
					set("style", "ISO");
					set("order", "MDY");
				}
				"set standard_conforming_strings = off" => set("strings", "off"),
				"set standard_conforming_strings = on" => set("strings", "on"),
				r"set app.b = 'x\\y'" => {
					let read = if plain { r"x\\y" } else { r"x\y" };
					set("b", read);
				}
				"set session characteristics as transaction read only" => set("ro", "on"),
				"set session characteristics as transaction read write" => set("ro", "off"),
				"set session characteristics as transaction isolation level serializable" => {
					set("level", "serializable");
				}
				"set default_transaction_read_only = on" => set("ro", "on"),
				"set time zone 'UTC'" | "set timezone = 'UTC'" => set("zone", "UTC"),
				"set time zone 'CET'" => set("zone", "CET"),
				"reset timezone" => set("zone", ""),
				_ => {
					let n = sql.strip_prefix("set app.a = ").expect(sql);
					set("a", n);
				}
			}
			Ok(())
		}
	}

	const COMMANDS: [&str; 29] = [
		"set role boss",
		"set role low",
		"reset role",
		"set session authorization low",
		"reset session authorization",
		"set search_path = p",
		"SET search_path TO q",
		"set log_statement = 'all'",
		"reset log_statement",
		"set default_text_search_config = 'c'",
		"set datestyle = 'SQL'",
		"set datestyle = 'ISO'",
		"set datestyle = 'DMY'",
		"set datestyle = 'ISO, MDY'",
		"set standard_conforming_strings = off",
		"set standard_conforming_strings = on",
		r"set app.b = 'x\\y'",
		"set session characteristics as transaction read only",
		"set session characteristics as transaction read write",
		"set session characteristics as transaction isolation level serializable",
		"set default_transaction_read_only = on",
		"set time zone 'UTC'",
		"set timezone = 'UTC'",
		"set time zone 'CET'",
		"reset timezone",
		"set app.a = 1",
		"set app.a = 2",
		"set app.a = 3",
		"set app.a = 4",
	];

	#[test]
	fn a_shorter_list_leaves_a_server_as_the_whole_one_does() {
		let mut state = 0x9e37_79b9_7f4a_7c15_u64;
		let mut next = |n: usize| {
			state ^= state << 13;
			state ^= state >> 7;
			state ^= state << 17;
			usize::try_from(state % n as u64).unwrap()
		};
		let (mut longest, mut shorter) = (0, 0);
		for row in 0..4000 {
			// Few of them often, or all of them.
			let some: Vec<&str> = (0..2 + next(29))
				.map(|_| COMMANDS[next(COMMANDS.len())])
				.collect();
			let (mut whole, mut sets, mut after) = (Model::new(), Vec::new(), vec![Model::new()]);
			for _ in 0..next(120) {
				let sql = some[next(some.len())];
				let mut then = whole.clone();
				if then.run(sql).is_ok() {
					whole = then;
					sets.push(sql.to_string());
					after.push(whole.clone());
				}
			}
			let stays = standing(&sets);
			let kept: Vec<&String> = (sets.iter().zip(&stays))
				.filter(|(_, s)| **s)
				.map(|(q, _)| q)
				.collect();
			// Each command once at most, but for those another one that stays leans on.
			let twice = |q: &&&String| kept.iter().filter(|k| *k == *q).count() > 1;
			assert!(kept.iter().filter(twice).all(|q| {
				["role", "authorization", "path", "strings"]
					.iter()
					.any(|n| q.contains(n))
			}));
			longest = longest.max(kept.len());
			shorter += sets.len() - kept.len();
			// A new server, and one that had run some of the whole list.
			for had in [0, next(sets.len() + 1), sets.len()] {
				let mut server = after[had].clone();
				for sql in &kept[still_applied(&stays, had)..] {
					assert!(
						server.run(sql).is_ok(),
						"row {row}: {sql} after {had} of {sets:?}: {kept:?}"
					);
				}
				assert_eq!(
					server, whole,
					"row {row}: after {had} of {sets:?}: {kept:?}"
				);
			}
			// Nothing more to leave out.
			let again: Vec<String> = kept.iter().map(|s| s.to_string()).collect();
			assert!(standing(&again).iter().all(|s| *s), "row {row}: {again:?}");
		}
		assert!(
			longest <= 2 * COMMANDS.len() && shorter > 100_000,
			"{longest} at most, {shorter} left out"
		);
	}

	#[test]
	fn a_client_that_sets_its_tenant_each_time_has_a_short_list() {
		let each = |n: usize| {
			vec![
				format!("set role tenant_{n}"),
				format!("SET app.tenant TO '{n}'"),
				format!("set search_path to t{n}, public"),
				format!(
					"select pg_catalog.set_config('request.jwt.claims', '{{\"sub\":{n}}}', false)"
				),
				"reset role".to_string(),
			]
		};
		let sets: Vec<String> = (0..300).flat_map(each).collect();
		let stays = standing(&sets);
		let kept: Vec<&String> = (sets.iter().zip(&stays))
			.filter(|(_, s)| **s)
			.map(|(q, _)| q)
			.collect();
		assert_eq!(kept, each(299).iter().collect::<Vec<_>>());
	}

	#[test]
	fn a_reset_all_and_an_entry_taken_back() {
		let list = |v: &[&str]| -> Vec<String> { v.iter().map(|s| s.to_string()).collect() };
		let sets = list(&[
			DISCARD_ALL,
			"set a.a = 1",
			"",
			"set session authorization x",
			"set a.a = 2",
		]);
		assert_eq!(standing(&sets), [true, false, false, true, true]);
		let sets = list(&["set role x", RESET_ALL, "set role y"]);
		assert_eq!(standing(&sets), [true, true, true]);
		// The second can't go on while the first is on, as the server may have it from the start.
		let (off, on) = ("set log_parser_stats = off", "set log_statement_stats = on");
		assert_eq!(standing(&list(&[off, on, off])), [true, true, true]);
		assert_eq!(standing(&list(&[off, off, on])), [false, true, true]);
	}

	#[test]
	fn a_name_read_without_the_parser_is_the_parsers() {
		let names = [
			"work_mem",
			"App.Tenant",
			"search_path",
			"role",
			"time",
			"timezone",
			"session",
			"local",
			"names",
			"seed",
			"\"Q\"",
			"a.b.c",
			"a.",
			"1a",
			"xml",
			"all",
			"transaction",
			"schema",
			"datestyle",
			"é",
			"a$b",
			"",
		];
		let (mut plain, mut asked) = (0, 0);
		for verb in [
			"set ",
			"SET ",
			"reset ",
			"set session ",
			"set local ",
			"set\t",
			"show ",
		] {
			for name in names {
				for rest in [
					"",
					" = 1",
					"=1",
					" to 1",
					" TO 'x'",
					" to default",
					"\tto 1",
					" to",
					" from current",
					" = a, b",
					"to 1",
					" zone 'UTC'",
					" authorization x",
					" 'latin1'",
					" = 1 -- c",
					" =1; select 2",
				] {
					let sql = format!("{verb}{name}{rest}");
					let Some(got) = plainly_named(&sql) else {
						asked += 1;
						continue;
					};
					// What Postgres doesn't take never stands on the list, nor do two statements.
					if let Some((name, whole)) = analyze::sets(&sql) {
						assert_eq!((&got, got != "datestyle"), (&name, whole), "{sql}");
						plain += 1;
					}
				}
			}
		}
		assert!(plain > 60 && asked > 1000, "{plain} plain, {asked} asked");
	}

	/// A server's connection that answers DISCARD ALL with these messages.
	async fn cleaned(answers: Vec<Message>) -> (bool, Conn) {
		let (near, mut far) = tokio::io::duplex(1 << 12);
		let mut c = Conn {
			reader: FrameReader::of_server(Box::new(near)),
			pid: 1,
			key: Vec::new(),
			prepared: [("n".to_string(), 1)].into(),
			sets_applied: 3,
			sets_list: 0,
			closes_owed: vec!["m".into()],
			tx_applied: 0,
			slot: None,
			since: tokio::time::Instant::now(),
		};
		for m in answers {
			far.write_all(&m.encode()).await.unwrap();
		}
		far.shutdown().await.unwrap();
		let ok = c.discard_all().await;
		(ok, c)
	}

	#[tokio::test]
	async fn a_connection_that_cannot_be_cleaned_is_not_used_again() {
		let ready = |s: u8| Body::new().byte(s).message(b'Z');
		let done = || Body::new().cstr("DISCARD ALL").message(b'C');
		let (ok, c) = cleaned(vec![done(), ready(b'I')]).await;
		assert!(ok && c.prepared.is_empty() && c.sets_applied == 0);
		let refused = refusal_message("25001", "no", "");
		assert!(!cleaned(vec![refused, ready(b'I')]).await.0, "refused");
		assert!(
			!cleaned(vec![done(), ready(b'T')]).await.0,
			"still in a transaction"
		);
		assert!(!cleaned(vec![done()]).await.0, "gone in the middle");
	}
}
