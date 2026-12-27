//! What was understood of a statement, by its text: a prepared statement's Bind or a repeated query is not read again.
//! All sessions share it, since the same text means the same to each that has the same catalog and search_path. It holds
//! only what came back, and so many bytes of it: past them, what nobody asked for the longest goes. Forgetting costs a
//! second reading and nothing else.

use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, LazyLock, Mutex, PoisonError};

use super::Analysed;
use crate::catalog::Reading;
use crate::route::Statement;

/// The most that is shared, in bytes. One entry has at most a sixteenth of it.
const SHARED: usize = 16 << 20;
/// How many texts are known to have come once, twice over (`Shared::once`).
const ONCE: usize = 8192;
/// The most a session keeps of what isn't shared, while it runs; past it, it starts over.
const RUNNING: usize = 1 << 20;

static ALL: LazyLock<Mutex<Shared>> = LazyLock::new(|| Mutex::new(Shared::of(SHARED)));

/// A text, and what it is read under.
#[derive(Clone, Copy)]
pub(super) struct Asked<'a> {
	under: Reading,
	path: &'a [String],
	text: &'a str,
	hash: u64,
}

impl<'a> Asked<'a> {
	pub fn new(under: Reading, path: &'a [String], text: &'a str) -> Self {
		let mut h = DefaultHasher::new();
		(under, path, text).hash(&mut h);
		Asked {
			under,
			path,
			text,
			hash: h.finish(),
		}
	}
}

struct Entry {
	under: Reading,
	path: Vec<String>,
	text: String,
	of: Arc<Analysed>,
	weight: usize,
}

impl Entry {
	fn new(q: Asked, of: Arc<Analysed>) -> Self {
		Entry {
			under: q.under,
			path: q.path.to_vec(),
			text: q.text.to_string(),
			weight: weight(q.text, &of),
			of,
		}
	}
}

/// About what an entry takes: the text, by itself and in its statements, and what was found in it.
fn weight(text: &str, a: &Analysed) -> usize {
	let of = |s: &Statement| {
		512 + s.sql.len()
			+ 128 * (s.facts.tables.len() + s.facts.key_joins.len())
			+ 64 * s.facts.insert_keys.as_ref().map_or(0, Vec::len)
	};
	256 + text.len() + crate::pieces::known(a).iter().map(of).sum::<usize>()
}

/// Entries by their hash. Two texts of one hash: the later one stands.
#[derive(Default)]
struct Entries {
	by_hash: HashMap<u64, Entry>,
	bytes: usize,
}

impl Entries {
	fn get(&self, q: Asked) -> Option<&Entry> {
		(self.by_hash.get(&q.hash))
			.filter(|e| e.under == q.under && e.path == q.path && e.text == q.text)
	}

	fn put(&mut self, hash: u64, e: Entry) {
		self.bytes += e.weight;
		if let Some(was) = self.by_hash.insert(hash, e) {
			self.bytes -= was.weight;
		}
	}

	fn take(&mut self, hash: u64) -> Option<Entry> {
		let e = self.by_hash.remove(&hash)?;
		self.bytes -= e.weight;
		Some(e)
	}
}

struct Shared {
	most: usize,
	/// Asked for since `old` was put aside. When it has half of the bytes it becomes `old`, and what is there goes.
	young: Entries,
	old: Entries,
	/// The hashes of texts that came once, in two parts that take turns the same way.
	once: [HashSet<u64>; 2],
}

impl Shared {
	fn of(most: usize) -> Self {
		Shared {
			most,
			young: Entries::default(),
			old: Entries::default(),
			once: Default::default(),
		}
	}

	fn get(&mut self, q: Asked) -> Option<Arc<Analysed>> {
		if let Some(e) = self.young.get(q) {
			return Some(e.of.clone());
		}
		let a = self.old.get(q)?.of.clone();
		if let Some(e) = self.old.take(q.hash) {
			self.keep(q.hash, e);
		}
		Some(a)
	}

	/// Whether it is shared from now on: only a text that came before is.
	fn put(&mut self, q: Asked, a: &Arc<Analysed>) -> bool {
		if !self.once.iter_mut().any(|o| o.remove(&q.hash)) {
			if self.once[0].len() >= ONCE {
				self.once[1] = std::mem::take(&mut self.once[0]);
			}
			self.once[0].insert(q.hash);
			return false;
		}
		let fits = weight(q.text, a) <= self.most / 16;
		if fits {
			self.keep(q.hash, Entry::new(q, a.clone()));
		}
		fits
	}

	fn keep(&mut self, hash: u64, e: Entry) {
		if self.young.bytes + e.weight > self.most / 2 {
			self.old = std::mem::take(&mut self.young);
		}
		self.young.put(hash, e);
	}
}

/// What one session knows: what all share, and until it is at rest what it runs.
#[derive(Default)]
pub(super) struct Known {
	running: Entries,
}

impl Known {
	pub fn get(&self, q: Asked) -> Option<Arc<Analysed>> {
		self.get_of(q, &ALL)
	}

	pub fn put(&mut self, q: Asked, a: &Arc<Analysed>) {
		self.put_to(q, a, &ALL);
	}

	/// Nothing of this session runs any more.
	pub fn at_rest(&mut self) {
		if !self.running.by_hash.is_empty() {
			self.running = Entries::default();
		}
	}

	fn get_of(&self, q: Asked, all: &Mutex<Shared>) -> Option<Arc<Analysed>> {
		if let Some(e) = self.running.get(q) {
			return Some(e.of.clone());
		}
		all.lock().unwrap_or_else(PoisonError::into_inner).get(q)
	}

	fn put_to(&mut self, q: Asked, a: &Arc<Analysed>, all: &Mutex<Shared>) {
		if all.lock().unwrap_or_else(PoisonError::into_inner).put(q, a) {
			return;
		}
		let e = Entry::new(q, a.clone());
		if self.running.bytes + e.weight > RUNNING {
			self.running = Entries::default();
		}
		self.running.put(q.hash, e);
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::catalog::Catalog;

	/// The one catalog these tests read under.
	static READ: LazyLock<Reading> = LazyLock::new(Reading::default);

	fn public() -> Vec<String> {
		vec!["public".into()]
	}

	/// As a session does: read unless it is known, run, at rest. Whether it was known.
	fn run(k: &mut Known, sql: &str, all: &Mutex<Shared>) -> bool {
		let path = public();
		let q = Asked::new(*READ, &path, sql);
		let was = k.get_of(q, all).is_some();
		if !was {
			let read = crate::analyze::analyze(sql, &Catalog::default(), &path);
			k.put_to(q, &Arc::new(read), all);
		}
		assert!(k.get_of(q, all).is_some(), "the one that runs");
		k.at_rest();
		was
	}

	fn held(all: &Mutex<Shared>) -> usize {
		let s = all.lock().unwrap();
		for part in [&s.young, &s.old] {
			let sum: usize = part.by_hash.values().map(|e| e.weight).sum();
			assert_eq!(part.bytes, sum);
		}
		assert!(s.once.iter().all(|o| o.len() <= ONCE));
		s.young.bytes + s.old.bytes
	}

	fn insert(rows: usize, n: usize) -> String {
		let rows: Vec<String> = (0..rows)
			.map(|i| format!("({n}, {i}, 'a value')"))
			.collect();
		format!("insert into t values {}", rows.join(", "))
	}

	#[test]
	fn a_loader_leaves_nothing_behind() {
		let all = Mutex::new(Shared::of(SHARED));
		let mut k = Known::default();
		for n in 0..3000 {
			assert!(!run(&mut k, &insert(20, n), &all));
			assert_eq!(k.running.bytes, 0);
		}
		assert_eq!(held(&all), 0);
	}

	#[test]
	fn what_comes_back_is_read_twice_for_all_sessions() {
		let all = Mutex::new(Shared::of(SHARED));
		let mut of: Vec<Known> = (0..50).map(|_| Known::default()).collect();
		let sql =
			|n: usize| format!("select a, b from t{n} join u on t{n}.id = u.id where u.x = $1");
		let mut read = 0;
		for (i, k) in of.iter_mut().enumerate() {
			for n in 0..300 {
				read += usize::from(!run(k, &sql(n), &all));
				// Beside them others that never come back.
				assert!(!run(k, &format!("select {i}, {n}"), &all));
			}
		}
		assert_eq!(read, 600);
		assert!(held(&all) > 0);
	}

	#[test]
	fn past_the_limit_the_one_not_asked_for_goes() {
		let all = Mutex::new(Shared::of(200_000));
		let mut k = Known::default();
		let kept = "select 'asked for all along'";
		let left = "select 'asked for twice'";
		for sql in [kept, kept, left, left] {
			run(&mut k, sql, &all);
		}
		for n in 0..2000 {
			let sql = format!("select {n}");
			assert!(!run(&mut k, &sql, &all) && !run(&mut k, &sql, &all));
			assert!(run(&mut k, kept, &all), "after {n} others");
			assert!(held(&all) <= 200_000);
		}
		assert!(!run(&mut k, left, &all));
	}

	#[test]
	fn a_long_text_is_known_while_it_runs() {
		let all = Mutex::new(Shared::of(100_000));
		let mut k = Known::default();
		let long = insert(1000, 1);
		assert!((0..4).all(|_| !run(&mut k, &long, &all)));
		assert_eq!(held(&all), 0);
		// Within the limit of one entry it is shared like any other.
		let all = Mutex::new(Shared::of(SHARED));
		assert_eq!(
			[0; 3].map(|_| run(&mut k, &long, &all)),
			[false, false, true]
		);
	}

	#[test]
	fn a_batch_keeps_so_much_of_its_own() {
		let all = Mutex::new(Shared::of(SHARED));
		let mut k = Known::default();
		let path = public();
		let read = Arc::new(crate::analyze::analyze(
			"select 1",
			&Catalog::default(),
			&path,
		));
		for n in 0..300 {
			let sql = format!("select {n} -- {}", "x".repeat(20_000));
			let q = Asked::new(*READ, &path, &sql);
			k.put_to(q, &read, &all);
			assert!(k.get_of(q, &all).is_some() && k.running.bytes <= RUNNING);
		}
		assert!(k.running.by_hash.len() > 1);
	}

	#[test]
	fn another_catalog_or_path_is_another_reading() {
		let all = Mutex::new(Shared::of(SHARED));
		let mut k = Known::default();
		let (public, app) = (public(), vec!["app".to_string()]);
		let a = Arc::new(crate::analyze::analyze(
			"select 1",
			&Catalog::default(),
			&public,
		));
		let q = Asked::new(*READ, &public, "select 1");
		k.put_to(q, &a, &all);
		k.put_to(q, &a, &all);
		k.at_rest();
		assert!(k.get_of(q, &all).is_some());
		assert!(
			k.get_of(
				Asked::new(Catalog::default().reading, &public, "select 1"),
				&all
			)
			.is_none()
		);
		assert!(
			k.get_of(Asked::new(*READ, &app, "select 1"), &all)
				.is_none()
		);
		// One hash for two texts: never the other's reading.
		let other = Asked {
			text: "select 2",
			..q
		};
		assert!(k.get_of(other, &all).is_none());
	}
}
