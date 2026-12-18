//! A router whose home is a set of copies of one database (`LEPIS_HOMES`): it uses the one that is
//! the primary now, and follows a failover with nothing told to it (one router per host, so every
//! service copy reaches the current primary on loopback).
//!
//! The primary is the copy that takes writes: out of recovery and not
//! `default_transaction_read_only`. The second half matters: a guard's fence leaves an old
//! primary out of recovery but read-only (L21), and a router that took "not in recovery" alone
//! would send writes to the one copy that must refuse them. Every copy is asked each
//! `FOLLOW_EVERY`; exactly one taking writes becomes the home, none keeps the last (a failover in
//! flight, or the witness's lease running out), and two keep the current one if it is one of them.
//! A session opened meanwhile on a copy that stopped taking writes is ended by the guard's fence
//! (which terminates every client session) and reconnects to the new home.
//!
//! **A planned switch is held, never refused**. From the fence until the
//! other copy is promoted no copy takes writes, and a session opened then would be told "cannot
//! execute INSERT in a read-only transaction". So once the home itself says it takes none, a login
//! waits here (`hold`) until a copy does, for `HOLD` from when that began; past it, sessions open on
//! what there is, as before, so a pair that stays fenced can still be read. A home that does not
//! answer is not held for: that may be a busy one, and a wait would only add to it. Nor is one that is
//! read-only for a reason of its own (a project over its storage).
//!
//! **A lost primary is waited for, never refused.** Its server gone, the home does not answer and the
//! other copy takes no writes until the witness grants it the primary's place (about ten seconds). A
//! login whose password lookup or session meets that waits (`await_writes`) until a copy takes writes,
//! for `HOLD` from when it began, and is made there: only a login that would otherwise be refused, so
//! a busy home that still answers its logins holds nobody up.
//!
//! **The home's own router** has one home, its pod, and cannot follow. Once that is fenced, or is a
//! standby, it closes a new login without a word (`aside`), and the door, which has sent nothing on to
//! the client, takes it to one of the project's other routers, which hold it as above.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use tokio::sync::{Mutex, watch};
use tokio::time::Instant;

use crate::backend::{Backend, BackendError};
use crate::config::CatalogMode;
use crate::live::{self, Says};
use crate::server::App;
use crate::wire::Message;

/// How often every copy is asked: well inside the guards' lease (10 s), so a promotion is
/// followed within about a second of the new primary taking writes.
pub const FOLLOW_EVERY: Duration = Duration::from_secs(1);

/// How long one copy has to answer: a dead one must not hold up asking the next.
pub const ASK_TIMEOUT: Duration = Duration::from_millis(700);

/// How long logins wait for a copy that takes writes, from when the home said it does not: past the
/// longest planned switch seen, and inside the minute a client has to finish logging in.
pub const HOLD: Duration = Duration::from_secs(30);

/// How old the last round may be for a session whose login this router does not read (the
/// pass-through): a fence inside it is the one such a session could still meet.
pub const FRESH: Duration = Duration::from_millis(250);

/// What the follower knows, shared with every login.
pub struct Taking {
	/// Since when no copy takes writes, the home having said so itself; None when one does.
	none_since: watch::Sender<Option<Instant>>,
	/// When the last round began. Held while one runs, so logins that ask together ask once.
	round: Mutex<Option<Instant>>,
	/// A home's own router: its one home is fenced, or a standby.
	aside: AtomicBool,
	/// Whether a copy took writes in the last round.
	writes: AtomicBool,
}

impl Default for Taking {
	fn default() -> Taking {
		Taking {
			none_since: watch::channel(None).0,
			round: Mutex::new(None),
			aside: AtomicBool::new(false),
			writes: AtomicBool::new(true),
		}
	}
}

/// What each copy says, by index into the homes; None when it did not answer in time.
async fn ask(app: &App) -> Vec<Option<Says>> {
	let mut said = Vec::new();
	for node in app.config.homes.all().iter() {
		said.push(
			match tokio::time::timeout(ASK_TIMEOUT, live::says(app, node)).await {
				Ok(Ok(says)) => Some(says),
				_ => None,
			},
		);
	}
	said
}

/// Whether new logins leave this router: it is its home's own, and that takes no writes as the
/// primary any more.
pub fn aside(app: &App) -> bool {
	app.taking.aside.load(Ordering::Relaxed)
}

/// Asks a home's own router's one home whether it is still the primary (`aside`). Again a moment
/// later when it is not answered: a fence ends sessions more than once.
pub async fn look(app: &App) {
	if app.config.homes.all().len() > 1 || app.config.catalog == CatalogMode::Route {
		return;
	}
	for wait in [0, 50, 150] {
		tokio::time::sleep(Duration::from_millis(wait)).await;
		let Ok(Ok(says)) =
			tokio::time::timeout(ASK_TIMEOUT, live::says(app, &app.config.home())).await
		else {
			continue;
		};
		let now = says == Says::Aside;
		if app.taking.aside.swap(now, Ordering::Relaxed) != now {
			if now {
				tracing::warn!(
					"the home is not the primary any more: logins go to the other routers"
				);
			} else {
				tracing::info!("the home is the primary: logins are taken again");
			}
		}
		return;
	}
}

fn writable(said: &[Option<Says>]) -> Vec<usize> {
	(0..said.len())
		.filter(|i| said[*i] == Some(Says::Writes))
		.collect()
}

/// Since when no copy takes writes, after a round: from the first round in which the home itself said
/// no, until one in which a copy takes them.
fn none_since(
	before: Option<Instant>,
	said: &[Option<Says>],
	current: usize,
	now: Instant,
) -> Option<Instant> {
	if said.contains(&Some(Says::Writes)) {
		return None;
	}
	before.or_else(|| (said.get(current) == Some(&Some(Says::Aside))).then_some(now))
}

/// Which home to use, given the copies that take writes and the one in use: see the module comment.
pub fn choose(writable: &[usize], current: usize) -> usize {
	match writable {
		[] => current,
		[only] => *only,
		many if many.contains(&current) => current,
		many => many[0],
	}
}

/// One round: asks every copy and moves the home if the primary moved. True when it moved.
pub async fn follow_once(app: &App) -> bool {
	let mut round = app.taking.round.lock().await;
	*round = Some(Instant::now());
	one_round(app).await
}

/// A round begun no earlier than `since`: one already made since then will do.
async fn round_since(app: &App, since: Instant) {
	let mut round = app.taking.round.lock().await;
	if round.is_none_or(|at| at < since) {
		*round = Some(Instant::now());
		one_round(app).await;
	}
}

async fn one_round(app: &App) -> bool {
	let current = app.config.homes.index();
	let said = ask(app).await;
	let writable = writable(&said);
	app.taking
		.writes
		.store(!writable.is_empty(), Ordering::Relaxed);
	let moved = take(app, current, &writable);
	// After the home is set: a login let go finds the copy it waited for.
	let before = *app.taking.none_since.borrow();
	let now = none_since(before, &said, current, Instant::now());
	if now != before {
		match before {
			None => tracing::warn!("no copy takes writes: logins wait for one"),
			Some(at) => tracing::warn!(
				after_ms = at.elapsed().as_millis() as u64,
				"a copy takes writes again"
			),
		}
		app.taking.none_since.send_replace(now);
	}
	moved
}

/// Waits while no copy of the home takes writes, until one does or `HOLD` is over. At once for a
/// single home.
pub async fn hold(app: &App) {
	if app.config.homes.all().len() < 2 {
		return;
	}
	let mut taking = app.taking.none_since.subscribe();
	let Some(since) = *taking.borrow_and_update() else {
		return;
	};
	let _ = tokio::time::timeout_at(since + HOLD, taking.wait_for(Option::is_none)).await;
}

/// `hold`, asked of the copies first when the last round is older than `FRESH`.
pub async fn hold_fresh(app: &App) {
	if app.config.homes.all().len() < 2 {
		return;
	}
	let now = Instant::now();
	round_since(app, now.checked_sub(FRESH).unwrap_or(now)).await;
	hold(app).await;
}

/// How often a login waiting for a lost primary's place to be taken asks the copies.
const WAIT_EVERY: Duration = Duration::from_millis(250);

/// Whether a copy takes writes, asked of the copies now. Yes for a single home, which has no other.
pub async fn someone_writes(app: &App) -> bool {
	if app.config.homes.all().len() < 2 {
		return true;
	}
	round_since(app, Instant::now()).await;
	app.taking.writes.load(Ordering::Relaxed)
}

/// Waits, asking the copies each `WAIT_EVERY`, until one takes writes or `HOLD` from `since` is over:
/// the primary lost and its place not taken yet. True when one does, the home moved to it.
pub async fn await_writes(app: &App, since: Instant) -> bool {
	if app.config.homes.all().len() < 2 {
		return false;
	}
	let mut said = false;
	loop {
		round_since(app, Instant::now()).await;
		if app.taking.writes.load(Ordering::Relaxed) {
			return true;
		}
		if since.elapsed() >= HOLD {
			tracing::warn!("no copy took writes in time: the login is refused");
			return false;
		}
		if !said {
			said = true;
			tracing::warn!("the home does not answer and no copy takes writes: the login waits");
		}
		tokio::time::sleep(WAIT_EVERY).await;
	}
}

/// How often a login that may have met a fence is tried again, and the wait between two tries while
/// the copies do not say so yet.
pub const TRIES: usize = 10;
const AGAIN: Duration = Duration::from_millis(100);
pub const CUT_WITHIN: Duration = Duration::from_secs(2);

/// Why a session just tried on the home may have met a fence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Doubt {
	/// Its opening says read-only: a fence the follower has not seen yet, or a role that defaults to it.
	ReadOnly,
	/// It was ended halfway through the login, or its home was just restarting.
	Cut,
}

/// `took`: how long the try lasted. A home that did not answer in time is not asked again and again.
pub fn doubt(opened: &Result<Backend, BackendError>, took: Duration) -> Option<Doubt> {
	match opened {
		Ok(b) => says_read_only(&b.opening).then_some(Doubt::ReadOnly),
		Err(BackendError::Refused(m)) => ended_by_the_server(m).then_some(Doubt::Cut),
		Err(BackendError::Unreachable(_)) => (took < CUT_WITHIN).then_some(Doubt::Cut),
		Err(BackendError::Unsupported(_)) => None,
	}
}

/// Whether a session in doubt is to be opened again. The copies are asked now: when none takes writes,
/// or another one does, yes, after waiting as `hold` does. One that was cut while no copy takes writes,
/// its home lost, waits for one (`await_writes`, from `waiting`, when the login began to wait).
/// Otherwise only one that was cut, a moment later: a fence ends sessions before every process has
/// its settings.
pub async fn open_again(
	app: &App,
	tried: &crate::config::NodeAddress,
	doubt: Doubt,
	waiting: Instant,
) -> bool {
	if app.config.homes.all().len() < 2 {
		return false;
	}
	round_since(app, Instant::now()).await;
	let since = *app.taking.none_since.borrow();
	let held = since.is_some_and(|at| at.elapsed() < HOLD);
	hold(app).await;
	let home = app.config.home();
	if held || home.host != tried.host || home.port != tried.port {
		return true;
	}
	if doubt == Doubt::Cut && !app.taking.writes.load(Ordering::Relaxed) {
		return await_writes(app, waiting).await;
	}
	if doubt == Doubt::Cut {
		tokio::time::sleep(AGAIN).await;
	}
	doubt == Doubt::Cut
}

/// FATAL 57P01: an administrator (the fence) ended the session.
pub fn ended_by_the_server(m: &Message) -> bool {
	m.body.split(|b| *b == 0).any(|field| field == b"C57P01")
}

/// Whether a session's opening (its ParameterStatus messages) says it starts read-only.
fn says_read_only(opening: &[Message]) -> bool {
	opening.iter().any(|m| {
		m.tag == b'S'
			&& (m.body == b"default_transaction_read_only\0on\0"
				|| m.body == b"in_hot_standby\0on\0")
	})
}

fn take(app: &App, current: usize, found: &[usize]) -> bool {
	if found.len() > 1 {
		tracing::warn!(
			?found,
			"more than one copy takes writes; keeping the one in use"
		);
	}
	let next = choose(found, current);
	if next == current {
		return false;
	}
	let all = app.config.homes.all();
	tracing::warn!(from = %all[current], to = %all[next], "the primary moved; following it");
	app.config.homes.set(next);
	true
}

/// Before the router serves: the home is the copy that takes writes, waiting up to `wait` for
/// one (a router started during a failover). After that it starts on whatever it has.
pub async fn settle(app: &App, wait: Duration) {
	if app.config.homes.all().len() < 2 {
		return;
	}
	let started = tokio::time::Instant::now();
	loop {
		follow_once(app).await;
		if !writable(&ask(app).await).is_empty() || started.elapsed() >= wait {
			tracing::info!(home = %app.config.home(), "home chosen among the copies");
			return;
		}
		tokio::time::sleep(FOLLOW_EVERY).await;
	}
}

/// The follower, for as long as the router runs. Nothing for a single home, unless its homes come
/// from a targets file (`targets.rs`), which it reads again first each time: a home told while it
/// moves is followed within the second it takes writes.
pub async fn run(app: Arc<App>) {
	if app.config.homes.all().len() < 2 && app.config.targets.is_none() {
		return;
	}
	let mut every = tokio::time::interval(FOLLOW_EVERY);
	every.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
	let mut refused: Option<String> = None;
	loop {
		every.tick().await;
		match crate::targets::reload(&app) {
			Ok(_) => refused = None,
			Err(why) => {
				if refused.as_deref() != Some(why.as_str()) {
					tracing::warn!(%why, "the targets file changed and could not be taken; the router keeps what it has");
					refused = Some(why);
				}
			}
		}
		if app.config.homes.all().len() >= 2 {
			follow_once(&app).await;
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn logins_wait_only_once_the_home_says_it_is_not_the_primary() {
		use Says::*;
		let (t, later) = (Instant::now(), Instant::now() + Duration::from_secs(1));
		let both = [Some(Aside), Some(Aside)];
		// Fenced, and the standby still one: from now, and no later round moves that moment.
		assert_eq!(none_since(None, &both, 0, t), Some(t));
		assert_eq!(none_since(Some(t), &both, 0, later), Some(t));
		// The old primary stopping meanwhile does not let them go; a copy that takes writes does.
		assert_eq!(none_since(Some(t), &[None, Some(Aside)], 0, later), Some(t));
		assert_eq!(none_since(Some(t), &[None, Some(Writes)], 0, later), None);
		// A home that does not answer may only be busy, and one over its storage has no other copy
		// to wait for: nobody waits.
		assert_eq!(none_since(None, &[None, Some(Aside)], 0, t), None);
		assert_eq!(none_since(None, &[Some(ReadOnly), Some(Aside)], 0, t), None);
		assert_eq!(none_since(None, &[Some(Writes), Some(Aside)], 0, t), None);
	}

	#[test]
	fn an_opening_says_read_only() {
		let status =
			|name: &str, value: &str| Message::new(b'S', format!("{name}\0{value}\0").into_bytes());
		assert!(says_read_only(&[
			status("TimeZone", "UTC"),
			status("default_transaction_read_only", "on")
		]));
		assert!(says_read_only(&[status("in_hot_standby", "on")]));
		assert!(!says_read_only(&[
			status("default_transaction_read_only", "off"),
			status("in_hot_standby", "off")
		]));
		assert!(!says_read_only(&[]));
	}

	#[test]
	fn the_home_is_the_one_copy_that_takes_writes() {
		// Promoted: the standby takes writes, the old primary (down, or fenced read-only) does not.
		assert_eq!(choose(&[1], 0), 1);
		// Nobody takes writes (a failover in flight): stay where it is.
		assert_eq!(choose(&[], 1), 1);
		// Two at once (should never be): keep the one in use if it is one of them.
		assert_eq!(choose(&[0, 1], 1), 1);
		assert_eq!(choose(&[1, 2], 0), 1);
	}
}
