//! The catalog, kept current (L6): read from the home node at start, then again whenever the
//! epoch moves. A router learns of a move by `LISTEN lepis_epoch`; by its heartbeat, which reads
//! the epoch back, within `HEARTBEAT` when a move was made without a notification (a dropped table
//! leaving the catalog inside a two-phase transaction, catalog.sql); and, in case the connection
//! itself broke, by reading the whole catalog every `POLL`.
//!
//! Each router also keeps a heartbeat row in `lepis.router` with the epoch it has loaded: its ack.
//! A cutover (L10, `ops::transfer`) waits for every live router to ack the new epoch before the
//! source lets writes through again; one that does not is named there, and the node fences keep
//! its writes off the old owner (L7).
//!
//! The catalog lives in the database Lepis's service login uses (`LEPIS_SERVICE_DATABASE`), and
//! that database is the cluster. A cluster without a `lepis` schema is empty: every session is
//! the Phase 0 pass-through.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tokio::io::AsyncWriteExt;

use crate::backend::{self, BoxStream};
use crate::catalog::{self, Catalog};
use crate::config::CatalogMode;
use crate::frame::FrameReader;
use crate::scram::ClientCredential;
use crate::server::App;
use crate::wire;

type Conn = FrameReader<BoxStream>;

const POLL: Duration = Duration::from_secs(30);
/// How often the heartbeat is written even when nothing changes: well under the catalog's
/// maximum age, so a router that can reach the home node never comes near it.
const HEARTBEAT: Duration = Duration::from_secs(5);
const RETRY: Duration = Duration::from_secs(2);
/// How long the home node may take to answer one statement on the catalog connection before the
/// connection is taken for dead and made again. Without it a connection whose path went away kept
/// the watch waiting for as long as TCP retried, minutes, and the router refused every statement as
/// out of date while the home answered new connections (the autoscale drill, 2026-12-10). Well under
/// the catalog's maximum age plus one retry, so a router recovers before a client notices twice.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(8);
/// The catalog session's `lock_timeout`: a heartbeat that waits longer on its row gives up and the
/// epoch is read without it (`heartbeat`).
const HEARTBEAT_LOCK_TIMEOUT: &str = "2s";

/// `fut`, or an error once `ANSWER_TIMEOUT` passed: the caller drops the connection.
async fn answered<T>(what: &str, fut: impl std::future::Future<Output = T>) -> Result<T, String> {
	answered_within(ANSWER_TIMEOUT, what, fut).await
}

async fn answered_within<T>(
	limit: Duration,
	what: &str,
	fut: impl std::future::Future<Output = T>,
) -> Result<T, String> {
	tokio::time::timeout(limit, fut).await.map_err(|_| {
		format!(
			"{what}: no answer from the home node within {} ms",
			limit.as_millis()
		)
	})
}

/// How old a router's heartbeat may be, by the home node's clock, and still count as a live
/// router: a cutover waits for the routers under it to ack its epoch and for no other
/// (`ops::transfer::wait_acks`).
pub const ROUTER_FRESH: Duration = Duration::from_secs(15);

/// How long a row of `lepis.router` stays once its heartbeat has stopped, for `/v1/status` to show
/// it as not heard from. A remade router leaves one behind under a new id for good otherwise.
/// Removing it is safe at any age past ROUTER_FRESH: a cutover no longer counts that router, which
/// has already stopped routing, and a router that comes back writes its row again.
const ROUTER_FORGOTTEN_AFTER: Duration = Duration::from_secs(3600);

/// How long a router goes on routing by its catalog after it last heard from the home node,
/// unless `LEPIS_CATALOG_MAX_AGE_MS` says otherwise (`Freshness`).
///
/// The invariant both numbers keep: **any router a cutover does not wait for has already stopped
/// routing.** A heartbeat counts from the moment it was SENT, which is before the home node dates
/// it (`seen_at`), so a router whose heartbeat is older than ROUTER_FRESH last heard from the home
/// more than ROUTER_FRESH ago, and stopped routing ROUTER_FRESH minus the maximum age before the
/// cutover looked. The maximum age is therefore refused at or above ROUTER_FRESH (config.rs).
pub const DEFAULT_CATALOG_MAX_AGE: Duration = Duration::from_secs(10);

/// When this router last heard from the home node, and whether that is too long ago to route by
/// its catalog. A router cut off from the home cannot learn that a range moved: its writes there
/// are refused by the old owner's fence (L7), but its reads would be answered from the old owner's
/// copy, missing what was written on the new owner since. So past the maximum age it refuses
/// statements (router.rs `plan_once`) until the home answers again and its catalog is current.
pub struct Freshness {
	max_age: Duration,
	origin: Instant,
	/// Milliseconds after `origin` of the last word from the home node, plus one; 0 for never.
	heard: AtomicU64,
}

impl Freshness {
	/// `max_age` zero turns the bound off.
	pub fn new(max_age: Duration, origin: Instant) -> Freshness {
		Freshness {
			max_age,
			origin,
			heard: AtomicU64::new(0),
		}
	}

	/// The home node answered something sent at `sent`: the catalog this router holds was current
	/// then. Never moves back.
	pub fn heard(&self, sent: Instant) {
		let ms = sent.saturating_duration_since(self.origin).as_millis() as u64 + 1;
		self.heard.fetch_max(ms, Ordering::Relaxed);
	}

	/// How long ago the home was last heard from, when that is longer than the maximum age (or
	/// it never was); None while the catalog may be routed by.
	pub fn stale_at(&self, now: Instant) -> Option<Duration> {
		if self.max_age.is_zero() {
			return None;
		}
		let heard = self.heard.load(Ordering::Relaxed);
		let since = now.saturating_duration_since(self.origin);
		let age = match heard {
			0 => since,
			ms => since.saturating_sub(Duration::from_millis(ms - 1)),
		};
		(heard == 0 || age > self.max_age).then_some(age)
	}
}

pub(crate) async fn service_conn(app: &App) -> Result<Conn, String> {
	service_conn_to(app, &app.config.home()).await
}

async fn service_conn_to(app: &App, node: &crate::config::NodeAddress) -> Result<Conn, String> {
	let s = &app.config.service;
	let params = vec![
		("user".to_string(), s.user.clone()),
		("database".to_string(), s.database.clone()),
		(
			"application_name".to_string(),
			"snout-lepis catalog".to_string(),
		),
		// The heartbeat is the router's own bookkeeping: it need not wait for a synchronous standby,
		// and no row lock may hold it longer than a heartbeat. Live (the autoscale drill,
		// 2026-12-10), a heartbeat whose commit waited on a standby that had just begun to stream
		// held its row for 35 s, every heartbeat after it queued behind it, and the router refused
		// statements as out of date while the home answered everything else.
		("synchronous_commit".to_string(), "local".to_string()),
		(
			"lock_timeout".to_string(),
			HEARTBEAT_LOCK_TIMEOUT.to_string(),
		),
	];
	backend::connect(
		node,
		app.node_tls().as_ref(),
		&params,
		ClientCredential::Password(s.password.clone()),
	)
	.await
	.map(|b| FrameReader::of_server(b.stream))
	.map_err(|e| format!("service login to {node}: {e}"))
}

/// SQL: whether this copy is not the primary, or is one no longer: in recovery, or fenced by its guard
/// (L21). Its catalog stands still from then on while another copy's moves, so what it answers never
/// counts as heard from the home (`Freshness::heard`).
macro_rules! aside_sql {
	() => {
		"(pg_is_in_recovery() or current_setting('synchronous_standby_names') = 'lepis_fenced')"
	};
}

/// Whether the node on `b` stands aside now.
async fn stands_aside(b: &mut Conn) -> Result<bool, String> {
	let rows = one(b, concat!("select ", aside_sql!())).await?;
	Ok(rows
		.first()
		.and_then(|r| r.first().cloned().flatten())
		.as_deref()
		!= Some("f"))
}

/// What a copy of the home says of writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Says {
	/// It takes them.
	Writes,
	/// It is not the primary, or is one no longer: in recovery, or fenced by its guard (L21).
	Aside,
	/// The primary, read-only for a reason of its own: no other copy will take its writes.
	ReadOnly,
}

/// What `node` says now: what `follow.rs` asks each home of a set of copies, and a home's own router
/// of its one.
pub(crate) async fn says(app: &App, node: &crate::config::NodeAddress) -> Result<Says, String> {
	let mut b = service_conn_to(app, node).await?;
	let rows = one(
		&mut b,
		concat!(
			"select ",
			aside_sql!(),
			", current_setting('default_transaction_read_only')"
		),
	)
	.await?;
	let _ = b.get_mut().shutdown().await;
	let row = rows.first().ok_or("no row")?;
	let value = |i: usize| row.get(i).cloned().flatten();
	Ok(match (value(0).as_deref(), value(1).as_deref()) {
		(Some("f"), Some("off")) => Says::Writes,
		(Some("f"), _) => Says::ReadOnly,
		_ => Says::Aside,
	})
}

/// One simple-protocol statement and its rows as text. Notifications that arrive meanwhile are
/// dropped: the caller reads the epoch itself right after.
pub(crate) async fn one(b: &mut Conn, sql: &str) -> Result<Vec<Vec<Option<String>>>, String> {
	let mut notified = false;
	exchange(b, sql, &mut notified).await
}

/// `one`, noting whether a notification arrived while it ran.
async fn exchange(
	b: &mut Conn,
	sql: &str,
	notified: &mut bool,
) -> Result<Vec<Vec<Option<String>>>, String> {
	let w = b.get_mut();
	w.write_all(&wire::query(sql).encode())
		.await
		.map_err(|e| e.to_string())?;
	w.flush().await.map_err(|e| e.to_string())?;
	let mut rows = Vec::new();
	let mut error = None;
	loop {
		let m = b.next().await.map_err(|e| e.to_string())?;
		match m.tag {
			b'D' => rows.push(
				wire::parse_data_row(&m.body)
					.map_err(|e| e.to_string())?
					.into_iter()
					.map(|c| c.map(|v| String::from_utf8_lossy(&v).into_owned()))
					.collect(),
			),
			b'E' => {
				let f = wire::parse_error_fields(&m.body);
				error = f.into_iter().find(|(k, _)| *k == b'M').map(|(_, v)| v);
			}
			b'A' => *notified = true,
			b'Z' => break,
			_ => {}
		}
	}
	match error {
		Some(e) => Err(format!("{sql}: {e}")),
		None => Ok(rows),
	}
}

/// Reads the whole catalog, or None when the cluster has none.
pub async fn read(b: &mut Conn) -> Result<Option<Catalog>, String> {
	let exists = one(b, "select to_regclass('lepis.cluster') is not null").await?;
	if exists
		.first()
		.and_then(|r| r.first().cloned().flatten())
		.as_deref()
		!= Some("t")
	{
		return Ok(None);
	}
	// One snapshot: the six reads see the same catalog.
	one(b, "begin isolation level repeatable read read only").await?;
	let result = async {
		let epoch = one(b, catalog::LOAD_EPOCH)
			.await?
			.first()
			.and_then(|r| r.first().cloned().flatten())
			.and_then(|v| v.parse().ok())
			.ok_or("the catalog has no epoch")?;
		let nodes = one(b, catalog::LOAD_NODES).await?;
		let keyspaces = one(b, catalog::LOAD_KEYSPACES).await?;
		let ranges = one(b, catalog::LOAD_RANGES).await?;
		let pins = one(b, catalog::LOAD_PINS).await?;
		let relations = one(b, catalog::LOAD_RELATIONS).await?;
		let chunks = one(b, catalog::LOAD_CHUNKS).await?;
		Catalog::from_rows(
			epoch, &nodes, &keyspaces, &ranges, &pins, &relations, &chunks,
		)
		.map_err(|e| format!("the catalog is not usable: {e}"))
	}
	.await;
	let _ = one(b, "rollback").await;
	result.map(Some)
}

/// Loads the catalog once, before the first client is accepted. A catalog that cannot be read
/// stops the router: serving without it would send rows to the wrong node.
pub async fn load(app: &Arc<App>) -> Result<(), String> {
	let mut b = service_conn(app).await?;
	let sent = Instant::now();
	let c = answered("reading the catalog", read(&mut b)).await??;
	let aside = answered("reading the catalog", stands_aside(&mut b)).await??;
	let _ = b.get_mut().write_all(&wire::terminate().encode()).await;
	app.set_catalog(c);
	if !aside {
		app.freshness.heard(sent);
	}
	Ok(())
}

/// Keeps the catalog current for as long as the router runs.
pub async fn watch(app: Arc<App>) {
	let id = crate::ops::engine::runner_id();
	loop {
		crate::follow::look(&app).await;
		let home = app.config.home();
		let watched = tokio::select! {
			biased;
			// The copy watched so far may go on running, fenced; this router's row and its next catalog
			// are on the new home, and a cutover there waits for no router without a row.
			() = app.config.homes.left(&home) => {
				tracing::info!(from = %home, to = %app.config.home(), "the home moved: the catalog is watched there");
				continue;
			}
			watched = watch_once(&app, &home, &id) => watched,
		};
		if let Err(e) = watched {
			tracing::warn!("catalog watch: {e}; reconnecting");
		}
		// A fence ends this connection before it ends anything else here.
		crate::follow::look(&app).await;
		tokio::time::sleep(RETRY).await;
	}
}

async fn watch_once(
	app: &Arc<App>,
	home: &crate::config::NodeAddress,
	id: &str,
) -> Result<(), String> {
	let mut b = service_conn_to(app, home).await?;
	answered("listening", one(&mut b, "listen lepis_epoch")).await??;
	let mut last_read = tokio::time::Instant::now();
	let mut notified = true;
	loop {
		// Out of the fence again (a switch given up), with this connection kept.
		if crate::follow::aside(app) {
			crate::follow::look(app).await;
		}
		if !notified && last_read.elapsed() < POLL {
			let epoch = app.catalog().map_or(0, |c| c.epoch);
			notified = answered("the heartbeat", heartbeat(app, &mut b, id, epoch)).await?
				|| wait(&mut b).await?;
			continue;
		}
		last_read = tokio::time::Instant::now();
		let current = app.catalog().map_or(0, |c| c.epoch);
		let sent = Instant::now();
		let fresh = answered("reading the catalog", read(&mut b)).await??;
		let moved = fresh.as_ref().map_or(0, |c| c.epoch) != current
			|| fresh.is_some() != app.catalog().is_some();
		if moved {
			tracing::info!(
				epoch = fresh.as_ref().map_or(0, |c| c.epoch),
				"catalog reloaded"
			);
			app.set_catalog(fresh);
		}
		if !answered("reading the catalog", stands_aside(&mut b)).await?? {
			app.freshness.heard(sent);
		}
		// Other routers' rows are the home's router's to remove; a copy's acks its own alone.
		let mut moved = app.config.catalog != CatalogMode::Route
			&& answered("forgetting gone routers", forget_gone_routers(&mut b)).await?;
		// The ack: this router now routes with this epoch.
		moved |= answered(
			"the heartbeat",
			heartbeat(app, &mut b, id, app.catalog().map_or(0, |c| c.epoch)),
		)
		.await?;
		if moved {
			notified = true;
			continue;
		}
		notified = wait(&mut b).await?;
	}
}

/// Removes the rows of routers long gone, once per catalog read. Its own statement, so a role that
/// may not delete keeps its heartbeat. Returns whether a notification arrived while it ran.
async fn forget_gone_routers(b: &mut Conn) -> bool {
	let sql = format!(
		"delete from lepis.router where seen_at < now() - interval '{} seconds'",
		ROUTER_FORGOTTEN_AFTER.as_secs()
	);
	let mut notified = false;
	if let Err(e) = exchange(b, &sql, &mut notified).await {
		tracing::debug!("forgetting gone routers: {e}");
	}
	notified
}

/// Waits for a notification (true) or the heartbeat interval (false).
pub(crate) async fn wait(b: &mut Conn) -> Result<bool, String> {
	match tokio::time::timeout(HEARTBEAT, b.next()).await {
		Ok(Ok(m)) if m.tag == b'A' => Ok(true),
		Ok(Ok(m)) if matches!(m.tag, b'N' | b'S') => Ok(false),
		Ok(Ok(m)) => Err(format!(
			"unexpected '{}' on the catalog connection",
			char::from(m.tag)
		)),
		Ok(Err(e)) => Err(e.to_string()),
		Err(_) => Ok(false),
	}
}

/// `catalog::LOAD_EPOCH`, and whether the copy that answers stands aside.
const EPOCH_AND_ASIDE: &str = concat!(
	"select epoch, ",
	aside_sql!(),
	" from lepis.cluster where id = 1"
);

/// Writes this router's heartbeat with the epoch it routes by. Returns whether the catalog moved
/// meanwhile, by a notification or by the epoch the heartbeat reads back being another, so the
/// caller reads the catalog again instead of waiting. A cluster with no catalog has nothing to ack.
///
/// A heartbeat that reads back this router's own epoch is the home node saying the catalog is
/// still current (`Freshness::heard`). One that reads back another is how a router a cutover
/// fenced out (`lepis.router.fenced_epoch`, which is always the epoch the cutover wrote) learns of
/// it: the caller reads the catalog at once, within HEARTBEAT of the cutover.
async fn heartbeat(app: &App, b: &mut Conn, id: &str, epoch: i64) -> bool {
	if epoch == 0 {
		return false;
	}
	let sent = Instant::now();
	let sql = format!(
		"insert into lepis.router (id, epoch, seen_at) values ({}, {epoch}, now()) \
		on conflict (id) do update set epoch = excluded.epoch, seen_at = now() \
		returning (select epoch from lepis.cluster where id = 1)",
		catalog::quote_literal(id)
	);
	let mut notified = false;
	let rows = match exchange(b, &sql, &mut notified).await {
		Ok(rows) => rows,
		Err(e) => {
			// The home answered, but not with the epoch: a heartbeat that could not write its row
			// (its lock timed out, or the role may not write) reads the epoch without it, so a home
			// that answers keeps the catalog routed by. A copy that stands aside is no home.
			tracing::debug!("router heartbeat: {e}");
			match exchange(b, EPOCH_AND_ASIDE, &mut notified).await {
				Ok(rows) => rows,
				Err(e) => {
					tracing::debug!("router heartbeat, the epoch: {e}");
					return notified;
				}
			}
		}
	};
	let now = rows
		.first()
		.and_then(|r| r.first().cloned().flatten())
		.and_then(|v| v.parse::<i64>().ok());
	let aside = rows
		.first()
		.and_then(|r| r.get(1).cloned().flatten())
		.is_some_and(|v| v != "f");
	let moved = notified || now.is_some_and(|e| e != epoch);
	if !moved && now.is_some() && !aside {
		app.freshness.heard(sent);
	}
	moved
}

#[cfg(test)]
mod tests {
	use super::*;

	#[tokio::test]
	async fn a_home_that_stops_answering_is_given_up_on_so_the_connection_is_made_again() {
		let gone = answered_within(
			Duration::from_millis(50),
			"the heartbeat",
			std::future::pending::<()>(),
		)
		.await;
		assert!(gone.is_err_and(|e| e.contains("the heartbeat: no answer")));
		let answered =
			answered_within(Duration::from_millis(50), "the heartbeat", async { 7 }).await;
		assert_eq!(answered, Ok(7));
	}

	#[test]
	fn a_catalog_is_routed_by_until_it_is_older_than_the_maximum_age() {
		let t0 = Instant::now();
		let f = Freshness::new(Duration::from_secs(10), t0);
		assert!(
			f.stale_at(t0).is_some(),
			"never heard from the home: not routed by"
		);
		f.heard(t0);
		assert_eq!(f.stale_at(t0 + Duration::from_secs(10)), None);
		assert_eq!(
			f.stale_at(t0 + Duration::from_millis(10_500)),
			Some(Duration::from_millis(10_500))
		);
		// The home answers again: routed by at once.
		f.heard(t0 + Duration::from_secs(12));
		assert_eq!(f.stale_at(t0 + Duration::from_secs(13)), None);
		// An answer to something sent earlier never makes the catalog look older.
		f.heard(t0 + Duration::from_secs(1));
		assert_eq!(f.stale_at(t0 + Duration::from_secs(21)), None);
		assert!(f.stale_at(t0 + Duration::from_secs(23)).is_some());
	}

	#[test]
	fn a_zero_maximum_age_turns_the_bound_off() {
		let t0 = Instant::now();
		let f = Freshness::new(Duration::ZERO, t0);
		assert_eq!(f.stale_at(t0 + Duration::from_secs(3600)), None);
	}

	#[test]
	fn a_router_the_cutover_does_not_wait_for_has_stopped_routing() {
		// The heartbeat is the router's last word to the home; the cutover stops waiting for it
		// ROUTER_FRESH after the home dated it, which is after it was sent.
		assert!(DEFAULT_CATALOG_MAX_AGE < ROUTER_FRESH);
		assert!(HEARTBEAT < DEFAULT_CATALOG_MAX_AGE);
		let sent = Instant::now();
		let f = Freshness::new(DEFAULT_CATALOG_MAX_AGE, sent);
		f.heard(sent);
		assert!(f.stale_at(sent + ROUTER_FRESH).is_some());
	}

	use super::fake::{Home, router, soon};

	#[tokio::test]
	async fn the_catalog_is_watched_on_the_home_in_use() {
		let (a, b) = (Home::new().await, Home::new().await);
		let app = router(&[&a, &b], 10_000);
		load(&app).await.unwrap();
		tokio::spawn(watch(app.clone()));
		soon("the first home's row", || a.rows() > 0).await;
		assert_eq!(b.rows(), 0);
		// Another copy is the home; the first goes on running, fenced.
		a.fence();
		app.config.homes.set(1);
		let moved = Instant::now();
		soon("the new home's row", || b.rows() > 0).await;
		assert!(moved.elapsed() < HEARTBEAT, "{:?}", moved.elapsed());
		soon("the old home let go", || a.watchers() == 0).await;
		assert_eq!(b.watchers(), 1);
	}

	#[tokio::test]
	async fn a_fenced_home_does_not_keep_the_catalog_current_and_a_read_only_one_does() {
		let (fenced, standby, read_only) =
			(Home::new().await, Home::new().await, Home::new().await);
		let homes = [&fenced, &standby, &read_only];
		let apps = homes.map(|h| router(&[h], 6_000));
		for app in &apps {
			load(app).await.unwrap();
			tokio::spawn(watch(app.clone()));
		}
		for h in homes {
			soon("its row", || h.rows() > 0).await;
		}
		fenced.fence();
		standby.demote();
		read_only.read_only();
		let since = Instant::now();
		// Past the maximum age, with heartbeats in between.
		tokio::time::sleep(Duration::from_millis(8_500)).await;
		let stale = apps.map(|app| app.freshness.stale_at(Instant::now()).is_some());
		assert_eq!(stale, [true, true, false], "after {:?}", since.elapsed());
	}

	#[tokio::test]
	async fn a_router_that_starts_on_a_fenced_home_has_not_heard_from_one() {
		let home = Home::new().await;
		home.fence();
		let app = router(&[&home], 10_000);
		load(&app).await.unwrap();
		assert!(app.catalog().is_some());
		assert!(app.freshness.stale_at(Instant::now()).is_some());
	}
}

/// A home node as far as the catalog's reads, the heartbeat and the verifier lookup go.
#[cfg(test)]
pub(crate) mod fake {
	use std::sync::Mutex;
	use std::sync::atomic::{AtomicBool, AtomicUsize};

	use tokio::io::AsyncReadExt;

	use super::*;
	use crate::wire::{Body, ErrorFields, Message};

	#[derive(Default)]
	struct State {
		recovery: AtomicBool,
		fenced: AtomicBool,
		read_only: AtomicBool,
		rows: AtomicUsize,
		watchers: AtomicUsize,
		asked: AtomicUsize,
		slow_ms: AtomicUsize,
		full: AtomicBool,
		verifier: Mutex<String>,
	}

	pub(crate) struct Home {
		pub address: String,
		state: Arc<State>,
	}

	impl Home {
		pub async fn new() -> Home {
			let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
			let address = listener.local_addr().unwrap().to_string();
			let state = Arc::new(State::default());
			let s = state.clone();
			tokio::spawn(async move {
				while let Ok((socket, _)) = listener.accept().await {
					let s = s.clone();
					tokio::spawn(async move {
						let watching = AtomicBool::new(false);
						let _ = serve(socket, &s, &watching).await;
						if watching.into_inner() {
							s.watchers.fetch_sub(1, Ordering::Relaxed);
						}
					});
				}
			});
			Home { address, state }
		}
		/// As a guard's fence leaves it: out of recovery, and read-only.
		pub fn fence(&self) {
			self.state.fenced.store(true, Ordering::Relaxed);
			self.read_only();
		}
		/// A standby.
		pub fn demote(&self) {
			self.state.recovery.store(true, Ordering::Relaxed);
			self.read_only();
		}
		/// The primary, read-only for a reason of its own.
		pub fn read_only(&self) {
			self.state.read_only.store(true, Ordering::Relaxed);
		}
		/// Every connection is taken: a login is refused with 53300.
		pub fn full(&self) {
			self.state.full.store(true, Ordering::Relaxed);
		}
		/// Answers whether it is fenced only after this long.
		pub fn slow(&self, by: Duration) {
			let ms = by.as_millis() as usize;
			self.state.slow_ms.store(ms, Ordering::Relaxed);
		}
		/// How often it was asked whether it is fenced (`fence.rs`).
		pub fn asked(&self) -> usize {
			self.state.asked.load(Ordering::Relaxed)
		}
		/// How often a router wrote its row here.
		pub fn rows(&self) -> usize {
			self.state.rows.load(Ordering::Relaxed)
		}
		/// Connections that listen for the epoch.
		pub fn watchers(&self) -> usize {
			self.state.watchers.load(Ordering::Relaxed)
		}
		/// What the verifier query answers.
		pub fn verifier(&self, v: &str) {
			*self.state.verifier.lock().unwrap() = v.to_string();
		}
	}

	/// A router with these homes, the first in use, as `watch` and the logins see it.
	pub(crate) fn router(homes: &[&Home], max_age_ms: u64) -> Arc<App> {
		let homes: Vec<&str> = homes.iter().map(|h| h.address.as_str()).collect();
		router_with(&homes, max_age_ms)
	}

	/// The same, by the homes' addresses.
	pub(crate) fn router_of(homes: &[&str]) -> Arc<App> {
		router_with(homes, 10_000)
	}

	fn router_with(homes: &[&str], max_age_ms: u64) -> Arc<App> {
		let config = [
			("LEPIS_HOMES", homes.join(",")),
			("LEPIS_HOME_SSLMODE", "disable".into()),
			("LEPIS_SERVICE_USER", "lepis".into()),
			("LEPIS_SERVICE_PASSWORD", "x".into()),
			("LEPIS_CATALOG_MAX_AGE_MS", max_age_ms.to_string()),
		]
		.into_iter()
		.map(|(k, v)| (k.to_string(), v))
		.collect();
		App::new(crate::config::Config::from_map(&config).unwrap()).unwrap()
	}

	/// Waits up to ten seconds for `done`.
	pub(crate) async fn soon(what: &str, done: impl Fn() -> bool) {
		for _ in 0..200 {
			if done() {
				return;
			}
			tokio::time::sleep(Duration::from_millis(50)).await;
		}
		panic!("not within 10 s: {what}");
	}

	async fn serve(
		mut socket: tokio::net::TcpStream,
		s: &State,
		watching: &AtomicBool,
	) -> std::io::Result<()> {
		let n = socket.read_u32().await? as usize;
		let mut startup = vec![0; n - 4];
		socket.read_exact(&mut startup).await?;
		if s.full.load(Ordering::Relaxed) {
			let no = ErrorFields::fatal("53300", "sorry, too many clients already");
			return socket.write_all(&no.message().encode()).await;
		}
		let ready = || Body::new().byte(b'I').message(b'Z');
		let hello = [wire::authentication_ok().encode(), ready().encode()].concat();
		socket.write_all(&hello).await?;
		let mut r = FrameReader::new(socket);
		while let Ok(m) = r.next().await {
			let yes = |b: &AtomicBool| b.load(Ordering::Relaxed);
			let refused = || {
				ErrorFields::error("25006", "cannot execute INSERT in a read-only transaction")
					.message()
			};
			let row = |v: &[&str]| {
				let mut b = Body::new().bytes(&(v.len() as u16).to_be_bytes());
				for v in v {
					b = b.i32(v.len() as i32).bytes(v.as_bytes());
				}
				b.message(b'D')
			};
			let tf = |b: bool| if b { "t" } else { "f" };
			let on = |b: bool| if b { "on" } else { "off" };
			let aside = tf(yes(&s.recovery) || yes(&s.fenced));
			let answer: Option<Message> = match m.tag {
				b'S' => Some(row(&[&s.verifier.lock().unwrap()])),
				b'Q' => {
					let sql = String::from_utf8_lossy(&m.body).into_owned();
					if sql.contains("listen lepis_epoch") {
						watching.store(true, Ordering::Relaxed);
						s.watchers.fetch_add(1, Ordering::Relaxed);
						None
					} else if sql.contains("into lepis.router") {
						if yes(&s.read_only) {
							Some(refused())
						} else {
							s.rows.fetch_add(1, Ordering::Relaxed);
							Some(row(&["1"]))
						}
					} else if sql.contains("to_regclass") {
						Some(row(&["t"]))
					} else if sql.contains("from lepis.node") {
						Some(row(&[
							"1",
							"n1",
							"127.0.0.1",
							"1",
							"app",
							"disable",
							"home",
							"active",
							"190000",
						]))
					} else if sql.contains("from lepis.cluster") {
						Some(if sql.contains("pg_is_in_recovery") {
							row(&["1", aside])
						} else {
							row(&["1"])
						})
					} else if sql.contains("pg_is_in_recovery") {
						Some(row(&[aside, on(yes(&s.read_only))]))
					} else if sql.contains("lepis_fenced") {
						s.asked.fetch_add(1, Ordering::Relaxed);
						let ms = s.slow_ms.load(Ordering::Relaxed) as u64;
						tokio::time::sleep(Duration::from_millis(ms)).await;
						Some(row(&[tf(yes(&s.fenced))]))
					} else {
						None
					}
				}
				_ => continue,
			};
			let mut out = answer.map(|m| m.encode()).unwrap_or_default();
			out.extend_from_slice(&Body::new().cstr("OK").message(b'C').encode());
			out.extend_from_slice(&ready().encode());
			r.get_mut().write_all(&out).await?;
		}
		Ok(())
	}
}
