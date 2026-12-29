//! The listeners and what every session shares: the routing listener (`LEPIS_PORT`) and, when
//! `LEPIS_PASSTHROUGH_PORT` is set, the home pass-through (`passthrough.rs`).

use std::future::Future;
use std::sync::Arc;

use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio_rustls::TlsAcceptor;

use crate::auth::VerifierSource;
use crate::cancel;
use crate::catalog::Catalog;
use crate::config::{CatalogMode, Config};
use crate::live;
use crate::session;
use crate::tls;

pub struct App {
	pub config: Arc<Config>,
	pub tls_acceptor: Option<TlsAcceptor>,
	/// The `tls-server-end-point` binding data of the certificate `tls_acceptor` serves, when
	/// its signature names a hash; SCRAM-SHA-256-PLUS is offered only when this is Some.
	pub channel_binding: Option<Vec<u8>>,
	/// The homes' TLS client configuration, made again when a copy's targets change (`targets.rs`).
	pub node_tls: crate::tls::SharedTls,
	/// The targets file's text last taken (`targets.rs`).
	pub targets_text: std::sync::Mutex<Option<String>>,
	pub verifiers: VerifierSource,
	pub cancels: cancel::Registry,
	/// The sessions that ask the servers who ended a statement, each only while somebody asks (`router/ended.rs`).
	pub askers: crate::router::Askers,
	pub clients: Arc<Semaphore>,
	/// Each node's connections in transaction mode, and the line for them (`gate.rs`).
	pub gates: crate::gate::Gates,
	/// The current catalog snapshot; None when the cluster has no `lepis` schema (live.rs).
	catalog: watch::Sender<Option<Arc<Catalog>>>,
	/// When that one came.
	catalog_at: std::sync::Mutex<Option<std::time::Instant>>,
	/// When the home node last answered, and whether the catalog may still be routed by.
	pub freshness: live::Freshness,
	/// Whether a copy of the home takes writes now; logins wait while none does (`follow.rs`).
	pub taking: crate::follow::Taking,
	/// Whether a server that refused a write as read-only is fenced (`fence.rs`).
	pub fences: crate::fence::Fences,
	/// A schema change went through this router: the data API is to be told soon (`notices.rs`).
	pub schema_changed: tokio::sync::Notify,
	/// Set once when the router is told to stop (`drain`); every session watches it.
	stopping: watch::Sender<bool>,
}

/// A session's view of the router's stop. A client is told FATAL 57P01, as Postgres tells it on a
/// shutdown, so a driver (a serverless one above all) reconnects instead of finding a dead socket.
pub struct Shutdown(watch::Receiver<bool>);

impl Shutdown {
	/// Resolves once the router is stopping, at once if it already is; never when it cannot stop
	/// (its App is gone, or a test's `never`).
	pub async fn wait(&mut self) {
		if self.0.wait_for(|s| *s).await.is_err() {
			std::future::pending::<()>().await;
		}
	}

	/// A stop that never comes, for a relay outside any App.
	pub fn never() -> Shutdown {
		Shutdown(watch::channel(false).1)
	}

	/// A stop a test pulls itself: `send_replace(true)` on the sender.
	#[cfg(test)]
	pub(crate) fn pulled_by_hand() -> (watch::Sender<bool>, Shutdown) {
		let (tx, rx) = watch::channel(false);
		(tx, Shutdown(rx))
	}
}

impl App {
	pub fn new(config: Config) -> Result<Arc<App>, String> {
		let config = Arc::new(config);
		let (tls_acceptor, channel_binding) = match (&config.tls_cert, &config.tls_key) {
			(Some(c), Some(k)) => {
				let (server, binding) = tls::server_config(c, k)?;
				(Some(TlsAcceptor::from(server)), binding)
			}
			_ => (None, None),
		};
		let node_tls: crate::tls::SharedTls =
			Arc::new(std::sync::RwLock::new(tls::client_config(&config.home())?));
		// A routing copy's node certificates, read now: one that is missing stops the router at
		// start, not a client's statement later.
		for (name, node) in &config.nodes.all() {
			tls::client_config(node).map_err(|e| format!("node {name}: {e}"))?;
		}
		let targets_text = std::sync::Mutex::new(config.targets_text.clone());
		let freshness = live::Freshness::new(config.catalog_max_age, std::time::Instant::now());
		Ok(Arc::new(App {
			verifiers: VerifierSource::new(config.clone(), node_tls.clone()),
			clients: Arc::new(Semaphore::new(config.max_clients)),
			gates: crate::gate::Gates::new(config.pool_size, config.queue_wait),
			config,
			tls_acceptor,
			channel_binding,
			node_tls,
			targets_text,
			cancels: cancel::Registry::default(),
			askers: Default::default(),
			catalog: watch::channel(None).0,
			catalog_at: Default::default(),
			freshness,
			taking: crate::follow::Taking::default(),
			fences: crate::fence::Fences::default(),
			schema_changed: tokio::sync::Notify::new(),
			stopping: watch::channel(false).0,
		}))
	}

	/// The homes' TLS client configuration now.
	pub fn node_tls(&self) -> Option<Arc<rustls::ClientConfig>> {
		self.node_tls
			.read()
			.unwrap_or_else(|e| e.into_inner())
			.clone()
	}

	/// The catalog a new statement is routed with. A session takes one snapshot per batch, so a
	/// reload never changes the rules in the middle of one.
	pub fn catalog(&self) -> Option<Arc<Catalog>> {
		self.catalog.borrow().clone()
	}

	pub fn set_catalog(&self, c: Option<Catalog>) {
		self.catalog_came_at(std::time::Instant::now());
		self.catalog.send_replace(c.map(Arc::new));
	}

	pub(crate) fn catalog_came_at(&self, at: std::time::Instant) {
		*self.catalog_at.lock().unwrap_or_else(|e| e.into_inner()) = Some(at);
	}

	/// Whether the router has had this catalog for less than `time`.
	pub fn catalog_came_within(&self, time: std::time::Duration) -> bool {
		(self.catalog_at.lock().unwrap_or_else(|e| e.into_inner()))
			.is_some_and(|at| at.elapsed() < time)
	}

	/// The catalog, and when another one is loaded.
	pub fn catalog_changes(&self) -> watch::Receiver<Option<Arc<Catalog>>> {
		self.catalog.subscribe()
	}

	/// What a session watches to learn the router is stopping.
	pub fn shutdown(&self) -> Shutdown {
		Shutdown(self.stopping.subscribe())
	}
}

/// How long a stopping router gives its sessions to say goodbye: enough to write one message to
/// each, short enough that a restart is not held up by a client that does not read.
pub const SHUTDOWN_GRACE: std::time::Duration = std::time::Duration::from_secs(2);

/// The router's stop, after its listeners are closed: every open session is told FATAL 57P01 at
/// its next message boundary and ends; this returns once they all have, or after `grace`. A client
/// still logging in is closed without a word, as Postgres closes one on a shutdown.
pub async fn drain(app: &App, grace: std::time::Duration) {
	app.stopping.send_replace(true);
	// Every session holds a `max_clients` permit while it lasts: all of them back means all ended.
	let all = u32::try_from(app.config.max_clients).unwrap_or(u32::MAX);
	let open = app
		.config
		.max_clients
		.saturating_sub(app.clients.available_permits());
	match tokio::time::timeout(grace, app.clients.acquire_many(all)).await {
		Ok(_) => tracing::info!(sessions = open, "stopping: every session told and closed"),
		Err(_) => tracing::warn!(
			sessions = open,
			left = app
				.config
				.max_clients
				.saturating_sub(app.clients.available_permits()),
			"stopping: sessions still open after the grace are cut"
		),
	}
}

/// Accepts clients until the listener fails. Each client is its own task; a client over
/// `max_clients` is closed at once rather than queued.
pub async fn serve(app: Arc<App>, listener: TcpListener) -> std::io::Result<()> {
	serve_with(app, listener, None).await
}

/// `serve`, and the home pass-through on `passthrough` when there is one (`passthrough.rs`). It
/// opens once the home is chosen, as the routing listener does, follows the same home, and counts
/// against the same `max_clients`. Either listener failing stops both.
pub async fn serve_with(
	app: Arc<App>,
	listener: TcpListener,
	passthrough: Option<TcpListener>,
) -> std::io::Result<()> {
	// A home that is a set of copies starts on the one that takes writes, and follows it.
	crate::follow::settle(&app, std::time::Duration::from_secs(30)).await;
	tokio::spawn(crate::follow::run(app.clone()));
	tokio::spawn(crate::router::close_old_idle());
	// Not after the catalog: the pass-through never reads it, so a home whose catalog cannot be
	// read is no reason to keep auth and storage waiting.
	let passthrough = async {
		let Some(passthrough) = passthrough else {
			return std::future::pending().await;
		};
		tracing::info!(
			address = %passthrough.local_addr()?,
			home = %app.config.home(),
			"home pass-through listening"
		);
		accept(&app, passthrough, crate::passthrough::run).await
	};
	let routing = async {
		// A copy's router: no catalog, no recovery, no job runner, every session relayed.
		if app.config.catalog == CatalogMode::Off {
			tracing::info!("LEPIS_CATALOG=off: every session is relayed to the home as it is");
			return accept(&app, listener, session::run).await;
		}
		live::load(&app)
			.await
			.map_err(|e| std::io::Error::other(format!("the catalog: {e}")))?;
		// The catalog kept current, and this router's ack of each epoch, on a copy's router too:
		// a cutover waits for it (L10).
		tokio::spawn(live::watch(app.clone()));
		if app.config.catalog == CatalogMode::Route {
			// A sharded project's copy: recovery and the jobs take advisory locks and rights that
			// belong to the home's router, whose recovery also finishes what this one leaves.
			tracing::info!(
				nodes = app.config.nodes.len(),
				"LEPIS_CATALOG=route: routing by the catalog, each node at the address it was given"
			);
			return accept(&app, listener, session::run).await;
		}
		// Phase 3: resolves prepared transactions a crashed coordinator left in doubt.
		tokio::spawn(crate::twopc::recovery(app.clone()));
		// Phase 4: the job runner, and the admin API when LEPIS_ADMIN_ADDR is set.
		crate::admin::spawn(&app);
		// The data API's reload, while the cluster has several nodes.
		tokio::spawn(crate::notices::run(app.clone()));
		// Reads asked for from inside the home node, run through this listener.
		tokio::spawn(crate::reads::run(app.clone(), listener.local_addr()?));
		accept(&app, listener, session::run).await
	};
	tokio::select! {
		r = routing => r,
		r = passthrough => r,
	}
}

/// One listener's accept loop: `session` runs each client in its own task, which holds one of the
/// `max_clients` permits while it lasts.
async fn accept<F, Fut>(app: &Arc<App>, listener: TcpListener, session: F) -> std::io::Result<()>
where
	F: Fn(Arc<App>, TcpStream) -> Fut,
	Fut: Future<Output = ()> + Send + 'static,
{
	loop {
		let (tcp, peer) = listener.accept().await?;
		let Ok(permit) = app.clients.clone().try_acquire_owned() else {
			tracing::warn!(%peer, "too many clients, connection closed");
			drop(tcp);
			continue;
		};
		let run = session(app.clone(), tcp);
		tokio::spawn(async move {
			run.await;
			drop(permit);
		});
	}
}
