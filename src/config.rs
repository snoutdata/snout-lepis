//! Configuration, from the environment like every component in the stack.
//!
//! The only node named here is the HOME node (L6): the catalog on it says where everything else
//! is. Phase 0 routes every connection to it.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;

/// How Lepis reaches a node, in libpq's `sslmode` words for the four that mean something.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SslMode {
	/// Plain TCP. Only for a node on the same host or a private network the operator trusts.
	Disable,
	/// Encrypted, certificate not checked.
	Require,
	/// Encrypted, and the certificate is one of `LEPIS_HOME_CA`'s, or chains to one; its name is
	/// not checked (libpq's `verify-ca`). For a home whose own self-signed certificate is pinned,
	/// as a copy's router pins its home's, the way a standby pins its primary's (Metis Phase 10).
	VerifyCa,
	/// Encrypted, certificate chain and host name checked. The default.
	VerifyFull,
}

impl SslMode {
	pub(crate) fn parse(s: &str) -> Option<SslMode> {
		Some(match s {
			"disable" => SslMode::Disable,
			"require" => SslMode::Require,
			"verify-ca" => SslMode::VerifyCa,
			"verify-full" => SslMode::VerifyFull,
			_ => return None,
		})
	}

	pub(crate) fn as_str(self) -> &'static str {
		match self {
			SslMode::Disable => "disable",
			SslMode::Require => "require",
			SslMode::VerifyCa => "verify-ca",
			SslMode::VerifyFull => "verify-full",
		}
	}
}

#[derive(Clone, Debug)]
pub struct NodeAddress {
	pub host: String,
	pub port: u16,
	pub sslmode: SslMode,
	/// A PEM bundle to trust for `verify-full` instead of the public web roots.
	pub ca_file: Option<PathBuf>,
}

/**
 * The home nodes Lepis may log into: one (`LEPIS_HOME`), or the copies of one database
 * (`LEPIS_HOMES`), of which the router uses whichever is the primary now (`follow.rs`): out of
 * recovery and not `default_transaction_read_only`, which a guard's fence turns on. Shared, so the
 * follower's choice is what every session, verifier lookup and catalog read sees next.
 */
#[derive(Clone)]
pub struct Homes {
	list: Arc<RwLock<Vec<NodeAddress>>>,
	current: Arc<RwLock<usize>>,
	/// Told whenever the home may be another one (`left`).
	changed: Arc<tokio::sync::watch::Sender<()>>,
}

impl Homes {
	pub fn new(list: Vec<NodeAddress>) -> Homes {
		assert!(!list.is_empty(), "a home is required");
		Homes {
			list: Arc::new(RwLock::new(list)),
			current: Arc::new(RwLock::new(0)),
			changed: Arc::new(tokio::sync::watch::channel(()).0),
		}
	}

	/// Whether the home in use is another one than `home`.
	pub fn is_other(&self, home: &NodeAddress) -> bool {
		let now = self.current();
		now.host != home.host || now.port != home.port
	}

	/// Waits until the home in use is another one than `home`.
	pub async fn left(&self, home: &NodeAddress) {
		let mut changed = self.changed.subscribe();
		while !self.is_other(home) {
			// Its sender lives as long as `self`.
			let _ = changed.changed().await;
		}
	}

	/// The home in use now.
	pub fn current(&self) -> NodeAddress {
		let list = self.list.read().unwrap_or_else(|e| e.into_inner());
		let i = *self.current.read().unwrap_or_else(|e| e.into_inner());
		list[i.min(list.len() - 1)].clone()
	}

	pub fn all(&self) -> Vec<NodeAddress> {
		self.list.read().unwrap_or_else(|e| e.into_inner()).clone()
	}

	/// Uses `list[i]` from now on.
	pub fn set(&self, i: usize) {
		if i < self.list.read().unwrap_or_else(|e| e.into_inner()).len() {
			*self.current.write().unwrap_or_else(|e| e.into_inner()) = i;
			self.changed.send_replace(());
		}
	}

	/// A copy's router told other homes (`LEPIS_TARGETS_FILE`): the one in use stays in use when it is
	/// still among them (the follower moves on from it once another takes writes), else the first.
	pub fn replace(&self, list: Vec<NodeAddress>) {
		assert!(!list.is_empty(), "a home is required");
		let now = self.current();
		let mut held = self.list.write().unwrap_or_else(|e| e.into_inner());
		let at = list
			.iter()
			.position(|h| h.host == now.host && h.port == now.port)
			.unwrap_or(0);
		*held = list;
		*self.current.write().unwrap_or_else(|e| e.into_inner()) = at;
		drop(held);
		self.changed.send_replace(());
	}

	pub fn index(&self) -> usize {
		*self.current.read().unwrap_or_else(|e| e.into_inner())
	}
}

impl fmt::Debug for Homes {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("Homes")
			.field("list", &self.all())
			.field("current", &self.index())
			.finish()
	}
}

/// A routing copy's nodes by name (`Config::nodes`), replaced when its targets file changes.
#[derive(Clone, Debug, Default)]
pub struct Nodes(Arc<RwLock<BTreeMap<String, NodeAddress>>>);

impl Nodes {
	pub fn new(nodes: BTreeMap<String, NodeAddress>) -> Nodes {
		Nodes(Arc::new(RwLock::new(nodes)))
	}

	pub fn get(&self, name: &str) -> Option<NodeAddress> {
		self.0
			.read()
			.unwrap_or_else(|e| e.into_inner())
			.get(name)
			.cloned()
	}

	pub fn all(&self) -> BTreeMap<String, NodeAddress> {
		self.0.read().unwrap_or_else(|e| e.into_inner()).clone()
	}

	pub fn len(&self) -> usize {
		self.0.read().unwrap_or_else(|e| e.into_inner()).len()
	}

	pub fn is_empty(&self) -> bool {
		self.len() == 0
	}

	pub fn replace(&self, nodes: BTreeMap<String, NodeAddress>) {
		*self.0.write().unwrap_or_else(|e| e.into_inner()) = nodes;
	}
}

/**
 * A copy's router's homes and nodes from a file of its host's (`LEPIS_TARGETS_FILE`), read again
 * whenever it changes (`targets.rs`), so a home that moves or a node added or gone is followed with
 * no restart: a restart closes every client's session, and a router made again for each change cut
 * the copy's writes for as long as it took (the copy-routing drill, 2026-12-14). One line each:
 *
 * ```text
 * home <host>:<port>
 * node <name> <host>:<port>
 * ```
 *
 * Several homes are the copies of one database, the one taking writes used (`follow.rs`): the home
 * and, while it moves, where it is moving to. Each home trusts `LEPIS_HOME_CA` as `LEPIS_HOME` does,
 * each node `LEPIS_NODE_CA_DIR/<name>.pem` as `LEPIS_NODES` does; both are read again with the file,
 * which its host writes last. A line from `#` is a comment (the host's digest of the certificates, so
 * a new one changes the file).
 */
#[derive(Clone, Debug)]
pub struct Targets {
	pub file: PathBuf,
	sslmode: SslMode,
	home_ca: Option<PathBuf>,
	node_ca_dir: Option<PathBuf>,
}

/// A targets file as read: its text, its homes in order, and its nodes by name.
pub type TargetsRead = (String, Vec<NodeAddress>, BTreeMap<String, NodeAddress>);

impl Targets {
	pub fn read(&self) -> Result<TargetsRead, ConfigError> {
		let text = std::fs::read_to_string(&self.file)
			.map_err(|e| ConfigError(format!("LEPIS_TARGETS_FILE {}: {e}", self.file.display())))?;
		let (homes, nodes) = self.parse(&text)?;
		Ok((text, homes, nodes))
	}

	pub fn parse(
		&self,
		text: &str,
	) -> Result<(Vec<NodeAddress>, BTreeMap<String, NodeAddress>), ConfigError> {
		let mut homes: Vec<NodeAddress> = Vec::new();
		let mut nodes = BTreeMap::new();
		for line in text
			.lines()
			.map(str::trim)
			.filter(|l| !l.is_empty() && !l.starts_with('#'))
		{
			let bad = || {
				ConfigError(format!(
					"LEPIS_TARGETS_FILE: not `home <host>:<port>` or `node <name> <host>:<port>`: {line}"
				))
			};
			let words: Vec<&str> = line.split_whitespace().collect();
			match words.as_slice() {
				["home", at] => {
					let (host, port) = host_port(at).ok_or_else(bad)?;
					if homes.iter().any(|h| h.host == host && h.port == port) {
						return Err(ConfigError(format!(
							"LEPIS_TARGETS_FILE: home {at} is named twice"
						)));
					}
					homes.push(NodeAddress {
						host,
						port,
						sslmode: self.sslmode,
						ca_file: self.home_ca.clone(),
					});
				}
				["node", name, at] => {
					let dir = self.node_ca_dir.as_ref().ok_or_else(|| {
						ConfigError("LEPIS_TARGETS_FILE names a node, and only a router with LEPIS_CATALOG=route reaches one".into())
					})?;
					if !node_name_ok(name) {
						return Err(ConfigError(format!(
							"LEPIS_TARGETS_FILE: {name:?} is not a node name"
						)));
					}
					let (host, port) = host_port(at).ok_or_else(bad)?;
					let address = NodeAddress {
						host,
						port,
						sslmode: SslMode::VerifyCa,
						ca_file: Some(dir.join(format!("{name}.pem"))),
					};
					if nodes.insert(name.to_string(), address).is_some() {
						return Err(ConfigError(format!(
							"LEPIS_TARGETS_FILE: node {name} is named twice"
						)));
					}
				}
				_ => return Err(bad()),
			}
		}
		if homes.is_empty() {
			return Err(ConfigError("LEPIS_TARGETS_FILE names no home".into()));
		}
		Ok((homes, nodes))
	}
}

/// `<host>:<port>`, an IPv6 host in brackets or not; None for anything else.
fn host_port(at: &str) -> Option<(String, u16)> {
	let (host, port) = at.rsplit_once(':')?;
	let host = host.trim_start_matches('[').trim_end_matches(']');
	let port: u16 = port.parse().ok()?;
	(!host.is_empty() && port != 0).then(|| (host.to_string(), port))
}

impl fmt::Display for NodeAddress {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		write!(f, "{}:{}", self.host, self.port)
	}
}

/// Lepis's own login to the home node, used to read role verifiers (and, from Phase 1, the
/// catalog). Never a client's credential.
#[derive(Clone)]
pub struct ServiceLogin {
	pub user: String,
	pub password: String,
	pub database: String,
}

impl fmt::Debug for ServiceLogin {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.debug_struct("ServiceLogin")
			.field("user", &self.user)
			.field("database", &self.database)
			.finish_non_exhaustive()
	}
}

#[derive(Clone, Debug)]
pub struct Config {
	pub host: String,
	pub port: u16,
	/// The home pass-through's port on `host` (`LEPIS_PASSTHROUGH_PORT`; None, the default, for
	/// none): a session there is relayed to the current home as it is (`passthrough.rs`).
	pub passthrough_port: Option<u16>,
	pub tls_cert: Option<PathBuf>,
	pub tls_key: Option<PathBuf>,
	pub homes: Homes,
	pub service: ServiceLogin,
	/// Returns one row with one column, the role's `rolpassword`, for `$1` = the role name.
	pub verifier_query: String,
	pub max_clients: usize,
	/// Connections this router may hold on one node in transaction mode (`LEPIS_POOL_SIZE`, 80 by
	/// default; 0 for no limit). Several routers on one cluster each hold this many (`gate.rs`).
	pub pool_size: usize,
	/// How long a client waits for one of them (`LEPIS_QUEUE_WAIT_MS`, 30 s by default).
	pub queue_wait: Duration,
	/// How long the router routes by its catalog after it last heard from the home node; zero
	/// for no limit (live.rs `Freshness`).
	pub catalog_max_age: Duration,
	/// Roles whose clients keep their sessions whatever `pool_mode` says (`LEPIS_SESSION_ROLES`,
	/// comma separated; the data API's login by default, `authenticator` or `snout_gate`): PostgREST
	/// pools for itself and LISTENs for its schema reloads.
	pub session_roles: Vec<String>,
	/// What the router does with the home's catalog (`LEPIS_CATALOG`, `on` by default).
	pub catalog: CatalogMode,
	/// A routing copy's nodes by name (`LEPIS_NODES`, each pinned to `LEPIS_NODE_CA_DIR/<name>.pem`);
	/// empty unless `catalog` is `Route`.
	pub nodes: Nodes,
	/// Where a copy's router reads its homes and nodes, again whenever it changes (`Targets`); None
	/// for `LEPIS_HOME(S)` and `LEPIS_NODES`, read once.
	pub targets: Option<Targets>,
	/// The file's text as it was read at start (`targets.rs` reads it again only when it differs).
	pub targets_text: Option<String>,
}

/// What a router does with the home's catalog (`LEPIS_CATALOG`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CatalogMode {
	/// The home's own router: it routes by the catalog and runs in-doubt recovery, the job runner
	/// and the admin API. The default.
	On,
	/// A copy's router (Metis Phase 10): every session relayed to the home as it is, nothing of
	/// `lepis` read, and no advisory lock taken from the home's own router.
	Off,
	/// A sharded project's copy's router: it routes by the catalog and acks each
	/// epoch as `On` does, but reaches every node but the home by the address and pinned certificate
	/// it was given (`LEPIS_NODES`, `LEPIS_NODE_CA_DIR`), never the catalog's, which are the home
	/// router's view. No in-doubt recovery, job runner or admin API, no other router's old row
	/// removed, and no schema or role change: those belong to the home's router.
	Route,
}

impl Config {
	/// The home node in use now: the only one, or the copy that is the primary (`Homes`).
	pub fn home(&self) -> NodeAddress {
		self.homes.current()
	}

	/// How this router reaches `node` of the catalog. On the home's own router, at the catalog's
	/// address. On a routing copy's, the home is `LEPIS_HOME` and every other node the address it
	/// was given for that name; a node it was not given is never dialled, and the sentence why is
	/// the error.
	pub fn address_of(&self, node: &crate::catalog::Node) -> Result<NodeAddress, String> {
		if self.catalog != CatalogMode::Route {
			return Ok(NodeAddress {
				host: node.host.clone(),
				port: node.port,
				sslmode: node.sslmode,
				ca_file: self.home().ca_file,
			});
		}
		if node.home {
			return Ok(self.home());
		}
		// By what runs it first: a node failed over under its own name is the replica's server now, which
		// the copy was given under the replica's name (in SnoutData Cloud, the pod's ref).
		node.pod
			.as_deref()
			.and_then(|p| self.nodes.get(p))
			.or_else(|| self.nodes.get(&node.name))
			.ok_or_else(|| {
				format!(
					"this copy's router was not given an address for node {}, so it sends nothing there",
					node.name
				)
			})
	}
}

/// Whether `name` may name a node in `LEPIS_NODES`: it also names a file in `LEPIS_NODE_CA_DIR`.
fn node_name_ok(name: &str) -> bool {
	let mut chars = name.chars();
	name.len() <= 63
		&& chars.next().is_some_and(|c| c.is_ascii_alphanumeric())
		&& chars.all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

/// `LEPIS_NODES`: `<node name>=<host>:<port>`, comma separated, each node once, each reached over
/// TLS trusting only `<ca_dir>/<node name>.pem` (`verify-ca`).
fn parse_nodes(list: &str, ca_dir: &Path) -> Result<BTreeMap<String, NodeAddress>, ConfigError> {
	let mut nodes = BTreeMap::new();
	for one in list.split(',').map(str::trim).filter(|one| !one.is_empty()) {
		let bad = || ConfigError(format!("LEPIS_NODES: not <node name>=<host>:<port>: {one}"));
		let (name, at) = one.split_once('=').ok_or_else(bad)?;
		let (name, at) = (name.trim(), at.trim());
		if !node_name_ok(name) {
			return Err(ConfigError(format!(
				"LEPIS_NODES: {name:?} is not a node name (letters, digits, _ and -, from a letter or digit)"
			)));
		}
		let (host, port) = at.rsplit_once(':').ok_or_else(bad)?;
		let host = host.trim_start_matches('[').trim_end_matches(']');
		let port: u16 = port.parse().map_err(|_| bad())?;
		if host.is_empty() || port == 0 {
			return Err(bad());
		}
		let address = NodeAddress {
			host: host.to_string(),
			port,
			sslmode: SslMode::VerifyCa,
			ca_file: Some(ca_dir.join(format!("{name}.pem"))),
		};
		if nodes.insert(name.to_string(), address).is_some() {
			return Err(ConfigError(format!(
				"LEPIS_NODES: node {name} is named twice"
			)));
		}
	}
	// Set, it names one at least: the home alone is LEPIS_NODES absent.
	if nodes.is_empty() {
		return Err(ConfigError(
			"LEPIS_NODES names no node (leave it out for the home alone)".into(),
		));
	}
	Ok(nodes)
}

pub const DEFAULT_VERIFIER_QUERY: &str = "select rolpassword from pg_catalog.pg_authid \
	where rolname = $1 and rolcanlogin and (rolvaliduntil is null or rolvaliduntil > now())";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ConfigError(pub String);

impl fmt::Display for ConfigError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		f.write_str(&self.0)
	}
}

impl std::error::Error for ConfigError {}

impl Config {
	pub fn from_env() -> Result<Config, ConfigError> {
		Config::from_map(&std::env::vars().collect())
	}

	pub fn from_map(env: &HashMap<String, String>) -> Result<Config, ConfigError> {
		let get = |k: &str| env.get(k).filter(|v| !v.is_empty()).cloned();
		let need = |k: &str| get(k).ok_or_else(|| ConfigError(format!("{k} is required")));
		let port = |k: &str, default: u16| -> Result<u16, ConfigError> {
			match get(k) {
				None => Ok(default),
				Some(v) => v
					.parse()
					.map_err(|_| ConfigError(format!("{k}: not a port: {v}"))),
			}
		};

		let targets_file = get("LEPIS_TARGETS_FILE");
		let addresses = match (get("LEPIS_HOME"), get("LEPIS_HOMES")) {
			(Some(_), _) | (_, Some(_)) if targets_file.is_some() => {
				return Err(ConfigError(
					"LEPIS_TARGETS_FILE names the homes: not LEPIS_HOME or LEPIS_HOMES too".into(),
				));
			}
			(None, None) if targets_file.is_some() => Vec::new(),
			(Some(_), Some(_)) => {
				return Err(ConfigError(
					"LEPIS_HOME and LEPIS_HOMES: one home, or the copies of one, not both".into(),
				));
			}
			(Some(one), None) => vec![(one, "LEPIS_HOME")],
			(None, Some(list)) => list
				.split(',')
				.map(|one| (one.trim().to_string(), "LEPIS_HOMES"))
				.filter(|(one, _)| !one.is_empty())
				.collect(),
			(None, None) => {
				return Err(ConfigError(
					"LEPIS_HOME (or LEPIS_HOMES) is required".into(),
				));
			}
		};
		if addresses.is_empty() && targets_file.is_none() {
			return Err(ConfigError("LEPIS_HOMES names no home".into()));
		}
		let mut homes_at = Vec::new();
		for (v, key) in addresses {
			homes_at.push(match v.rsplit_once(':') {
				Some((h, p)) => (
					h.trim_start_matches('[').trim_end_matches(']').to_string(),
					p.parse()
						.map_err(|_| ConfigError(format!("{key}: not host:port: {v}")))?,
				),
				None => (v, 5432),
			});
		}
		let sslmode = match get("LEPIS_HOME_SSLMODE") {
			None => SslMode::VerifyFull,
			Some(v) => SslMode::parse(&v).ok_or_else(|| {
				ConfigError(format!(
					"LEPIS_HOME_SSLMODE: {v} (one of disable, require, verify-ca, verify-full)"
				))
			})?,
		};
		if sslmode == SslMode::VerifyCa && get("LEPIS_HOME_CA").is_none() {
			return Err(ConfigError(
				"LEPIS_HOME_SSLMODE=verify-ca needs LEPIS_HOME_CA, the certificate to trust".into(),
			));
		}
		let tls_cert = get("LEPIS_TLS_CERT").map(PathBuf::from);
		let tls_key = get("LEPIS_TLS_KEY").map(PathBuf::from);
		if tls_cert.is_some() != tls_key.is_some() {
			return Err(ConfigError(
				"LEPIS_TLS_CERT and LEPIS_TLS_KEY go together".into(),
			));
		}
		let max_clients = match get("LEPIS_MAX_CLIENTS") {
			None => 1000,
			Some(v) => v
				.parse()
				.map_err(|_| ConfigError(format!("LEPIS_MAX_CLIENTS: {v}")))?,
		};
		let pool_size = match get("LEPIS_POOL_SIZE") {
			None => 80,
			Some(v) => v
				.parse()
				.map_err(|_| ConfigError(format!("LEPIS_POOL_SIZE: {v}")))?,
		};
		let queue_wait = match get("LEPIS_QUEUE_WAIT_MS") {
			None => Duration::from_secs(30),
			Some(v) => Duration::from_millis(
				v.parse()
					.map_err(|_| ConfigError(format!("LEPIS_QUEUE_WAIT_MS: {v}")))?,
			),
		};
		let session_roles = get("LEPIS_SESSION_ROLES")
			.map_or_else(|| "authenticator,snout_gate".to_string(), |v| v.to_string())
			.split(',')
			.map(str::trim)
			.filter(|role| !role.is_empty())
			.map(str::to_string)
			.collect();
		let catalog_max_age = match get("LEPIS_CATALOG_MAX_AGE_MS") {
			None => crate::live::DEFAULT_CATALOG_MAX_AGE,
			Some(v) => {
				let ms: u64 = v
					.parse()
					.map_err(|_| ConfigError(format!("LEPIS_CATALOG_MAX_AGE_MS: {v}")))?;
				let age = Duration::from_millis(ms);
				// A router a cutover does not wait for must already have stopped routing.
				if age >= crate::live::ROUTER_FRESH {
					return Err(ConfigError(format!(
						"LEPIS_CATALOG_MAX_AGE_MS: {v} must be under {}, the age at which a cutover stops waiting for a router's heartbeat (0 turns the limit off)",
						crate::live::ROUTER_FRESH.as_millis()
					)));
				}
				age
			}
		};
		let catalog = match get("LEPIS_CATALOG").as_deref() {
			None | Some("on") => CatalogMode::On,
			Some("off") => CatalogMode::Off,
			Some("route") => CatalogMode::Route,
			Some(v) => {
				return Err(ConfigError(format!(
					"LEPIS_CATALOG: {v} (on, off or route)"
				)));
			}
		};
		// The admin API's jobs act on the catalog, which a router without one never reads and a
		// copy's router does not change.
		if catalog != CatalogMode::On && get("LEPIS_ADMIN_ADDR").is_some() {
			return Err(ConfigError(format!(
				"LEPIS_CATALOG={} and LEPIS_ADMIN_ADDR: only the home's own router runs jobs",
				if catalog == CatalogMode::Off {
					"off"
				} else {
					"route"
				}
			)));
		}
		// A routing copy's nodes: the address and the certificate of each, from its host. None: the
		// home alone (a cluster drained back to it keeps its tables in chunks, which only a router
		// that reads the catalog writes), and a node the catalog names is then refused, never dialled.
		// A copy's router's homes and nodes from its host's file, read again when it changes.
		let mut targets = None;
		let mut targets_text = None;
		let mut from_file = None;
		if let Some(file) = targets_file {
			if catalog == CatalogMode::On {
				return Err(ConfigError(
					"LEPIS_TARGETS_FILE is a copy's router's (LEPIS_CATALOG=off or route)".into(),
				));
			}
			if get("LEPIS_NODES").is_some() {
				return Err(ConfigError(
					"LEPIS_TARGETS_FILE names the nodes: not LEPIS_NODES too".into(),
				));
			}
			let node_ca_dir = get("LEPIS_NODE_CA_DIR").map(PathBuf::from);
			match (catalog, &node_ca_dir) {
				(CatalogMode::Route, None) => {
					return Err(ConfigError(
						"LEPIS_CATALOG=route needs LEPIS_NODE_CA_DIR, where each node's certificate is"
							.into(),
					));
				}
				(CatalogMode::Off, Some(_)) => {
					return Err(ConfigError(
						"LEPIS_NODE_CA_DIR is for LEPIS_CATALOG=route alone".into(),
					));
				}
				_ => {}
			}
			let t = Targets {
				file: PathBuf::from(file),
				sslmode,
				home_ca: get("LEPIS_HOME_CA").map(PathBuf::from),
				node_ca_dir,
			};
			let (text, homes, nodes) = t.read()?;
			targets = Some(t);
			targets_text = Some(text);
			from_file = Some((homes, nodes));
		}
		let nodes = match (catalog, get("LEPIS_NODES"), get("LEPIS_NODE_CA_DIR")) {
			_ if from_file.is_some() => from_file
				.as_ref()
				.map(|(_, n)| n.clone())
				.unwrap_or_default(),
			(CatalogMode::Route, Some(list), Some(dir)) => parse_nodes(&list, Path::new(&dir))?,
			(CatalogMode::Route, None, _) => BTreeMap::new(),
			(CatalogMode::Route, Some(_), None) => {
				return Err(ConfigError(
					"LEPIS_CATALOG=route needs LEPIS_NODE_CA_DIR, where each node's certificate is"
						.into(),
				));
			}
			(_, None, None) => BTreeMap::new(),
			(_, _, _) => {
				return Err(ConfigError(
					"LEPIS_NODES and LEPIS_NODE_CA_DIR are for LEPIS_CATALOG=route alone".into(),
				));
			}
		};
		let listen_port = port("LEPIS_PORT", 5432)?;
		let passthrough_port = match get("LEPIS_PASSTHROUGH_PORT") {
			None => None,
			Some(_) => {
				let p = port("LEPIS_PASSTHROUGH_PORT", 0)?;
				if p == 0 || p == listen_port {
					return Err(ConfigError(format!(
						"LEPIS_PASSTHROUGH_PORT: {p} (a port of its own, not LEPIS_PORT's {listen_port})"
					)));
				}
				Some(p)
			}
		};
		Ok(Config {
			host: get("LEPIS_HOST").unwrap_or_else(|| "0.0.0.0".into()),
			port: listen_port,
			passthrough_port,
			tls_cert,
			tls_key,
			homes: Homes::new(match from_file {
				Some((homes, _)) => homes,
				None => homes_at
					.into_iter()
					.map(|(host, port)| NodeAddress {
						host,
						port,
						sslmode,
						ca_file: get("LEPIS_HOME_CA").map(PathBuf::from),
					})
					.collect(),
			}),
			service: ServiceLogin {
				user: need("LEPIS_SERVICE_USER")?,
				password: need("LEPIS_SERVICE_PASSWORD")?,
				database: get("LEPIS_SERVICE_DATABASE").unwrap_or_else(|| "postgres".into()),
			},
			verifier_query: get("LEPIS_VERIFIER_QUERY")
				.unwrap_or_else(|| DEFAULT_VERIFIER_QUERY.into()),
			max_clients,
			pool_size,
			queue_wait,
			catalog_max_age,
			session_roles,
			catalog,
			nodes: Nodes::new(nodes),
			targets,
			targets_text,
		})
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn env(pairs: &[(&str, &str)]) -> HashMap<String, String> {
		pairs
			.iter()
			.map(|(k, v)| (k.to_string(), v.to_string()))
			.collect()
	}

	#[test]
	fn defaults_are_strict() {
		let c = Config::from_map(&env(&[
			("LEPIS_HOME", "db.internal:6543"),
			("LEPIS_SERVICE_USER", "lepis"),
			("LEPIS_SERVICE_PASSWORD", "pw"),
		]))
		.unwrap();
		assert_eq!(c.home().host, "db.internal");
		assert_eq!(c.home().port, 6543);
		assert_eq!(c.home().sslmode, SslMode::VerifyFull);
		assert_eq!(c.port, 5432);
		assert_eq!(c.catalog_max_age, crate::live::DEFAULT_CATALOG_MAX_AGE);
		assert!(!format!("{:?}", c.service).contains("pw"));
	}

	#[test]
	fn verify_ca_names_the_certificate_it_trusts() {
		let base = [
			("LEPIS_HOME", "10.0.1.20:15432"),
			("LEPIS_SERVICE_USER", "snoutpod_router"),
			("LEPIS_SERVICE_PASSWORD", "pw"),
			("LEPIS_HOME_SSLMODE", "verify-ca"),
		];
		assert!(Config::from_map(&env(&base)).is_err());
		let mut with = base.to_vec();
		with.push(("LEPIS_HOME_CA", "/tls/home-ca.pem"));
		let c = Config::from_map(&env(&with)).unwrap();
		assert_eq!(c.home().sslmode, SslMode::VerifyCa);
		assert_eq!(
			c.home().ca_file.as_deref(),
			Some(std::path::Path::new("/tls/home-ca.pem"))
		);
		assert_eq!(
			SslMode::parse("verify-ca").map(SslMode::as_str),
			Some("verify-ca")
		);
	}

	#[test]
	fn a_copys_router_reads_no_catalog() {
		let base = [
			("LEPIS_HOME", "10.0.1.20:15432"),
			("LEPIS_SERVICE_USER", "snoutpod_router"),
			("LEPIS_SERVICE_PASSWORD", "pw"),
		];
		assert_eq!(
			Config::from_map(&env(&base)).unwrap().catalog,
			CatalogMode::On
		);
		let with = |v: &str| {
			let mut e = base.to_vec();
			e.push(("LEPIS_CATALOG", v));
			Config::from_map(&env(&e))
		};
		assert_eq!(with("on").unwrap().catalog, CatalogMode::On);
		assert_eq!(with("off").unwrap().catalog, CatalogMode::Off);
		assert!(with("no").is_err());
		let mut admin = base.to_vec();
		admin.extend([
			("LEPIS_CATALOG", "off"),
			("LEPIS_ADMIN_ADDR", "127.0.0.1:7444"),
		]);
		assert!(Config::from_map(&env(&admin)).is_err());
	}

	#[test]
	fn a_sharded_projects_copy_routes_by_the_addresses_it_was_given() {
		let base = [
			("LEPIS_HOME", "10.0.1.20:15432"),
			("LEPIS_SERVICE_USER", "snoutpod_router"),
			("LEPIS_SERVICE_PASSWORD", "pw"),
			("LEPIS_HOME_SSLMODE", "verify-ca"),
			("LEPIS_HOME_CA", "/tls/home-ca.pem"),
		];
		let with = |pairs: &[(&str, &str)]| {
			let mut e = env(&base);
			for (k, v) in pairs {
				e.insert(k.to_string(), v.to_string());
			}
			Config::from_map(&e)
		};
		let route = [
			("LEPIS_CATALOG", "route"),
			("LEPIS_NODES", "n2=10.0.1.21:15433, n3=[fd00::3]:15434"),
			("LEPIS_NODE_CA_DIR", "/tls/nodes"),
		];
		let c = with(&route).unwrap();
		assert_eq!(c.catalog, CatalogMode::Route);
		assert_eq!(c.nodes.len(), 2);
		let n2 = &c.nodes.get("n2").unwrap();
		assert_eq!((n2.host.as_str(), n2.port), ("10.0.1.21", 15433));
		assert_eq!(n2.sslmode, SslMode::VerifyCa);
		assert_eq!(n2.ca_file.as_deref(), Some(Path::new("/tls/nodes/n2.pem")));
		assert_eq!(c.nodes.get("n3").unwrap().to_string(), "fd00::3:15434");

		// Each node by the address it was given, the home by LEPIS_HOME, never the catalog's.
		let node = |name: &str, home: bool| crate::catalog::Node {
			id: crate::catalog::NodeId(if home { 1 } else { 9 }),
			name: name.into(),
			host: "snoutpod-ref".into(),
			port: 5432,
			dbname: "postgres".into(),
			sslmode: SslMode::Disable,
			home,
			state: crate::catalog::NodeState::Active,
			server_version_num: None,
			pod: None,
		};
		let at = c.address_of(&node("n2", false)).unwrap();
		assert_eq!(at.to_string(), "10.0.1.21:15433");
		assert_eq!(at.sslmode, SslMode::VerifyCa);
		let home = c.address_of(&node("home", true)).unwrap();
		assert_eq!(home.to_string(), "10.0.1.20:15432");
		assert_eq!(home.ca_file.as_deref(), Some(Path::new("/tls/home-ca.pem")));
		let e = c.address_of(&node("n4", false)).unwrap_err();
		assert!(e.contains("not given an address for node n4"), "{e}");
		// A node failed over under its own name (n4) to the server the copy was given as n3: by its pod.
		let kept = crate::catalog::Node {
			pod: Some("n3".into()),
			..node("n4", false)
		};
		assert_eq!(c.address_of(&kept).unwrap().to_string(), "fd00::3:15434");
		// A pod the copy was not given falls back to the name.
		let elsewhere = crate::catalog::Node {
			pod: Some("r9".into()),
			..node("n2", false)
		};
		assert_eq!(
			c.address_of(&elsewhere).unwrap().to_string(),
			"10.0.1.21:15433"
		);
		// The home's own router: the catalog's address, as always.
		let on = with(&[]).unwrap();
		assert_eq!(
			on.address_of(&node("n4", false)).unwrap().to_string(),
			"snoutpod-ref:5432"
		);

		// Route needs both, and refuses the admin API.
		let without = |key: &str| {
			let pairs: Vec<_> = route.iter().copied().filter(|(k, _)| *k != key).collect();
			with(&pairs).unwrap_err().0
		};
		assert!(without("LEPIS_NODE_CA_DIR").contains("needs LEPIS_NODE_CA_DIR"));
		// No nodes: the home alone, every other node refused by name.
		let alone = with(&[("LEPIS_CATALOG", "route")]).unwrap();
		assert_eq!(alone.catalog, CatalogMode::Route);
		assert!(alone.nodes.is_empty());
		assert_eq!(
			alone.address_of(&node("home", true)).unwrap().to_string(),
			"10.0.1.20:15432"
		);
		assert!(
			alone
				.address_of(&node("n2", false))
				.unwrap_err()
				.contains("not given an address for node n2")
		);
		let mut admin = route.to_vec();
		admin.push(("LEPIS_ADMIN_ADDR", "127.0.0.1:7444"));
		assert!(with(&admin).unwrap_err().0.contains("LEPIS_CATALOG=route"));

		// Nodes are for route alone.
		for catalog in ["on", "off"] {
			assert!(
				with(&[
					("LEPIS_CATALOG", catalog),
					("LEPIS_NODES", "n2=10.0.1.21:15433")
				])
				.unwrap_err()
				.0
				.contains("alone")
			);
			assert!(
				with(&[
					("LEPIS_CATALOG", catalog),
					("LEPIS_NODE_CA_DIR", "/tls/nodes")
				])
				.is_err()
			);
		}

		// What LEPIS_NODES refuses.
		for bad in [
			"n2",
			"n2=10.0.1.21",
			"n2=10.0.1.21:port",
			"n2=10.0.1.21:0",
			"n2=:15433",
			"=10.0.1.21:15433",
			"../n2=10.0.1.21:15433",
			"n2/x=10.0.1.21:15433",
			"-n2=10.0.1.21:15433",
			"n2=10.0.1.21:15433,n2=10.0.1.22:15433",
			" , ",
		] {
			let mut pairs = route.to_vec();
			pairs[1] = ("LEPIS_NODES", bad);
			assert!(with(&pairs).is_err(), "{bad:?} was taken");
		}
	}

	#[test]
	fn the_catalog_age_stays_under_the_cutovers_wait() {
		let base = [
			("LEPIS_HOME", "h"),
			("LEPIS_SERVICE_USER", "u"),
			("LEPIS_SERVICE_PASSWORD", "p"),
		];
		let with = |v: &str| {
			let mut e = env(&base);
			e.insert("LEPIS_CATALOG_MAX_AGE_MS".into(), v.into());
			Config::from_map(&e)
		};
		assert_eq!(with("0").unwrap().catalog_max_age, Duration::ZERO);
		assert_eq!(
			with("14999").unwrap().catalog_max_age,
			Duration::from_millis(14_999)
		);
		assert!(with("15000").unwrap_err().0.contains("must be under 15000"));
		assert!(with("ten").is_err());
	}

	#[test]
	fn the_home_pass_through_is_off_unless_given_a_port_of_its_own() {
		let base = [
			("LEPIS_HOME", "h"),
			("LEPIS_SERVICE_USER", "u"),
			("LEPIS_SERVICE_PASSWORD", "p"),
		];
		let with = |pairs: &[(&str, &str)]| {
			let mut e = env(&base);
			for (k, v) in pairs {
				e.insert(k.to_string(), v.to_string());
			}
			Config::from_map(&e)
		};
		assert_eq!(with(&[]).unwrap().passthrough_port, None);
		assert_eq!(
			with(&[("LEPIS_PASSTHROUGH_PORT", "")])
				.unwrap()
				.passthrough_port,
			None
		);
		assert_eq!(
			with(&[("LEPIS_PASSTHROUGH_PORT", "7434")])
				.unwrap()
				.passthrough_port,
			Some(7434)
		);
		assert!(
			with(&[("LEPIS_PASSTHROUGH_PORT", "seven")])
				.unwrap_err()
				.0
				.contains("not a port")
		);
		assert!(
			with(&[("LEPIS_PASSTHROUGH_PORT", "65536")])
				.unwrap_err()
				.0
				.contains("not a port")
		);
		assert!(with(&[("LEPIS_PASSTHROUGH_PORT", "0")]).is_err());
		// The routing listener's port, whether given or the default.
		assert!(
			with(&[("LEPIS_PASSTHROUGH_PORT", "5432")])
				.unwrap_err()
				.0
				.contains("its own")
		);
		assert!(with(&[("LEPIS_PORT", "7432"), ("LEPIS_PASSTHROUGH_PORT", "7432")]).is_err());
		assert_eq!(
			with(&[("LEPIS_PORT", "7432"), ("LEPIS_PASSTHROUGH_PORT", "5432")])
				.unwrap()
				.passthrough_port,
			Some(5432)
		);
	}

	#[test]
	fn refuses_half_a_certificate() {
		let e = Config::from_map(&env(&[
			("LEPIS_HOME", "h"),
			("LEPIS_SERVICE_USER", "u"),
			("LEPIS_SERVICE_PASSWORD", "p"),
			("LEPIS_TLS_CERT", "/c.pem"),
		]))
		.unwrap_err();
		assert!(e.0.contains("go together"));
	}

	#[test]
	fn a_home_may_be_the_copies_of_one_database() {
		let env = |pairs: &[(&str, &str)]| -> HashMap<String, String> {
			pairs
				.iter()
				.map(|(k, v)| (k.to_string(), v.to_string()))
				.collect()
		};
		let base = [("LEPIS_SERVICE_USER", "u"), ("LEPIS_SERVICE_PASSWORD", "p")];
		let mut both = env(&base);
		both.insert(
			"LEPIS_HOMES".into(),
			"10.40.1.115:25432, 10.40.1.79:25432".into(),
		);
		let c = Config::from_map(&both).expect("homes");
		let all: Vec<String> = c.homes.all().iter().map(|h| h.to_string()).collect();
		assert_eq!(all, ["10.40.1.115:25432", "10.40.1.79:25432"]);
		assert_eq!(c.home().to_string(), "10.40.1.115:25432");
		c.homes.set(1);
		assert_eq!(c.home().to_string(), "10.40.1.79:25432");
		// A clone shares the choice: every session sees where the follower moved it.
		let shared = c.clone();
		c.homes.set(0);
		assert_eq!(shared.home().to_string(), "10.40.1.115:25432");

		let mut one_and_many = both.clone();
		one_and_many.insert("LEPIS_HOME".into(), "h:1".into());
		assert!(Config::from_map(&one_and_many).is_err());
		let mut none = env(&base);
		none.insert("LEPIS_HOMES".into(), " , ".into());
		assert!(Config::from_map(&none).is_err());
		assert!(Config::from_map(&env(&base)).is_err());
	}

	#[test]
	fn a_copys_homes_and_nodes_from_its_targets_file() {
		let dir = std::env::temp_dir().join(format!("lepis-targets-{}", std::process::id()));
		std::fs::create_dir_all(&dir).unwrap();
		let file = dir.join("targets");
		std::fs::write(
			&file,
			"# pins abc\nhome 10.0.1.20:15432\nhome 10.0.1.30:15434\nnode n2 10.0.1.21:15433\n",
		)
		.unwrap();
		let base = [
			("LEPIS_SERVICE_USER", "snoutpod_router"),
			("LEPIS_SERVICE_PASSWORD", "pw"),
			("LEPIS_HOME_SSLMODE", "verify-ca"),
			("LEPIS_HOME_CA", "/tls/home-ca.pem"),
			("LEPIS_CATALOG", "route"),
			("LEPIS_NODE_CA_DIR", "/tls/nodes"),
		];
		let f = file.to_str().unwrap().to_string();
		let with = |pairs: &[(&str, &str)]| {
			let mut e = env(&base);
			e.insert("LEPIS_TARGETS_FILE".into(), f.clone());
			for (k, v) in pairs {
				e.insert(k.to_string(), v.to_string());
			}
			Config::from_map(&e)
		};
		let c = with(&[]).unwrap();
		let homes: Vec<String> = c.homes.all().iter().map(|h| h.to_string()).collect();
		assert_eq!(homes, ["10.0.1.20:15432", "10.0.1.30:15434"]);
		assert_eq!(
			c.homes.all()[1].ca_file.as_deref(),
			Some(Path::new("/tls/home-ca.pem"))
		);
		assert_eq!(
			c.nodes.get("n2").unwrap().ca_file.as_deref(),
			Some(Path::new("/tls/nodes/n2.pem"))
		);
		assert!(c.targets_text.as_deref().unwrap().contains("pins abc"));

		// The file names them, never the variables too.
		for (k, v) in [
			("LEPIS_HOME", "h:1"),
			("LEPIS_HOMES", "h:1,i:2"),
			("LEPIS_NODES", "n2=h:1"),
		] {
			assert!(with(&[(k, v)]).is_err(), "{k} with LEPIS_TARGETS_FILE");
		}
		assert!(
			with(&[("LEPIS_CATALOG", "on")]).is_err(),
			"the home's own router"
		);
		// A relaying copy names no node and has no certificate directory for one.
		let mut off = env(&base);
		off.insert("LEPIS_TARGETS_FILE".into(), f.clone());
		off.insert("LEPIS_CATALOG".into(), "off".into());
		assert!(
			Config::from_map(&off).is_err(),
			"LEPIS_NODE_CA_DIR on a relaying copy"
		);
		off.remove("LEPIS_NODE_CA_DIR");
		let refused = Config::from_map(&off).err().unwrap().0;
		assert!(refused.contains("names a node"), "{refused}");

		// What a file may say.
		let t = c.targets.as_ref().unwrap();
		assert!(t.parse("node n2 h:1\n").is_err(), "no home");
		assert!(t.parse("home h:1\nhome h:1\n").is_err(), "a home twice");
		assert!(
			t.parse("home h:1\nnode n2 h:2\nnode n2 h:3\n").is_err(),
			"a node twice"
		);
		assert!(
			t.parse("home h:1\nnode ../x h:2\n").is_err(),
			"a node name that is no file name"
		);
		assert!(t.parse("home h\n").is_err(), "no port");
		assert!(t.parse("relay h:1\n").is_err());
		let (homes, nodes) = t.parse("home [fd00::1]:5432\n\n# x\n").unwrap();
		assert_eq!(
			(homes[0].host.as_str(), homes[0].port, nodes.len()),
			("fd00::1", 5432, 0)
		);

		// Replaced: the home in use stays in use while it is still named, else the first.
		c.homes.set(1);
		c.homes.replace(
			t.parse("home 10.0.1.40:1\nhome 10.0.1.30:15434\n")
				.unwrap()
				.0,
		);
		assert_eq!(c.home().to_string(), "10.0.1.30:15434");
		c.homes.replace(t.parse("home 10.0.1.40:1\n").unwrap().0);
		assert_eq!(c.home().to_string(), "10.0.1.40:1");
		std::fs::remove_dir_all(&dir).unwrap();
	}
}
