//! `snout-lepis witness` (L21, Phase 14b): `witness.rs`'s state machine behind HTTP and a state
//! file per cluster. HTTP/1.1 and JSON, one request per connection, like the admin API:
//!
//! | Method and path | Who | What |
//! | --- | --- | --- |
//! | `GET /v1/health` | anyone | `{"ok": true, "features": [...], "build": "0.1.x"}`: `request` (changes asked of a pair) and `move` (`freeze`, `adopt`, `moved`, `thaw`), and its build (`guard::BUILD`); a witness from before them says none of them |
//! | `POST /v1/clusters/<id>/call` | the cluster's guards (its token) | a `Call` in, an `Answer` out |
//! | `PUT /v1/clusters/<id>` | the operator | `{"primary", "standby", "lease_ms", "token"}`: a new cluster at epoch 1; 409 if it exists |
//! | `GET /v1/clusters/<id>` | the operator, the cluster's own hosts (its token) | its state and `lease_left_ms` |
//! | `POST /v1/clusters/<id>/standby` | the operator | `{"standby": name or null}`: a rebuilt or new standby; `eligible` goes false |
//! | `POST /v1/clusters/<id>/accept-loss` | the operator | the next grant may skip `eligible` (the standby may lack acknowledged commits) |
//! | `POST /v1/clusters/<id>/request` | the operator | `{"id", "kind": "handover" or "replace", "to"}`: a change the primary's guard carries out; 409 with the reason when it cannot be asked |
//! | `POST /v1/clusters/<id>/freeze` | the operator | the pair is moving: any request ended, leases still renewed, nothing else changes |
//! | `POST /v1/clusters/<id>/moved` | the operator | `{"to": "host:port"}`, once frozen and taken over there: every call is answered with it |
//! | `POST /v1/clusters/<id>/thaw` | the operator | a move given up before the pair was taken over elsewhere: the freeze ends |
//!
//! A cluster's id is one name, or two joined by `/` for a pair of a project's data node
//! (`<project ref>/<node ref>`), sent in a path as `%2F` (`encodeURIComponent`) and kept in the
//! file `<project ref>%2F<node ref>.json`.
//!
//! `PUT` with `"adopt": {"epoch", "primary", "standby", "eligible", "accept_loss"}` (a frozen state
//! read from the witness the pair moves from) takes the pair over at that state instead of epoch 1;
//! its lease starts at its first call.
//!
//! A cluster's file is written and fsynced, then renamed into place and its directory fsynced,
//! before any answer that depends on it goes out; a write that fails leaves the state as it was and
//! answers 500. A cluster exists only once the operator has created it, so a witness that lost its
//! disk grants nothing until a person says what is true.
//!
//! Configuration: `LEPIS_WITNESS_ADDR` (e.g. `10.99.0.3:7445`), `LEPIS_WITNESS_DIR` (the state
//! files), `LEPIS_WITNESS_TOKEN` (the operator's), and either a certificate
//! (`LEPIS_WITNESS_TLS_CERT` and `_KEY`) or, off loopback, `LEPIS_WITNESS_CLEARTEXT=wireguard`: the operator's word that the
//! address is on a network that encrypts already. Otherwise a token would cross it in the clear,
//! and the witness refuses to start.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;

use super::witness::{Answer, Call, Cluster, Moving, Request, RequestKind};
use crate::admin::{read_request, respond};
use crate::scram::constant_time_eq;

const READ_TIMEOUT: Duration = Duration::from_secs(10);
/// Connections served at once. A request may carry up to the admin API's 1 MiB body, so this bounds
/// what a flood can make the witness hold to tens of MiB, inside the unit's memory cap; the rest
/// wait in the kernel's backlog. Two guards a cluster need a handful.
const MAX_CONNECTIONS: usize = 32;
/// What this witness takes beyond the leases and grants every witness does: a host keeping pairs on
/// it asks for nothing a witness does not say here (a witness from before them says none).
pub const FEATURES: [&str; 3] = ["request", "move", "state"];

pub struct WitnessConfig {
	pub addr: String,
	pub dir: PathBuf,
	pub operator_token: String,
	pub tls: Option<(PathBuf, PathBuf)>,
	pub cleartext_ok: bool,
}

impl WitnessConfig {
	pub fn from_env() -> Result<WitnessConfig, String> {
		let get = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
		let need = |k: &str| get(k).ok_or_else(|| format!("{k} is required"));
		let tls = match (get("LEPIS_WITNESS_TLS_CERT"), get("LEPIS_WITNESS_TLS_KEY")) {
			(Some(c), Some(k)) => Some((PathBuf::from(c), PathBuf::from(k))),
			(None, None) => None,
			_ => return Err("LEPIS_WITNESS_TLS_CERT and LEPIS_WITNESS_TLS_KEY go together".into()),
		};
		let cleartext_ok = match get("LEPIS_WITNESS_CLEARTEXT").as_deref() {
			None => false,
			Some("wireguard") => true,
			Some(v) => {
				return Err(format!(
					"LEPIS_WITNESS_CLEARTEXT: {v} (the one value is wireguard)"
				));
			}
		};
		Ok(WitnessConfig {
			addr: need("LEPIS_WITNESS_ADDR")?,
			dir: PathBuf::from(need("LEPIS_WITNESS_DIR")?),
			operator_token: need("LEPIS_WITNESS_TOKEN")?,
			tls,
			cleartext_ok,
		})
	}
}

/// A cluster's id as a URL path segment and a file name carry it: the `/` of a pair that is a data
/// node's (`<project ref>/<node ref>`, a data node's own pair) as `%2F`.
pub fn encoded_id(id: &str) -> String {
	id.replace('/', "%2F")
}

/// The id a path segment or a file name carries (`%2F` read as `/`), if it is one: one name, or two
/// joined by `/`, each of 1-64 letters, digits, `-` or `_`. Every cluster is its own: its epoch, its
/// lease, its token and its file, so a project's witness holds its home's pair and one per data node.
pub fn decoded_id(raw: &str) -> Option<String> {
	let id = raw.replace("%2F", "/").replace("%2f", "/");
	let name = |p: &str| {
		!p.is_empty()
			&& p.len() <= 64
			&& p.bytes()
				.all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
	};
	let parts: Vec<&str> = id.split('/').collect();
	(parts.len() <= 2 && parts.iter().all(|p| name(p))).then_some(id)
}

struct Entry {
	cluster: Cluster,
	token_sha256: String,
}

pub struct Witness {
	dir: PathBuf,
	operator_token: String,
	started: Instant,
	clusters: Mutex<HashMap<String, Entry>>,
}

impl Witness {
	/// Reads every cluster's file; each lease is held one more term from now.
	pub fn open(dir: &Path, operator_token: &str) -> Result<Witness, String> {
		std::fs::create_dir_all(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
		let mut clusters = HashMap::new();
		let listing = std::fs::read_dir(dir).map_err(|e| format!("{}: {e}", dir.display()))?;
		for f in listing.flatten() {
			let path = f.path();
			let Some(id) = path
				.file_name()
				.and_then(|n| n.to_str())
				.and_then(|n| n.strip_suffix(".json"))
			else {
				continue;
			};
			let text =
				std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
			let v: Value =
				serde_json::from_str(&text).map_err(|e| format!("{}: {e}", path.display()))?;
			let cluster = v.get("cluster").and_then(|c| Cluster::from_json(c, 0));
			let token = v.get("token_sha256").and_then(Value::as_str);
			let (Some(cluster), Some(token)) = (cluster, token) else {
				return Err(format!("{}: not a witness state file", path.display()));
			};
			// A pair of a data node (`<project>/<node>`) is kept as `<project>%2F<node>.json`.
			let id = decoded_id(id).unwrap_or_else(|| id.to_string());
			clusters.insert(
				id,
				Entry {
					cluster,
					token_sha256: token.to_string(),
				},
			);
		}
		tracing::info!(dir = %dir.display(), clusters = clusters.len(), "witness state read");
		Ok(Witness {
			dir: dir.to_path_buf(),
			operator_token: operator_token.to_string(),
			started: Instant::now(),
			clusters: Mutex::new(clusters),
		})
	}

	fn now(&self) -> u64 {
		self.started.elapsed().as_millis() as u64
	}

	fn persist(&self, id: &str, e: &Entry) -> Result<(), String> {
		let body = json!({"cluster": e.cluster.to_json(), "token_sha256": e.token_sha256});
		let file = encoded_id(id);
		let path = self.dir.join(format!("{file}.json"));
		let tmp = self.dir.join(format!(".{file}.json.tmp"));
		let write = || -> std::io::Result<()> {
			use std::io::Write;
			let mut f = std::fs::File::create(&tmp)?;
			f.write_all(body.to_string().as_bytes())?;
			f.sync_all()?;
			std::fs::rename(&tmp, &path)?;
			std::fs::File::open(&self.dir)?.sync_all()
		};
		write().map_err(|e| format!("{}: {e}", path.display()))
	}

	/// One request, already read. Returns the status and the body.
	pub fn handle(
		&self,
		method: &str,
		path: &str,
		authorization: Option<&str>,
		body: &[u8],
	) -> (u16, Value) {
		let path = path
			.split('?')
			.next()
			.unwrap_or_default()
			.trim_end_matches('/');
		if method == "GET" && path == "/v1/health" {
			return (
				200,
				json!({"ok": true, "features": FEATURES, "build": super::BUILD}),
			);
		}
		let Some(rest) = path.strip_prefix("/v1/clusters/") else {
			return error(404, "no such path");
		};
		let (raw, verb) = rest.split_once('/').unwrap_or((rest, ""));
		let Some(id) = decoded_id(raw) else {
			return error(
				400,
				"a cluster id is one name, or two joined by / (sent as %2F), of 1-64 letters, digits, - or _",
			);
		};
		let id = id.as_str();
		let presented = authorization
			.and_then(|a| a.strip_prefix("Bearer "))
			.unwrap_or_default();
		let body: Value = if body.is_empty() {
			Value::Null
		} else {
			match serde_json::from_slice(body) {
				Ok(v) => v,
				Err(e) => return error(400, &format!("not JSON: {e}")),
			}
		};
		let now = self.now();
		let mut clusters = self.clusters.lock().unwrap_or_else(|p| p.into_inner());
		if (method, verb) == ("POST", "call") {
			let Some(e) = clusters.get_mut(id) else {
				return error(404, "no such cluster on this witness");
			};
			if !constant_time_eq(sha256_hex(presented).as_bytes(), e.token_sha256.as_bytes()) {
				return error(401, "send Authorization: Bearer <the cluster's token>");
			}
			let Some(call) = Call::from_json(&body) else {
				return error(
					400,
					"not a call: {\"call\": \"renew\"|\"eligible\"|\"ask\", \"copy\", \"epoch\", ...}",
				);
			};
			let before = e.cluster.clone();
			let (answer, changed) = e.cluster.handle(&call, now);
			if changed {
				let saved = self.persist(id, e);
				if let Err(m) = saved {
					e.cluster = before;
					tracing::error!(cluster = id, "{m}");
					return error(
						500,
						"the witness could not write its state; nothing changed",
					);
				}
				log_change(id, &call, &answer, &e.cluster);
			}
			return (200, answer.to_json());
		}
		// Who holds the pair, for its own hosts' agents: a fenced old primary rejoins on this word
		// (`state` in FEATURES), never on its own settings. Read only, and no secret in it.
		let own = (method, verb) == ("GET", "")
			&& clusters.get(id).is_some_and(|e| {
				constant_time_eq(sha256_hex(presented).as_bytes(), e.token_sha256.as_bytes())
			});
		if !own && !constant_time_eq(presented.as_bytes(), self.operator_token.as_bytes()) {
			return error(401, "send Authorization: Bearer <LEPIS_WITNESS_TOKEN>");
		}
		match (method, verb) {
			("PUT", "") => {
				if clusters.contains_key(id) {
					return error(
						409,
						"the cluster exists; a witness never forgets an epoch it granted",
					);
				}
				let primary = body.get("primary").and_then(Value::as_str);
				let standby = body.get("standby").and_then(Value::as_str);
				let lease_ms = body
					.get("lease_ms")
					.and_then(Value::as_u64)
					.unwrap_or(10_000);
				let token = body
					.get("token")
					.and_then(Value::as_str)
					.filter(|t| t.len() >= 32);
				let (Some(primary), Some(token)) = (primary, token) else {
					return error(
						400,
						"send {\"primary\", \"standby\", \"lease_ms\", \"token\" (32 characters or more)}",
					);
				};
				if !(2_000..=600_000).contains(&lease_ms) || standby == Some(primary) {
					return error(
						400,
						"lease_ms is 2000-600000, and the standby is another copy",
					);
				}
				let cluster = match body.get("adopt") {
					None | Some(Value::Null) => Cluster::new(primary, standby, lease_ms, now),
					Some(adopt) => {
						let Some(frozen) = adopted(adopt, primary, standby, lease_ms) else {
							return error(
								400,
								"adopt is {\"epoch\", \"primary\", \"standby\", \"eligible\", \"accept_loss\"}, the primary and standby as given",
							);
						};
						Cluster::adopt(&frozen, lease_ms)
					}
				};
				let e = Entry {
					cluster,
					token_sha256: sha256_hex(token),
				};
				if let Err(m) = self.persist(id, &e) {
					return error(500, &m);
				}
				tracing::info!(
					cluster = id,
					primary,
					?standby,
					lease_ms,
					epoch = e.cluster.epoch,
					adopted = e.cluster.adopted,
					"cluster created"
				);
				let state = state_json(&e.cluster, now);
				clusters.insert(id.to_string(), e);
				(201, state)
			}
			("GET", "") => match clusters.get_mut(id) {
				Some(e) => {
					// A request not carried out in time ends here too, so its end can be read.
					let before = e.cluster.clone();
					if e.cluster.expire(now)
						&& let Err(m) = self.persist(id, e)
					{
						e.cluster = before;
						return error(500, &m);
					}
					(200, state_json(&e.cluster, now))
				}
				None => error(404, "no such cluster on this witness"),
			},
			("POST", "request" | "freeze" | "moved" | "thaw") => {
				let Some(e) = clusters.get_mut(id) else {
					return error(404, "no such cluster on this witness");
				};
				let before = e.cluster.clone();
				let changed = match verb {
					"request" => {
						let kind = body
							.get("kind")
							.and_then(Value::as_str)
							.and_then(RequestKind::parse);
						let rid = body.get("id").and_then(Value::as_str).filter(|v| {
							!v.is_empty()
								&& v.len() <= 64 && v.bytes().all(|b| b.is_ascii_graphic())
						});
						let to = body
							.get("to")
							.and_then(Value::as_str)
							.filter(|v| !v.is_empty());
						let (Some(kind), Some(rid), Some(to)) = (kind, rid, to) else {
							return error(
								400,
								"send {\"id\", \"kind\": \"handover\"|\"replace\", \"to\"}",
							);
						};
						let request = Request {
							id: rid.to_string(),
							kind,
							to: to.to_string(),
						};
						match e.cluster.ask_for(request, now) {
							Ok(changed) => changed,
							Err(m) => return error(409, &m),
						}
					}
					"freeze" => e.cluster.freeze(),
					"thaw" => match e.cluster.thaw() {
						Ok(changed) => changed,
						Err(m) => return error(409, &m),
					},
					_ => {
						let to = body.get("to").and_then(Value::as_str).filter(|t| {
							t.rsplit_once(':').is_some_and(|(h, p)| {
								!h.is_empty() && p.parse::<u16>().is_ok_and(|p| p > 0)
							})
						});
						let Some(to) = to else {
							return error(400, "send {\"to\": \"host:port\"}");
						};
						match e.cluster.moved(to) {
							Ok(changed) => changed,
							Err(m) => return error(409, &m),
						}
					}
				};
				if changed {
					if let Err(m) = self.persist(id, e) {
						e.cluster = before;
						return error(500, &m);
					}
					tracing::warn!(cluster = id, verb, "set by the operator");
				}
				(200, state_json(&e.cluster, now))
			}
			("POST", "standby" | "accept-loss") => {
				let Some(e) = clusters.get_mut(id) else {
					return error(404, "no such cluster on this witness");
				};
				if e.cluster.moving.is_some() {
					return error(409, "the pair is moving to another witness");
				}
				let before = e.cluster.clone();
				if verb == "standby" {
					let standby = body.get("standby").and_then(Value::as_str);
					if standby == Some(e.cluster.primary.as_str()) {
						return error(400, "the standby is another copy than the primary");
					}
					e.cluster.standby = standby.map(str::to_string);
					e.cluster.eligible = false;
				} else {
					e.cluster.accept_loss = true;
				}
				if let Err(m) = self.persist(id, e) {
					e.cluster = before;
					return error(500, &m);
				}
				tracing::warn!(cluster = id, verb, "set by the operator");
				(200, state_json(&e.cluster, now))
			}
			_ => error(404, "no such path"),
		}
	}
}

fn log_change(id: &str, call: &Call, answer: &Answer, c: &Cluster) {
	match answer {
		Answer::Granted { epoch } => {
			tracing::warn!(cluster = id, primary = %c.primary, epoch, "granted: a new primary");
		}
		_ => {
			tracing::info!(cluster = id, call = %call.to_json(), eligible = c.eligible, "state changed")
		}
	}
}

/// A frozen state sent with `PUT`'s `adopt`, as a cluster to take over, its roles as the body names.
fn adopted(v: &Value, primary: &str, standby: Option<&str>, lease_ms: u64) -> Option<Cluster> {
	let named_primary = v.get("primary")?.as_str()?;
	let named_standby = v.get("standby").and_then(Value::as_str);
	if named_primary != primary || named_standby != standby {
		return None;
	}
	let mut c = Cluster::new(primary, standby, lease_ms, 0);
	c.epoch = v.get("epoch")?.as_u64().filter(|e| *e >= 1)?;
	c.eligible = v.get("eligible")?.as_bool()?;
	c.accept_loss = v
		.get("accept_loss")
		.and_then(Value::as_bool)
		.unwrap_or(false);
	c.lossy = v.get("lossy").and_then(Value::as_bool).unwrap_or(false);
	if c.eligible && standby.is_none() {
		return None;
	}
	Some(c)
}

fn state_json(c: &Cluster, now: u64) -> Value {
	let mut v = c.to_json();
	v["lease_left_ms"] = json!(c.lease_until.saturating_sub(now));
	v["adopted"] = json!(c.adopted);
	if let Some(Moving::Moved(to)) = &c.moving {
		v["moved_to"] = json!(to);
	}
	v
}

fn error(status: u16, message: &str) -> (u16, Value) {
	(status, json!({"error": {"message": message}}))
}

fn sha256_hex(s: &str) -> String {
	Sha256::digest(s.as_bytes())
		.iter()
		.map(|b| format!("{b:02x}"))
		.collect()
}

/// Serves until the listener fails.
pub async fn serve_witness(config: WitnessConfig) -> Result<(), String> {
	let witness = Arc::new(Witness::open(&config.dir, &config.operator_token)?);
	let listener = TcpListener::bind(&config.addr)
		.await
		.map_err(|e| format!("{}: {e}", config.addr))?;
	let local = listener.local_addr().map_err(|e| e.to_string())?;
	let tls = match &config.tls {
		Some((cert, key)) => {
			let (server, _) = crate::tls::server_config(cert, key)?;
			let mut c = (*server).clone();
			c.alpn_protocols = vec![b"http/1.1".to_vec()];
			Some(TlsAcceptor::from(Arc::new(c)))
		}
		None => None,
	};
	if tls.is_none() && !local.ip().is_loopback() && !config.cleartext_ok {
		return Err(format!(
			"the witness on {local} would take tokens in the clear: give it a certificate (LEPIS_WITNESS_TLS_CERT), bind it to loopback, or say the network encrypts (LEPIS_WITNESS_CLEARTEXT=wireguard)"
		));
	}
	tracing::info!(%local, tls = tls.is_some(), "snout-lepis witness listening");
	let slots = Arc::new(tokio::sync::Semaphore::new(MAX_CONNECTIONS));
	loop {
		let slot = slots
			.clone()
			.acquire_owned()
			.await
			.map_err(|e| e.to_string())?;
		let (tcp, _) = listener.accept().await.map_err(|e| e.to_string())?;
		let (witness, tls) = (witness.clone(), tls.clone());
		tokio::spawn(async move {
			let _slot = slot;
			let _ = tcp.set_nodelay(true);
			match tls {
				Some(acceptor) => {
					if let Ok(Ok(s)) =
						tokio::time::timeout(READ_TIMEOUT, acceptor.accept(tcp)).await
					{
						connection(s, &witness).await;
					}
				}
				None => connection(tcp, &witness).await,
			}
		});
	}
}

async fn connection<S: AsyncRead + AsyncWrite + Unpin>(mut s: S, witness: &Witness) {
	let (status, body) = match tokio::time::timeout(READ_TIMEOUT, read_request(&mut s)).await {
		Err(_) => error(408, "the request took too long to arrive"),
		Ok(Err((code, m))) => error(code, &m),
		Ok(Ok(req)) => {
			// The state file is written under the lock: off the async threads.
			tokio::task::block_in_place(|| {
				witness.handle(
					&req.method,
					&req.path,
					req.authorization.as_deref(),
					&req.body,
				)
			})
		}
	};
	respond(&mut s, status, &body).await;
}

#[cfg(test)]
mod tests {
	use super::*;

	const OP: &str = "operator-token";
	const TOKEN: &str = "a-cluster-token-that-is-long-enough";

	fn dir(name: &str) -> PathBuf {
		let d = std::env::temp_dir().join(format!("lepis-witness-{name}-{}", std::process::id()));
		let _ = std::fs::remove_dir_all(&d);
		d
	}

	fn create(w: &Witness) -> (u16, Value) {
		let body =
			json!({"primary": "a", "standby": "b", "lease_ms": 2_000, "token": TOKEN}).to_string();
		w.handle(
			"PUT",
			"/v1/clusters/cp",
			Some(&format!("Bearer {OP}")),
			body.as_bytes(),
		)
	}

	fn call(w: &Witness, c: Call) -> (u16, Value) {
		w.handle(
			"POST",
			"/v1/clusters/cp/call",
			Some(&format!("Bearer {TOKEN}")),
			c.to_json().to_string().as_bytes(),
		)
	}

	#[test]
	fn a_cluster_is_created_once_and_its_changes_survive_a_restart() {
		let d = dir("restart");
		let w = Witness::open(&d, OP).unwrap();
		assert_eq!(create(&w).0, 201);
		assert_eq!(create(&w).0, 409);
		let (status, answer) = call(
			&w,
			Call::Eligible {
				copy: "a".into(),
				epoch: 1,
				eligible: true,
				standby: None,
			},
		);
		assert_eq!((status, answer["eligible"].as_bool()), (200, Some(true)));
		drop(w);
		let w = Witness::open(&d, OP).unwrap();
		let (_, state) = w.handle("GET", "/v1/clusters/cp", Some(&format!("Bearer {OP}")), b"");
		assert_eq!(
			(state["eligible"].as_bool(), state["epoch"].as_u64()),
			(Some(true), Some(1))
		);
		assert!(
			state["lease_left_ms"].as_u64().unwrap() > 1_000,
			"a restart holds the lease a term"
		);
		std::fs::remove_dir_all(&d).unwrap();
	}

	#[test]
	fn a_witness_holds_the_homes_pair_and_one_per_data_node_each_its_own() {
		let d = dir("pairs");
		let w = Witness::open(&d, OP).unwrap();
		let op = format!("Bearer {OP}");
		let home = "a19x3mjw9p0j1";
		let nodes = [
			"a19x3mjw9p0j1%2Fb2k4m6p8r0t1v",
			"a19x3mjw9p0j1%2Fc3l5n7q9s1u2w",
		];
		let token = |i: usize| format!("{TOKEN}-{i}");
		let put = |w: &Witness, id: &str, body: Value| {
			w.handle(
				"PUT",
				&format!("/v1/clusters/{id}"),
				Some(&op),
				body.to_string().as_bytes(),
			)
		};
		assert_eq!(
			put(
				&w,
				home,
				json!({"primary": "a", "standby": "b", "lease_ms": 2_000, "token": token(0)})
			)
			.0,
			201
		);
		// One node's pair taken over at epoch 5 (its main the other copy), the other new at 1.
		assert_eq!(
			put(
				&w,
				nodes[0],
				json!({"primary": "b", "standby": "a", "lease_ms": 3_000, "token": token(1),
				"adopt": {"epoch": 5, "primary": "b", "standby": "a", "eligible": false}})
			)
			.0,
			201
		);
		assert_eq!(
			put(
				&w,
				nodes[1],
				json!({"primary": "a", "standby": "b", "lease_ms": 2_000, "token": token(2)})
			)
			.0,
			201
		);
		// Sent with a lowercase escape, it is the same pair.
		assert_eq!(
			put(
				&w,
				&nodes[1].replace("%2F", "%2f"),
				json!({"primary": "a", "token": token(2)})
			)
			.0,
			409
		);
		let renew = |w: &Witness, id: &str, t: &str, copy: &str, epoch: u64| {
			w.handle(
				"POST",
				&format!("/v1/clusters/{id}/call"),
				Some(&format!("Bearer {t}")),
				Call::Renew {
					copy: copy.into(),
					epoch,
				}
				.to_json()
				.to_string()
				.as_bytes(),
			)
		};
		// Each pair's token is its own, and each its own epoch and primary.
		assert_eq!(renew(&w, nodes[0], &token(0), "b", 5).0, 401);
		assert_eq!(renew(&w, nodes[0], &token(1), "b", 5).1["answer"], "lease");
		assert_eq!(renew(&w, home, &token(0), "a", 1).1["answer"], "lease");
		assert_eq!(renew(&w, nodes[1], &token(2), "a", 1).1["answer"], "lease");
		assert_eq!(
			renew(&w, nodes[1], &token(2), "a", 5).1["answer"],
			"refused"
		);
		// A change to one pair leaves the others as they were.
		assert_eq!(
			w.handle(
				"POST",
				&format!("/v1/clusters/{}/standby", nodes[1]),
				Some(&op),
				br#"{"standby": null}"#
			)
			.0,
			200
		);
		drop(w);
		let w = Witness::open(&d, OP).unwrap();
		let state = |id: &str| {
			w.handle("GET", &format!("/v1/clusters/{id}"), Some(&op), b"")
				.1
		};
		let (h, n0, n1) = (state(home), state(nodes[0]), state(nodes[1]));
		assert_eq!(
			(h["epoch"].as_u64(), h["standby"].as_str()),
			(Some(1), Some("b"))
		);
		assert_eq!(
			(
				n0["epoch"].as_u64(),
				n0["primary"].as_str(),
				n0["lease_ms"].as_u64()
			),
			(Some(5), Some("b"), Some(3_000))
		);
		assert_eq!(
			(n1["epoch"].as_u64(), n1["standby"].as_str()),
			(Some(1), None)
		);
		// Each in a file of its own, the slash escaped, and nothing else in the directory.
		let mut files: Vec<String> = std::fs::read_dir(&d)
			.unwrap()
			.map(|f| f.unwrap().file_name().to_string_lossy().into_owned())
			.collect();
		files.sort();
		assert_eq!(
			files,
			[
				format!("{home}%2Fb2k4m6p8r0t1v.json"),
				format!("{home}%2Fc3l5n7q9s1u2w.json"),
				format!("{home}.json"),
			]
		);
		for bad in ["a%2Fb%2Fc", "a%2F", "%2Fb", "a%20b", "a.b"] {
			assert_eq!(
				w.handle("GET", &format!("/v1/clusters/{bad}"), Some(&op), b"")
					.0,
				400,
				"{bad}"
			);
		}
		assert_eq!(encoded_id("p/n"), "p%2Fn");
		assert_eq!(decoded_id("p%2Fn").as_deref(), Some("p/n"));
		assert_eq!(decoded_id("p/n").as_deref(), Some("p/n"));
		assert_eq!(decoded_id(&"x".repeat(65)), None);
		std::fs::remove_dir_all(&d).unwrap();
	}

	#[test]
	fn tokens_are_checked_and_unknown_clusters_grant_nothing() {
		let d = dir("tokens");
		let w = Witness::open(&d, OP).unwrap();
		let ask = Call::Ask {
			copy: "b".into(),
			epoch: 1,
			stream_lost_ms: u64::MAX,
		};
		assert_eq!(call(&w, ask.clone()).0, 404);
		assert_eq!(create(&w).0, 201);
		let wrong = w.handle(
			"POST",
			"/v1/clusters/cp/call",
			Some("Bearer nope"),
			ask.to_json().to_string().as_bytes(),
		);
		assert_eq!(wrong.0, 401);
		assert_eq!(
			w.handle("GET", "/v1/clusters/cp", Some("Bearer nope"), b"")
				.0,
			401
		);
		assert_eq!(
			w.handle(
				"GET",
				"/v1/clusters/../x",
				Some(&format!("Bearer {OP}")),
				b""
			)
			.0,
			400
		);
		assert_eq!(call(&w, ask).1["answer"], "held");
		std::fs::remove_dir_all(&d).unwrap();
	}

	#[test]
	fn a_pairs_own_hosts_read_its_state_with_its_token_and_change_nothing() {
		let w = Witness::open(&dir("own"), OP).unwrap();
		create(&w);
		let own = format!("Bearer {TOKEN}");
		let (status, state) = w.handle("GET", "/v1/clusters/cp", Some(&own), b"");
		assert_eq!(
			(status, &state["epoch"], &state["lossy"]),
			(200, &json!(1), &json!(false))
		);
		// Reading only, its own cluster only.
		for (method, path) in [
			("POST", "/v1/clusters/cp/accept-loss"),
			("POST", "/v1/clusters/cp/freeze"),
			("PUT", "/v1/clusters/cp"),
			("GET", "/v1/clusters/other"),
		] {
			assert_eq!(
				w.handle(method, path, Some(&own), b"").0,
				401,
				"{method} {path}"
			);
		}
	}

	#[test]
	fn the_operator_sets_the_standby_and_may_accept_a_loss() {
		let d = dir("operator");
		let w = Witness::open(&d, OP).unwrap();
		create(&w);
		call(
			&w,
			Call::Eligible {
				copy: "a".into(),
				epoch: 1,
				eligible: true,
				standby: None,
			},
		);
		let auth = format!("Bearer {OP}");
		let (_, s) = w.handle(
			"POST",
			"/v1/clusters/cp/standby",
			Some(&auth),
			br#"{"standby": "c"}"#,
		);
		assert_eq!(
			(s["standby"].as_str(), s["eligible"].as_bool()),
			(Some("c"), Some(false))
		);
		let (_, s) = w.handle("POST", "/v1/clusters/cp/accept-loss", Some(&auth), b"");
		assert_eq!(s["accept_loss"].as_bool(), Some(true));
		std::fs::remove_dir_all(&d).unwrap();
	}

	#[test]
	fn a_change_is_asked_through_the_operator_and_its_end_is_read_back() {
		let d = dir("request");
		let w = Witness::open(&d, OP).unwrap();
		create(&w);
		let auth = format!("Bearer {OP}");
		let ask = |body: &str| {
			w.handle(
				"POST",
				"/v1/clusters/cp/request",
				Some(&auth),
				body.as_bytes(),
			)
		};
		let (status, answer) = ask(r#"{"id": "x", "kind": "handover", "to": "b"}"#);
		assert_eq!(status, 409, "not eligible yet: {answer}");
		call(
			&w,
			Call::Eligible {
				copy: "a".into(),
				epoch: 1,
				eligible: true,
				standby: None,
			},
		);
		assert_eq!(ask(r#"{"id": "x", "kind": "handover"}"#).0, 400);
		let (status, state) = ask(r#"{"id": "x", "kind": "handover", "to": "b"}"#);
		assert_eq!((status, state["request"]["id"].as_str()), (200, Some("x")));
		assert_eq!(ask(r#"{"id": "y", "kind": "replace", "to": "c"}"#).0, 409);
		let (_, lease) = call(
			&w,
			Call::Renew {
				copy: "a".into(),
				epoch: 1,
			},
		);
		assert_eq!(lease["request"]["kind"], "handover");
		let (_, answer) = call(
			&w,
			Call::Handover {
				copy: "a".into(),
				epoch: 1,
				id: "x".into(),
			},
		);
		assert_eq!(
			(answer["answer"].as_str(), answer["epoch"].as_u64()),
			(Some("demoted"), Some(2))
		);
		drop(w);
		let w = Witness::open(&d, OP).unwrap();
		let (_, state) = w.handle("GET", "/v1/clusters/cp", Some(&auth), b"");
		assert_eq!(
			(
				state["primary"].as_str(),
				state["ended"]["id"].as_str(),
				state["ended"]["done"].as_bool()
			),
			(Some("b"), Some("x"), Some(true))
		);
		std::fs::remove_dir_all(&d).unwrap();
	}

	#[test]
	fn a_pair_moves_by_freezing_here_adopting_there_and_pointing_here_at_there() {
		let (d1, d2) = (dir("move-from"), dir("move-to"));
		let (from, to) = (
			Witness::open(&d1, OP).unwrap(),
			Witness::open(&d2, OP).unwrap(),
		);
		create(&from);
		call(
			&from,
			Call::Eligible {
				copy: "a".into(),
				epoch: 1,
				eligible: true,
				standby: None,
			},
		);
		let auth = format!("Bearer {OP}");
		assert_eq!(
			from.handle(
				"POST",
				"/v1/clusters/cp/moved",
				Some(&auth),
				br#"{"to": "10.0.0.9:7445"}"#
			)
			.0,
			409,
			"freeze first"
		);
		let (_, health) = from.handle("GET", "/v1/health", None, b"");
		assert_eq!(health["features"], json!(FEATURES));
		assert_eq!(health["build"], json!(crate::guard::BUILD));
		// A move given up before the pair was taken over elsewhere: thawed, nothing else changed.
		from.handle("POST", "/v1/clusters/cp/freeze", Some(&auth), b"");
		let (status, thawed) = from.handle("POST", "/v1/clusters/cp/thaw", Some(&auth), b"");
		assert_eq!(
			(
				status,
				thawed["moving"].is_null(),
				thawed["eligible"].as_bool()
			),
			(200, true, Some(true))
		);
		let (_, frozen) = from.handle("POST", "/v1/clusters/cp/freeze", Some(&auth), b"");
		assert_eq!(frozen["moving"], "frozen");
		let body = json!({
			"primary": "a", "standby": "b", "lease_ms": 2_000, "token": TOKEN,
			"adopt": {"epoch": frozen["epoch"], "primary": "a", "standby": "b", "eligible": frozen["eligible"], "accept_loss": false},
		})
		.to_string();
		let (status, there) = to.handle("PUT", "/v1/clusters/cp", Some(&auth), body.as_bytes());
		assert_eq!(
			(
				status,
				there["eligible"].as_bool(),
				there["adopted"].as_bool()
			),
			(201, Some(true), Some(true))
		);
		let (status, _) = from.handle(
			"POST",
			"/v1/clusters/cp/moved",
			Some(&auth),
			br#"{"to": "10.0.0.9:7445"}"#,
		);
		assert_eq!(status, 200);
		assert_eq!(
			from.handle("POST", "/v1/clusters/cp/thaw", Some(&auth), b"")
				.0,
			409,
			"held there now"
		);
		let (_, answer) = call(
			&from,
			Call::Renew {
				copy: "a".into(),
				epoch: 1,
			},
		);
		assert_eq!(
			(answer["answer"].as_str(), answer["witness"].as_str()),
			(Some("moved"), Some("10.0.0.9:7445"))
		);
		// The old one keeps its tombstone: a second create there is refused, so it never starts again at epoch 1.
		assert_eq!(create(&from).0, 409);
		let (_, lease) = call(
			&to,
			Call::Renew {
				copy: "a".into(),
				epoch: 1,
			},
		);
		assert_eq!(lease["answer"], "lease");
		std::fs::remove_dir_all(&d1).unwrap();
		std::fs::remove_dir_all(&d2).unwrap();
	}
}
