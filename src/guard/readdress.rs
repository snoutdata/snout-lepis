//! The catalog follows a promotion: the guard of a data
//! node's copy that holds the primary's place tells the project's Lepis that the node is reached at
//! this copy's address now, by `node.readdress` through a router's admin API (`POST /v1/jobs`), and
//! asks after the job until it is done. No control plane is in the way: the guard is given the
//! node's catalog id, the routers' admin addresses and their token.
//!
//! When it asks (`due`): its copy is the primary and not fenced, it holds the witness's lease at its
//! epoch with at least a quarter lease of it left, no handover is under way, and the catalog is not
//! yet known to name it at this epoch. So it asks after its own promotion, and once on every start
//! while it is the primary (a guard that stopped before it was done), and never as an old primary:
//! that one's renewals are refused (it is demoted), so it never holds a lease to ask with. A job
//! written while it held the lease carries its epoch, older than that of any copy granted after
//! it, and is refused once the newer one's has run (below), so the catalog's last word is always
//! the witness's primary's.
//!
//! The job carries the guard's witness epoch (`epoch`), and the catalog refuses one older than the
//! node's last readdress (`ops/readdress.rs`), so a job an old primary wrote never wins, whatever
//! order the jobs run in. Named, it asks again every `RECHECK_MS` while it is the primary (answered
//! `already_done` while the row still names it), so a row changed under it is put right.
//!
//! Each try is one HTTP call, off the tick (a router that does not answer must not hold up the
//! lease), to the next router after one that failed, with a backoff of up to 30 s. A plan refused as
//! already done (`already_done`: the row says this address) is done too, so asking again changes
//! nothing.
//!
//! Configuration, all or none (none: the guard is the home's, as before): `LEPIS_GUARD_NODE_ID` (the
//! node's `lepis.node` id), `LEPIS_GUARD_ROUTERS` (admin `host:port`s, comma-separated; `_SSLMODE`
//! and `_CA` as for the witness, TLS checked off loopback), `LEPIS_GUARD_ROUTER_TOKEN` (this node's
//! readdress token, `admin::readdress_token_for(LEPIS_READDRESS_TOKEN, node id)`: it writes and
//! reads this node's `node.readdress` jobs alone; the routers' admin token works too, and is not
//! for a guard), `LEPIS_GUARD_ADDRESS` (`host:port` the routers reach this copy at) and
//! `LEPIS_GUARD_ADDRESS_LABELS` (a JSON object of the addressing labels other nodes reach it by,
//! `spec::ADDRESS_LABELS`: every one the row should hold, since readdress writes the set whole).

use std::sync::Arc;

use serde_json::{Value, json};
use tokio::task::JoinHandle;

use super::decide::{Change, Memory, Postgres, SyncNames};
use super::run::{address, http};
use crate::config::NodeAddress;
use crate::ops::spec::{ADDRESS_LABELS, Op};

/// How often a job written is asked after.
const POLL_MS: u64 = 1_000;
/// The longest wait between two tries that failed.
const MAX_BACKOFF_MS: u64 = 30_000;
/// How often a copy the catalog names checks that it still does, while it is the primary.
pub const RECHECK_MS: u64 = 60_000;

#[derive(Clone, Debug)]
pub struct ReaddressConfig {
	pub node: i32,
	pub routers: Vec<NodeAddress>,
	pub token: String,
	/// What `POST /v1/jobs` is sent: `node.readdress` for `node` at this copy's address.
	pub body: Value,
}

impl ReaddressConfig {
	/// None when none of it is set; an error when only some is, or a value is not one.
	pub fn from_get(
		get: &dyn Fn(&str) -> Option<String>,
	) -> Result<Option<ReaddressConfig>, String> {
		const KEYS: [&str; 4] = [
			"LEPIS_GUARD_NODE_ID",
			"LEPIS_GUARD_ROUTERS",
			"LEPIS_GUARD_ROUTER_TOKEN",
			"LEPIS_GUARD_ADDRESS",
		];
		let missing: Vec<&str> = KEYS.iter().copied().filter(|k| get(k).is_none()).collect();
		if missing.len() == KEYS.len() && get("LEPIS_GUARD_ADDRESS_LABELS").is_none() {
			return Ok(None);
		}
		if !missing.is_empty() {
			return Err(format!(
				"{} go together (a data node's guard): {} missing",
				KEYS.join(", "),
				missing.join(", ")
			));
		}
		let need = |k: &str| get(k).expect("checked above");
		let node: i32 = need("LEPIS_GUARD_NODE_ID")
			.parse()
			.ok()
			.filter(|n| *n > 0)
			.ok_or("LEPIS_GUARD_NODE_ID: a lepis.node id (a whole number above 0)")?;
		let mut routers = Vec::new();
		for item in need("LEPIS_GUARD_ROUTERS")
			.split(',')
			.map(str::trim)
			.filter(|r| !r.is_empty())
		{
			let one = |k: &str| {
				if k == "LEPIS_GUARD_ROUTERS" {
					Some(item.to_string())
				} else {
					get(k)
				}
			};
			routers.push(address(&one, "LEPIS_GUARD_ROUTERS", None, 7432)?);
		}
		if routers.is_empty() {
			return Err("LEPIS_GUARD_ROUTERS: at least one admin host:port".into());
		}
		let at = need("LEPIS_GUARD_ADDRESS");
		let (host, port) = at
			.rsplit_once(':')
			.and_then(|(h, p)| Some((h.trim_matches(['[', ']']), p.parse::<u16>().ok()?)))
			.filter(|(h, p)| !h.is_empty() && *p > 0)
			.ok_or_else(|| format!("LEPIS_GUARD_ADDRESS: not host:port: {at}"))?;
		let mut body = json!({"op": "node.readdress", "node": node, "host": host, "port": port});
		if let Some(text) = get("LEPIS_GUARD_ADDRESS_LABELS") {
			let labels: Value = serde_json::from_str(&text)
				.map_err(|e| format!("LEPIS_GUARD_ADDRESS_LABELS: not JSON: {e}"))?;
			let Some(labels) = labels.as_object() else {
				return Err("LEPIS_GUARD_ADDRESS_LABELS: a JSON object".into());
			};
			for (k, v) in labels {
				if !ADDRESS_LABELS.contains(&k.as_str()) {
					return Err(format!(
						"LEPIS_GUARD_ADDRESS_LABELS: {k} is not an addressing label ({})",
						ADDRESS_LABELS.join(", ")
					));
				}
				body[k] = v.clone();
			}
		}
		// Read as the router will, so a body it would refuse is refused here, at the start.
		Op::from_json(&body).map_err(|e| format!("LEPIS_GUARD_ADDRESS_LABELS: {}", e.message))?;
		Ok(Some(ReaddressConfig {
			node,
			routers,
			token: need("LEPIS_GUARD_ROUTER_TOKEN"),
			body,
		}))
	}
}

/// Whether the guard asks now (the top of this file). `named`: the epoch the catalog is known to
/// name this copy at.
pub fn due(pg: &Postgres, mem: &Memory, now: u64, lease_ms: u64, named: Option<u64>) -> bool {
	let primary = matches!(pg, Postgres::Primary { names, .. } if *names != SyncNames::Fenced);
	let handing_over = matches!(
		mem.change,
		Some(Change::Fencing { .. } | Change::HandoverSent { .. })
	);
	primary
		&& !mem.demoted
		&& mem.granted.is_none()
		&& !handing_over
		&& mem
			.renewed_at
			.is_some_and(|t| now.saturating_sub(t) < lease_ms / 4)
		&& named != Some(mem.epoch)
}

/// What one try heard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Heard {
	/// The job is written: its id, asked after next.
	Asked(i64),
	/// The catalog names this copy: the job is done, or the plan was refused as already done.
	Done,
	/// The job is still to run.
	Waiting,
	/// Try again later; `forget`: the job failed or is unknown, so it is asked for again.
	Again { forget: bool, why: String },
}

/// An answer from the admin API, to `POST /v1/jobs` or `GET /v1/jobs/<id>`, in those terms.
pub fn heard(status: u16, body: &Value) -> Heard {
	let error = || {
		let kind = body.pointer("/error/kind").and_then(Value::as_str);
		let message = body.pointer("/error/message").and_then(Value::as_str);
		format!(
			"the router answered {status}{}{}",
			kind.map(|k| format!(" {k}")).unwrap_or_default(),
			message.map(|m| format!(": {m}")).unwrap_or_default()
		)
	};
	match status {
		201 => match body.get("job").and_then(Value::as_i64) {
			Some(id) => Heard::Asked(id),
			None => Heard::Again {
				forget: true,
				why: "the router wrote a job without an id".into(),
			},
		},
		200 => match body.get("state").and_then(Value::as_str) {
			Some("done") => Heard::Done,
			Some("pending" | "running" | "cancelling") => Heard::Waiting,
			state => Heard::Again {
				forget: true,
				why: format!(
					"the job is {}: {}",
					state.unwrap_or("unknown"),
					body.get("error").and_then(Value::as_str).unwrap_or("")
				),
			},
		},
		409 if body.pointer("/error/kind").and_then(Value::as_str) == Some("already_done") => {
			Heard::Done
		}
		404 => Heard::Again {
			forget: true,
			why: error(),
		},
		_ => Heard::Again {
			forget: false,
			why: error(),
		},
	}
}

/// The wait after `failures` tries in a row that failed.
pub fn backoff_ms(failures: u32) -> u64 {
	(POLL_MS << failures.min(5)).min(MAX_BACKOFF_MS)
}

/// The guard's side of it: what it asked, and the try under way.
pub struct Readdress {
	cfg: Arc<ReaddressConfig>,
	tls: Vec<Option<Arc<rustls::ClientConfig>>>,
	named: Option<u64>,
	/// When the catalog was last heard to name it; `recheck`: time to ask again.
	named_at: u64,
	recheck: bool,
	epoch: u64,
	job: Option<i64>,
	failures: u32,
	next_at: u64,
	turn: usize,
	running: Option<JoinHandle<Heard>>,
}

impl Readdress {
	pub fn new(cfg: ReaddressConfig) -> Result<Readdress, String> {
		let tls = cfg
			.routers
			.iter()
			.map(|r| {
				Ok(crate::tls::client_config(r)?.map(|c| {
					let mut c = (*c).clone();
					c.alpn_protocols = vec![b"http/1.1".to_vec()];
					Arc::new(c)
				}))
			})
			.collect::<Result<_, String>>()?;
		Ok(Readdress {
			cfg: Arc::new(cfg),
			tls,
			named: None,
			named_at: 0,
			recheck: false,
			epoch: 0,
			job: None,
			failures: 0,
			next_at: 0,
			turn: 0,
			running: None,
		})
	}

	/// The epoch the catalog is known to name this copy at; None while a recheck is due.
	pub fn named(&self) -> Option<u64> {
		if self.recheck { None } else { self.named }
	}

	/// For the status file: `named` at this epoch, `asking`, or `idle`.
	pub fn state(&self, epoch: u64) -> &'static str {
		if self.named == Some(epoch) {
			"named"
		} else if self.running.is_some() || self.job.is_some() || self.failures > 0 {
			"asking"
		} else {
			"idle"
		}
	}

	/// Each tick: takes a try that finished, and starts the next when `due` and its time has come.
	/// `wait_ms` bounds a try. Returns a problem to report, if the try that finished had one.
	pub async fn tick(&mut self, due: bool, epoch: u64, now: u64, wait_ms: u64) -> Option<String> {
		let mut problem = None;
		if self.running.as_ref().is_some_and(JoinHandle::is_finished) {
			let handle = self.running.take().expect("just seen");
			let got = handle.await.unwrap_or_else(|e| Heard::Again {
				forget: false,
				why: e.to_string(),
			});
			match got {
				Heard::Asked(id) => {
					tracing::info!(
						job = id,
						node = self.cfg.node,
						"asked the routers for node.readdress"
					);
					(self.job, self.failures, self.next_at) = (Some(id), 0, now + POLL_MS);
				}
				Heard::Waiting => (self.failures, self.next_at) = (0, now + POLL_MS),
				Heard::Done => {
					if self.named != Some(self.epoch) {
						tracing::warn!(
							epoch = self.epoch,
							node = self.cfg.node,
							"the catalog names this copy"
						);
					}
					(self.named, self.job, self.failures) = (Some(self.epoch), None, 0);
					(self.named_at, self.recheck) = (now, false);
				}
				Heard::Again { forget, why } => {
					if forget {
						self.job = None;
					}
					self.failures += 1;
					self.next_at = now + backoff_ms(self.failures);
					self.turn += 1;
					problem = Some(format!("node.readdress: {why}"));
				}
			}
		}
		if epoch != self.epoch {
			(self.epoch, self.job, self.failures, self.next_at) = (epoch, None, 0, 0);
			self.recheck = false;
		}
		if self.named == Some(epoch)
			&& !self.recheck
			&& self.running.is_none()
			&& now >= self.named_at + RECHECK_MS
		{
			self.recheck = true;
		}
		let wanted = self.named != Some(epoch) || self.recheck;
		if due && wanted && self.running.is_none() && now >= self.next_at {
			let i = self.turn % self.cfg.routers.len();
			let (cfg, tls, job) = (self.cfg.clone(), self.tls[i].clone(), self.job);
			let mut body = cfg.body.clone();
			body["epoch"] = json!(epoch);
			self.running = Some(tokio::spawn(async move {
				let at = &cfg.routers[i];
				let request = match job {
					Some(id) => request(at, &cfg.token, "GET", &format!("/v1/jobs/{id}"), ""),
					None => request(at, &cfg.token, "POST", "/v1/jobs", &body.to_string()),
				};
				let wait = std::time::Duration::from_millis(wait_ms);
				match tokio::time::timeout(wait, http(at, tls.as_ref(), request)).await {
					Ok(Ok((status, body))) => heard(status, &body),
					Ok(Err(m)) => Heard::Again {
						forget: false,
						why: m,
					},
					Err(_) => Heard::Again {
						forget: false,
						why: format!("{at}: no answer in {wait:?}"),
					},
				}
			}));
		}
		problem
	}
}

fn request(at: &NodeAddress, token: &str, method: &str, path: &str, body: &str) -> String {
	format!(
		"{method} {path} HTTP/1.1\r\nhost: {}\r\nauthorization: Bearer {token}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
		at.host,
		body.len()
	)
}

#[cfg(test)]
mod tests {
	use std::collections::HashMap;

	use super::*;
	use crate::config::SslMode;
	use crate::guard::decide::StandbySeen;

	const L: u64 = 10_000;

	fn primary(names: SyncNames) -> Postgres {
		Postgres::Primary {
			names,
			standby: None::<StandbySeen>,
			candidate: None,
			lsn: 0,
			archive_fenced: None,
		}
	}

	fn leased(epoch: u64, renewed_at: u64) -> Memory {
		Memory {
			epoch,
			renewed_at: Some(renewed_at),
			..Memory::default()
		}
	}

	#[test]
	fn a_promoted_copy_asks_once_per_epoch_and_only_while_it_holds_the_lease() {
		// Just promoted (its lease counts from its Ask): commits wait for nobody, it asks.
		let promoted = Memory::promoted(2, 9_000);
		assert!(due(&primary(SyncNames::Off), &promoted, 9_500, L, None));
		// Done at this epoch: not again. Named at an older epoch: again.
		assert!(!due(&primary(SyncNames::Off), &promoted, 9_500, L, Some(2)));
		assert!(due(&primary(SyncNames::Off), &promoted, 9_500, L, Some(1)));
		// A restarted guard on the primary: nothing until a renewal is accepted at its epoch.
		let restarted = Memory {
			epoch: 2,
			..Memory::default()
		};
		assert!(!due(&primary(SyncNames::Standby), &restarted, 100, L, None));
		assert!(due(
			&primary(SyncNames::Standby),
			&leased(2, 100),
			200,
			L,
			None
		));
		// Less than a quarter lease of it left: the try could outlast the place.
		assert!(!due(
			&primary(SyncNames::Standby),
			&leased(2, 0),
			L / 4,
			L,
			None
		));
		// Never a standby, a copy down, a fenced or demoted one, nor one granted and not promoted yet.
		let standby = Postgres::Standby {
			receive_age_ms: None,
		};
		assert!(!due(&standby, &leased(2, 0), 100, L, None));
		assert!(!due(&Postgres::Down, &leased(2, 0), 100, L, None));
		assert!(!due(
			&primary(SyncNames::Fenced),
			&leased(2, 0),
			100,
			L,
			None
		));
		let demoted = Memory {
			demoted: true,
			..leased(2, 0)
		};
		assert!(!due(&primary(SyncNames::Standby), &demoted, 100, L, None));
		let granted = Memory {
			granted: Some(3),
			..leased(3, 0)
		};
		assert!(!due(&primary(SyncNames::Standby), &granted, 100, L, None));
		// Handing its place over: not; bringing in a new standby: still.
		let handing = Memory {
			change: Some(Change::HandoverSent {
				id: "h".into(),
				from: 1,
			}),
			..leased(2, 0)
		};
		assert!(!due(&primary(SyncNames::Standby), &handing, 100, L, None));
		let replacing = Memory {
			change: Some(Change::Both {
				id: "r".into(),
				to: "c".into(),
				since: 0,
			}),
			..leased(2, 0)
		};
		assert!(due(&primary(SyncNames::Both), &replacing, 100, L, None));
	}

	#[test]
	fn the_routers_answers_read_as_done_waiting_or_again() {
		assert_eq!(heard(201, &json!({"job": 7, "plan": {}})), Heard::Asked(7));
		let already = json!({"error": {"code": "conflict", "kind": "already_done", "message": "n2 is already at b:5432"}});
		assert_eq!(heard(409, &already), Heard::Done);
		assert_eq!(heard(200, &json!({"id": 7, "state": "done"})), Heard::Done);
		assert_eq!(heard(200, &json!({"state": "running"})), Heard::Waiting);
		assert_eq!(heard(200, &json!({"state": "pending"})), Heard::Waiting);
		assert!(matches!(
			heard(200, &json!({"state": "failed", "error": "b is a standby"})),
			Heard::Again { forget: true, why } if why.contains("b is a standby")
		));
		assert!(matches!(
			heard(404, &json!({"error": {"kind": "no_such_job"}})),
			Heard::Again { forget: true, .. }
		));
		let unsuitable = json!({"error": {"kind": "node_unsuitable", "message": "what answers at b:5432 is a standby"}});
		assert!(matches!(
			heard(409, &unsuitable),
			Heard::Again { forget: false, why } if why.contains("node_unsuitable")
		));
		assert!(matches!(
			heard(500, &Value::Null),
			Heard::Again { forget: false, .. }
		));
		assert_eq!(
			(backoff_ms(0), backoff_ms(1), backoff_ms(4), backoff_ms(9)),
			(1_000, 2_000, 16_000, 30_000)
		);
	}

	fn cfg(pairs: &[(&str, &str)]) -> Result<Option<ReaddressConfig>, String> {
		let m: HashMap<String, String> = pairs
			.iter()
			.map(|(k, v)| (k.to_string(), v.to_string()))
			.collect();
		ReaddressConfig::from_get(&|k| m.get(k).cloned())
	}

	#[test]
	fn the_configuration_is_all_or_none_and_read_as_the_router_reads_it() {
		assert!(cfg(&[]).unwrap().is_none(), "the home's guard: none");
		let full = [
			("LEPIS_GUARD_NODE_ID", "2"),
			("LEPIS_GUARD_ROUTERS", "127.0.0.1:7432, 10.99.0.4:7432"),
			("LEPIS_GUARD_ROUTERS_CA", "/etc/lepis/ca.pem"),
			("LEPIS_GUARD_ROUTER_TOKEN", "an-admin-token-of-sixteen"),
			("LEPIS_GUARD_ADDRESS", "10.99.0.5:15433"),
			(
				"LEPIS_GUARD_ADDRESS_LABELS",
				r#"{"peer_host": "10.99.0.5", "peer_port": 15433}"#,
			),
		];
		let c = cfg(&full).unwrap().unwrap();
		assert_eq!(c.node, 2);
		assert_eq!(c.routers.len(), 2);
		assert_eq!(c.routers[0].sslmode, SslMode::Disable, "loopback");
		assert_eq!(c.routers[1].sslmode, SslMode::VerifyFull, "off loopback");
		assert!(c.routers[1].ca_file.is_some());
		assert_eq!(
			c.body,
			json!({"op": "node.readdress", "node": 2, "host": "10.99.0.5", "port": 15433, "peer_host": "10.99.0.5", "peer_port": 15433})
		);
		assert_eq!(
			Op::from_json(&c.body).unwrap().name(),
			"node.readdress",
			"what the router reads"
		);
		// Some without the rest.
		assert!(cfg(&full[..2]).is_err());
		assert!(cfg(&[("LEPIS_GUARD_ADDRESS_LABELS", "{}")]).is_err());
		for (k, bad) in [
			("LEPIS_GUARD_NODE_ID", "n2"),
			("LEPIS_GUARD_NODE_ID", "0"),
			("LEPIS_GUARD_ADDRESS", "10.99.0.5"),
			("LEPIS_GUARD_ADDRESS", "10.99.0.5:0"),
			("LEPIS_GUARD_ROUTERS", " , "),
			("LEPIS_GUARD_ADDRESS_LABELS", r#"{"name": "n9"}"#),
			("LEPIS_GUARD_ADDRESS_LABELS", "[]"),
			("LEPIS_GUARD_ADDRESS_LABELS", r#"{"peer_port": "x"}"#),
		] {
			let mut with: Vec<(&str, &str)> =
				full.iter().filter(|(n, _)| *n != k).copied().collect();
			with.push((k, bad));
			assert!(cfg(&with).is_err(), "{k}={bad}");
		}
	}
}
