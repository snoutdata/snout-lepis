//! Where a role's SCRAM verifier comes from: the home node, read over Lepis's own service login
//! and cached briefly. A role that does not exist, cannot log in, or has no SCRAM verifier gets a
//! mock verifier, so the exchange runs to the end and fails the same way a wrong password does:
//! a client cannot tell "no such role" from "wrong password" (what Postgres does too).

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use crate::backend::{self, Backend};
use crate::config::Config;
use crate::scram::{ClientCredential, Verifier};

const CACHE_FOR: Duration = Duration::from_secs(30);
/// How long the home has to answer one lookup: every other login waits for it.
const ANSWER: Duration = Duration::from_secs(5);

/// Why a role's verifier could not be read. The client is told differently: a home node that cannot
/// be reached is a moment (it is restarting, failing over or moving to another server) and the
/// login may be tried again; a query the home node refused is a fault of ours and will not pass by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerifierError {
	/// The service login failed, or its connection broke and could not be opened again.
	Unreachable(String),
	/// The home node answered the verifier query with an error.
	Refused(String),
}

impl std::fmt::Display for VerifierError {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			VerifierError::Unreachable(e) | VerifierError::Refused(e) => f.write_str(e),
		}
	}
}

pub struct VerifierSource {
	config: Arc<Config>,
	tls: crate::tls::SharedTls,
	/// The service connection kept between lookups, and the home it was made to. Out of here while one
	/// asks: a lookup given up half way closes it, since the answer still to come would be read as the
	/// next role's.
	conn: Mutex<Option<(crate::config::NodeAddress, Backend)>>,
	cache: std::sync::Mutex<HashMap<String, (Instant, Option<Verifier>)>>,
	mock_secret: [u8; 32],
}

impl VerifierSource {
	pub fn new(config: Arc<Config>, tls: crate::tls::SharedTls) -> Self {
		let mut mock_secret = [0u8; 32];
		getrandom::fill(&mut mock_secret).expect("the operating system has randomness");
		VerifierSource {
			config,
			tls,
			conn: Mutex::new(None),
			cache: Default::default(),
			mock_secret,
		}
	}

	/// The role's verifier, or a mock one that no proof can satisfy. The bool says which, for
	/// the log only.
	pub async fn verifier(&self, role: &str) -> Result<(Verifier, bool), VerifierError> {
		if let Some((at, v)) = self.cache.lock().expect("verifier cache").get(role)
			&& at.elapsed() < CACHE_FOR
		{
			return Ok(match v {
				Some(v) => (v.clone(), true),
				None => (self.mock(role), false),
			});
		}
		let found = self.lookup(role).await?;
		self.cache
			.lock()
			.expect("verifier cache")
			.insert(role.to_string(), (Instant::now(), found.clone()));
		Ok(match found {
			Some(v) => (v, true),
			None => (self.mock(role), false),
		})
	}

	/// After a failed login the cached verifier may be stale (the password was just changed).
	pub fn forget(&self, role: &str) {
		self.cache.lock().expect("verifier cache").remove(role);
	}

	async fn lookup(&self, role: &str) -> Result<Option<Verifier>, VerifierError> {
		let mut kept = self.conn.lock().await;
		for attempt in 0..2 {
			// The copy asked so far may go on running, fenced: passwords change on the new home.
			let (home, mut c) = match kept.take() {
				Some((at, c)) if !self.config.homes.is_other(&at) => (at, c),
				_ => {
					let home = self.config.home();
					match self.connect(&home).await {
						Ok(c) => (home, c),
						// Replaced while it was asked: the new one is.
						Err(_) if attempt == 0 && self.config.homes.is_other(&home) => continue,
						Err(e) => return Err(VerifierError::Unreachable(e)),
					}
				}
			};
			let asked = tokio::time::timeout(ANSWER, c.query(&self.config.verifier_query, &[role]))
				.await
				.unwrap_or_else(|_| {
					Err(backend::BackendError::Unreachable(format!(
						"no answer within {} ms",
						ANSWER.as_millis()
					)))
				});
			match asked {
				Ok(rows) => {
					*kept = Some((home, c));
					let value = rows
						.into_iter()
						.next()
						.and_then(|r| r.into_iter().next().flatten());
					return Ok(value.and_then(|v| Verifier::parse(&v).ok()));
				}
				// The lookup itself refused; a connection the server ended (57P01) is made again below.
				Err(e @ backend::BackendError::Refused(_)) if !matches!(&e, backend::BackendError::Refused(m) if crate::follow::ended_by_the_server(m)) =>
				{
					*kept = Some((home, c));
					return Err(VerifierError::Refused(format!(
						"the verifier query failed: {e}"
					)));
				}
				Err(e) if attempt == 1 => {
					return Err(VerifierError::Unreachable(format!(
						"the home node's service connection broke: {e}"
					)));
				}
				Err(_) => {}
			}
		}
		unreachable!("the loop returns")
	}

	async fn connect(&self, home: &crate::config::NodeAddress) -> Result<Backend, String> {
		let s = &self.config.service;
		let mut params = crate::backend::own_session(&s.user, &s.database, "snout-lepis");
		// Somebody's own query (LEPIS_VERIFIER_QUERY) may name what it reads without a schema.
		if self.config.verifier_query != crate::config::DEFAULT_VERIFIER_QUERY {
			params.retain(|(k, _)| k != "search_path");
		}
		let tls = self.tls.read().unwrap_or_else(|e| e.into_inner()).clone();
		let credential = ClientCredential::Password(s.password.clone());
		crate::left::Watch::homes(&self.config.homes)
			.session(backend::connect(home, tls.as_ref(), &params, credential))
			.await
			.map_err(|e| format!("service login to {home}: {e}"))
	}

	fn mock(&self, role: &str) -> Verifier {
		let mut h = Sha256::new();
		h.update(self.mock_secret);
		h.update(role.as_bytes());
		let d: [u8; 32] = h.finalize().into();
		let mut stored_key = [0u8; 32];
		let mut server_key = [0u8; 32];
		getrandom::fill(&mut stored_key).expect("the operating system has randomness");
		getrandom::fill(&mut server_key).expect("the operating system has randomness");
		Verifier {
			iterations: 4096,
			salt: d[..16].to_vec(),
			stored_key,
			server_key,
		}
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::live::fake::{Home, router};
	use crate::wire::{Body, Message, read_message};
	use tokio::io::AsyncWriteExt;

	const OF_A: &str = "SCRAM-SHA-256$4096:YWFhYWFhYWFhYWFhYWFhYQ==$\
		YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE=:YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE=";

	/// A login that gives up while its lookup waits (`AUTHENTICATION_TIMEOUT`, a router that stops) leaves
	/// the home's answer unread. The next role's lookup must never read it as its own.
	#[tokio::test]
	async fn a_lookup_given_up_leaves_no_answer_for_the_next_role() {
		// Nobody listens there: a lookup without the kept connection fails.
		let config = Config::from_map(&HashMap::from([
			("LEPIS_HOME".to_string(), "127.0.0.1:1".to_string()),
			("LEPIS_HOME_SSLMODE".to_string(), "disable".to_string()),
			("LEPIS_SERVICE_USER".to_string(), "lepis".to_string()),
			("LEPIS_SERVICE_PASSWORD".to_string(), "x".to_string()),
			("LEPIS_SERVICE_DATABASE".to_string(), "app".to_string()),
		]))
		.expect("config");
		let source = VerifierSource::new(Arc::new(config), Default::default());
		let (ours, mut home) = tokio::io::duplex(64 * 1024);
		let to = source.config.home();
		*source.conn.lock().await = Some((
			to,
			Backend {
				stream: Box::new(ours),
				pid: 1,
				key: Vec::new(),
				minor: 0,
				opening: Vec::new(),
				ready: Message::new(b'Z', vec![b'I']),
			},
		));
		let gave_up = tokio::time::timeout(Duration::from_millis(100), source.verifier("a")).await;
		assert!(gave_up.is_err(), "the home has not answered yet");

		// The home's answer about a arrives now.
		tokio::spawn(async move {
			let row = Body::new()
				.bytes(&1u16.to_be_bytes())
				.i32(OF_A.len() as i32)
				.bytes(OF_A.as_bytes())
				.message(b'D');
			let mut answer = row.encode();
			answer.extend(Message::new(b'Z', vec![b'I']).encode());
			let _ = home.write_all(&answer).await;
			while read_message(&mut home, 1 << 20).await.is_ok() {}
		});
		let of_b = tokio::time::timeout(Duration::from_secs(5), source.verifier("b"))
			.await
			.expect("answered");
		assert!(
			!matches!(of_b, Ok((_, true))),
			"b was given the verifier of a"
		);
	}

	#[tokio::test]
	async fn a_password_is_looked_up_on_the_home_in_use() {
		let (old, new) = (Home::new().await, Home::new().await);
		let verifier = |salt: &[u8]| Verifier::from_password("x", salt, 4096).encode();
		let (before, after) = (verifier(b"the old salt"), verifier(b"the new salt"));
		old.verifier(&before);
		new.verifier(&after);
		let app = router(&[&old, &new], 10_000);
		let salt = async || app.verifiers.verifier("app").await.unwrap().0.salt;
		assert_eq!(salt().await, b"the old salt");
		// The old home goes on running, fenced, with the passwords of that moment.
		old.fence();
		app.config.homes.set(1);
		app.verifiers.forget("app");
		assert_eq!(salt().await, b"the new salt");
	}
}
