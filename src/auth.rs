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
	/// The service connection, and the home it was made to.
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
		let mut conn = self.conn.lock().await;
		for attempt in 0..2 {
			// The copy asked so far may go on running, fenced: passwords change on the new home.
			if conn
				.as_ref()
				.is_none_or(|(at, _)| self.config.homes.is_other(at))
			{
				let home = self.config.home();
				let c = self.connect(&home).await;
				*conn = Some((home, c.map_err(VerifierError::Unreachable)?));
			}
			let (_, c) = conn.as_mut().expect("just connected");
			match c.query(&self.config.verifier_query, &[role]).await {
				Ok(rows) => {
					let value = rows
						.into_iter()
						.next()
						.and_then(|r| r.into_iter().next().flatten());
					return Ok(value.and_then(|v| Verifier::parse(&v).ok()));
				}
				// The lookup itself refused; a connection the server ended (57P01) is made again below.
				Err(e @ backend::BackendError::Refused(_)) if !matches!(&e, backend::BackendError::Refused(m) if crate::follow::ended_by_the_server(m)) =>
				{
					return Err(VerifierError::Refused(format!(
						"the verifier query failed: {e}"
					)));
				}
				Err(e) => {
					*conn = None;
					if attempt == 1 {
						return Err(VerifierError::Unreachable(format!(
							"the home node's service connection broke: {e}"
						)));
					}
				}
			}
		}
		unreachable!("the loop returns")
	}

	async fn connect(&self, home: &crate::config::NodeAddress) -> Result<Backend, String> {
		let s = &self.config.service;
		let params = vec![
			("user".to_string(), s.user.clone()),
			("database".to_string(), s.database.clone()),
			("application_name".to_string(), "snout-lepis".to_string()),
		];
		let tls = self.tls.read().unwrap_or_else(|e| e.into_inner()).clone();
		backend::connect(
			home,
			tls.as_ref(),
			&params,
			ClientCredential::Password(s.password.clone()),
		)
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
