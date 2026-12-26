//! A client that speaks the wire itself, and what it is told beside what a plain Postgres with the same rows
//! tells it.
#![allow(dead_code)]

use super::*;
use lepis::backend::{self, BoxStream};
use lepis::config::{NodeAddress, SslMode};
use lepis::frame::FrameReader;
use lepis::scram::ClientCredential;
use lepis::wire::{self, Body, Message};
use tokio::io::AsyncWriteExt;

/// A connection that is spoken to in whole messages.
pub struct Raw(pub FrameReader<BoxStream>);

impl Raw {
	pub async fn new(address: &str, user: &str, password: &str) -> Raw {
		Raw::with(address, user, password, &[]).await
	}

	/// With more given at the login.
	pub async fn with(address: &str, user: &str, password: &str, more: &[(&str, &str)]) -> Raw {
		let (host, port) = address.rsplit_once(':').unwrap();
		let at = NodeAddress {
			host: host.into(),
			port: port.parse().unwrap(),
			sslmode: SslMode::Disable,
			ca_file: None,
		};
		let params: Vec<(String, String)> = [
			("user", user),
			("database", "postgres"),
			("application_name", "together"),
		]
		.iter()
		.chain(more)
		.map(|(k, v)| (k.to_string(), v.to_string()))
		.collect();
		let b = backend::connect(
			&at,
			None,
			&params,
			ClientCredential::Password(password.into()),
		)
		.await
		.unwrap_or_else(|e| panic!("{user}@{address}: {e}"));
		Raw(FrameReader::new(b.stream))
	}

	/// Sends it all in one write, and gives every answer until as many ReadyForQuery as it asked for.
	pub async fn say(&mut self, msgs: &[Message]) -> Vec<String> {
		let bytes: Vec<u8> = msgs.iter().flat_map(|m| m.encode()).collect();
		self.0.get_mut().write_all(&bytes).await.unwrap();
		self.0.get_mut().flush().await.unwrap();
		let mut due = msgs.iter().filter(|m| matches!(m.tag, b'Q' | b'S')).count();
		let mut out = Vec::new();
		while due > 0 {
			let m = tokio::time::timeout(std::time::Duration::from_secs(20), self.0.next())
				.await
				.unwrap_or_else(|_| panic!("no answer after {out:?}"))
				.unwrap_or_else(|e| panic!("the session ended ({e}) after {out:?}"));
			match m.tag {
				b'N' | b'S' => continue,
				b'Z' => {
					due -= 1;
					out.push(format!("ready {}", char::from(m.body[0])));
				}
				b'D' => {
					let row: Vec<String> = wire::parse_data_row(&m.body)
						.unwrap()
						.into_iter()
						.map(|v| {
							v.map_or("null".into(), |b| String::from_utf8_lossy(&b).into_owned())
						})
						.collect();
					out.push(format!("({})", row.join(", ")));
				}
				b'C' => out.push(String::from_utf8_lossy(&m.body[..m.body.len() - 1]).into_owned()),
				b'E' => {
					let code = wire::parse_error_fields(&m.body)
						.into_iter()
						.find(|(k, _)| *k == b'C')
						.unwrap()
						.1;
					out.push(format!("error {code}"));
				}
				t => out.push(char::from(t).to_string()),
			}
		}
		out
	}
}

pub fn q(sql: &str) -> Message {
	wire::query(sql)
}
/// Parse, Bind (text parameters), Execute of one statement.
pub fn run(name: &str, sql: &str, params: &[&str]) -> Vec<Message> {
	let mut v = vec![parse(name, sql)];
	v.extend(bound(name, params));
	v
}
pub fn parse(name: &str, sql: &str) -> Message {
	Body::new()
		.cstr(name)
		.cstr(sql)
		.bytes(&[0, 0])
		.message(b'P')
}
pub fn bound(name: &str, params: &[&str]) -> Vec<Message> {
	let mut b = Body::new().cstr("").cstr(name).bytes(&[0, 0]);
	b = b.bytes(&(params.len() as u16).to_be_bytes());
	for p in params {
		b = b.i32(p.len() as i32).bytes(p.as_bytes());
	}
	vec![
		b.bytes(&[0, 0]).message(b'B'),
		Body::new().cstr("").i32(0).message(b'E'),
	]
}
pub fn just(tag: u8) -> Message {
	Message::new(tag, vec![])
}

/// A tenant on each node, the home node's first.
pub fn one_per_node(b: &Bed) -> [i64; 3] {
	let ids: Vec<NodeId> = node_ids(b).iter().map(|(i, _)| *i).collect();
	let ks = keyspace("tenant", KeyType::Int8, TENANT_SEED, &ids);
	let on = |id: NodeId| {
		(1..500i64)
			.find(|t| {
				let h = KeyType::Int8.hash_text_value(&t.to_string(), ks.seed);
				ks.owner_of_hash(h.unwrap()) == id
			})
			.unwrap()
	};
	[on(ids[0]), on(ids[1]), on(ids[2])]
}

/// A name, and what the client sends: each entry is one write.
pub type Case = (&'static str, Vec<Vec<Message>>);

pub struct Say {
	pub a: i64,
	pub b: i64,
	pub c: i64,
}

impl Say {
	pub fn set(&self, t: i64, v: &str) -> String {
		format!("update oracle.orders set status = '{v}' where tenant_id = {t} and order_id = 1")
	}
	pub fn fails(&self, t: i64) -> String {
		format!(
			"update oracle.orders set total_cents = 1 / (order_id - 1) where tenant_id = {t} and order_id = 1"
		)
	}
	pub fn state(&self) -> String {
		format!(
			"select tenant_id, status from oracle.orders where order_id = 1 and tenant_id in ({}, {}, {}) order by 1",
			self.a, self.b, self.c
		)
	}
	/// One string.
	pub fn string(&self, stmts: &[&str]) -> Vec<Message> {
		vec![q(&stmts.join("; "))]
	}
	/// Each statement after the answer to the one before it.
	pub fn each(&self, stmts: &[&str]) -> Vec<Vec<Message>> {
		stmts.iter().map(|s| vec![q(s)]).collect()
	}
}

pub async fn compared(b: &Bed, lepis: &str, s: &Say, cases: Vec<Case>) {
	let wrong = differences(b, lepis, s, cases).await;
	assert!(wrong.is_empty(), "\n{}", wrong.join("\n"));
}

/// Each answer that is not a plain Postgres's.
pub async fn differences(b: &Bed, lepis: &str, s: &Say, cases: Vec<Case>) -> Vec<String> {
	let mut wrong = Vec::new();
	for (name, writes) in cases {
		let mut told = Vec::new();
		for (user, password, at) in [
			("lepis_app", "app-pw", &b.reference),
			("lepis_app", "app-pw", &lepis.to_string()),
		] {
			let mut c = Raw::new(at, user, password).await;
			for t in [s.a, s.b, s.c] {
				c.say(&[q(&s.set(t, "0"))]).await;
			}
			let mut out = Vec::new();
			for w in &writes {
				out.push(c.say(w).await);
			}
			// What another session sees after it: only what was committed.
			let mut other = Raw::new(at, user, password).await;
			out.push(other.say(&[q(&s.state())]).await);
			told.push(out);
		}
		if told[0] != told[1] {
			for (i, (want, got)) in told[0].iter().zip(&told[1]).enumerate() {
				if want != got {
					wrong.push(format!(
						"{name}, write {i}:\n  postgres {want:?}\n  lepis    {got:?}"
					));
				}
			}
		}
	}
	for (_, a) in node_ids(b) {
		let c = connect(&a, "postgres", "x").await;
		let n: i64 = c
			.query_one("select count(*) from pg_prepared_xacts", &[])
			.await
			.unwrap()
			.get(0);
		assert_eq!(n, 0, "{a} holds a prepared transaction");
	}
	wrong
}
