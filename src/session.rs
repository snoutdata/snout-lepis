//! One client connection, from the first byte to the last.
//!
//! Phase 0 is a pass-through: the client is authenticated by Lepis, a session is opened on the
//! home node as the same role with the same startup parameters, and from the first
//! `ReadyForQuery` on, bytes are relayed both ways. Phase 1 replaces the relay with routing.
//! The relay reads the node's side as frames, only to stop at a commit its synchronous standby
//! did not confirm (`relay_from_node`).
//! A client has `AUTHENTICATION_TIMEOUT` to get that far, as Postgres gives it
//! `authentication_timeout`; one that stalls is let go, so it cannot hold a slot.

use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio_rustls::TlsAcceptor;

use crate::backend::{self, BackendError, BoxStream};
use crate::cancel;
use crate::fence;
use crate::left;
use crate::router::Router;
use crate::scram::{self, Binding, ClientCredential, ClientSecret, ServerExchange};
use crate::server::{App, Shutdown};
use crate::tls::ALPN_POSTGRESQL;
use crate::wire::{self, ErrorFields, MAX_SETUP_MESSAGE_LEN, Message, Startup, WireError};

/// The newest protocol minor version Lepis speaks to clients.
const NEWEST_MINOR: u32 = 2;

/// How long a client has to log in, as Postgres's `authentication_timeout` defaults to.
pub const AUTHENTICATION_TIMEOUT: Duration = Duration::from_secs(60);

pub async fn run(app: Arc<App>, tcp: TcpStream) {
	run_with_timeout(app, tcp, AUTHENTICATION_TIMEOUT).await
}

/// `run`, with the time a client has to log in.
pub async fn run_with_timeout(app: Arc<App>, tcp: TcpStream, limit: Duration) {
	let peer = tcp.peer_addr().ok();
	if let Err(e) = serve(app, tcp, limit).await {
		match e {
			WireError::Io(ref io) if io.kind() == std::io::ErrorKind::UnexpectedEof => {}
			_ => tracing::debug!(?peer, "session ended: {e}"),
		}
	}
}

/// A client that has logged in, with its session on the home node.
struct Opened {
	client: BoxStream,
	params: Vec<(String, String)>,
	user: String,
	client_key: ClientSecret,
	backend: backend::Backend,
	/// The home it is on.
	home: crate::config::NodeAddress,
	/// The home node's slot, for a client that will be pooled (`gate.rs`).
	slot: Option<crate::gate::Slot>,
	minor: u32,
}

/// What a client's first packets came to, once encryption is settled. Shared by the routing
/// listener and the home pass-through (`passthrough.rs`), so both answer TLS, GSSAPI and a
/// repeated request the same way.
pub(crate) enum Preamble {
	/// The connection ended there: direct TLS with no certificate or without the `postgresql`
	/// ALPN, or encryption asked for twice (the client was told).
	Closed,
	/// A cancel request, for the caller to deliver; the connection ends after it.
	Cancel { pid: i32, key: Vec<u8> },
	/// A startup packet, read on `client` (TLS when `encrypted`).
	Startup {
		client: BoxStream,
		encrypted: bool,
		/// The version exactly as requested.
		version: u32,
		params: Vec<(String, String)>,
	},
}

/// TLS (by SSLRequest, or direct), GSSAPI declined, then the first packet that is not about
/// encryption. A client that asks for no encryption is served in the clear, as Postgres serves it
/// when `pg_hba` allows `host`.
pub(crate) async fn preamble(app: &App, tcp: TcpStream) -> Result<Preamble, WireError> {
	tcp.set_nodelay(true).ok();

	// A Postgres 17+ client may skip SSLRequest and start TLS at once (sslnegotiation=direct);
	// its first byte is then a TLS handshake record.
	let mut first = [0u8; 1];
	let direct_tls = tcp.peek(&mut first).await? == 1 && first[0] == 0x16;
	let mut client: BoxStream;
	let mut encrypted = false;
	if direct_tls {
		let Some(acceptor) = &app.tls_acceptor else {
			return Ok(Preamble::Closed);
		};
		let tls = acceptor.accept(tcp).await?;
		if tls.get_ref().1.alpn_protocol() != Some(ALPN_POSTGRESQL) {
			return Ok(Preamble::Closed);
		}
		client = Box::new(tls);
		encrypted = true;
	} else {
		client = Box::new(tcp);
	}

	loop {
		match wire::read_startup(&mut client).await? {
			Startup::SslRequest if !encrypted => match &app.tls_acceptor {
				Some(acceptor) => {
					client.write_all(b"S").await?;
					client = Box::new(accept(acceptor, client).await?);
					encrypted = true;
				}
				None => client.write_all(b"N").await?,
			},
			Startup::GssEncRequest if !encrypted => client.write_all(b"N").await?,
			Startup::SslRequest | Startup::GssEncRequest => {
				refuse(
					&mut client,
					ErrorFields::fatal("08P01", "encryption requested twice"),
				)
				.await?;
				return Ok(Preamble::Closed);
			}
			Startup::Cancel { pid, key } => return Ok(Preamble::Cancel { pid, key }),
			Startup::Startup { version, params } => {
				return Ok(Preamble::Startup {
					client,
					encrypted,
					version,
					params,
				});
			}
		}
	}
}

/// Everything before the session is relayed: TLS, the startup packet, SCRAM and the home node's
/// session. None when the connection ended there (a cancel request, a refusal).
async fn open(app: &Arc<App>, tcp: TcpStream) -> Result<Option<Opened>, WireError> {
	let (mut client, encrypted, version, params) = match preamble(app, tcp).await? {
		Preamble::Closed => return Ok(None),
		Preamble::Cancel { pid, key } => {
			app.cancels.cancel(pid, &key).await;
			crate::router::spread::cancel(pid, &key).await;
			return Ok(None);
		}
		Preamble::Startup {
			client,
			encrypted,
			version,
			params,
		} => (client, encrypted, version, params),
	};

	// Protocol version and `_pq_.` options: Lepis knows no options, and speaks up to 3.2.
	let requested_minor = version & 0xffff;
	let unknown_options: Vec<String> = params
		.iter()
		.filter(|(k, _)| k.starts_with("_pq_."))
		.map(|(k, _)| k.clone())
		.collect();
	let minor = requested_minor.min(NEWEST_MINOR);
	if requested_minor > NEWEST_MINOR || !unknown_options.is_empty() {
		wire::write_all(
			&mut client,
			&wire::negotiate_protocol_version(minor, &unknown_options).encode(),
		)
		.await?;
	}
	let params: Vec<(String, String)> = params
		.into_iter()
		.filter(|(k, _)| !k.starts_with("_pq_."))
		.collect();

	let Some(user) = Startup::param(&params, "user").map(str::to_string) else {
		return refuse(
			&mut client,
			ErrorFields::fatal(
				"28000",
				"no PostgreSQL user name specified in startup packet",
			),
		)
		.await
		.map(|_| None);
	};
	if let Some(r) = Startup::param(&params, "replication")
		&& !matches!(r, "false" | "off" | "no" | "0")
	{
		return refuse(
			&mut client,
			ErrorFields::fatal("08P01", "Lepis does not route replication connections")
				.with_hint("Connect to a node directly for replication."),
		)
		.await
		.map(|_| None);
	}

	// Its home is the primary no more, and it has no other: closed before a word, so the door takes the
	// login to a router that has one.
	if crate::follow::aside(app) {
		return Ok(None);
	}
	// A planned switch under way: the login waits for the new primary, its password lookup too.
	crate::follow::hold(app).await;

	// Its password looked up before a word to the client (`authenticate` finds it kept): a lookup the
	// fence cut is made again on the new primary, or the login leaves for another router, unseen. One
	// whose home was lost waits for the copy that takes its place (follow.rs).
	let waiting = tokio::time::Instant::now();
	for _ in 0..crate::follow::TRIES {
		let (home, at) = (app.config.home(), std::time::Instant::now());
		let Err(crate::auth::VerifierError::Unreachable(_)) = app.verifiers.verifier(&user).await
		else {
			break;
		};
		if at.elapsed() >= crate::follow::CUT_WITHIN && crate::follow::someone_writes(app).await {
			break;
		}
		crate::follow::look(app).await;
		if crate::follow::aside(app) {
			return Ok(None);
		}
		if !crate::follow::open_again(app, &home, crate::follow::Doubt::Cut, waiting).await {
			break;
		}
	}

	// SCRAM with the client.
	// Channel binding ties the proof to THIS TLS session, so it exists only on an encrypted one.
	let binding = if encrypted {
		app.channel_binding.as_deref()
	} else {
		None
	};
	let client_key = match authenticate(app, &mut client, &user, binding).await? {
		Ok(secret) => secret,
		Err(fields) => return refuse(&mut client, fields).await.map(|_| None),
	};

	// A client that will be pooled takes its turn for this connection. Anything else keeps what it
	// connects with, and the node's own limit is the one that applies.
	let slot = {
		let database = Startup::param(&params, "database").unwrap_or(&user);
		let pooled = !app.config.session_roles.contains(&user)
			&& crate::router::settings::get(app).await.transaction_pool;
		let gate_node = app
			.catalog()
			.filter(|_| pooled && database == app.config.service.database)
			.and_then(|c| {
				c.home()
					.map(|n| format!("{}:{}/{}", n.host, n.port, n.dbname))
			});
		match gate_node {
			Some(node) => match crate::router::sign_in_slot(app, &node, &user).await {
				Ok(slot) => slot,
				Err(fields) => return refuse(&mut client, fields).await.map(|_| None),
			},
			None => None,
		}
	};

	// The same session on the home node, as the same role.
	let mut node = app.config.home();
	let connect = async |node: &crate::config::NodeAddress| {
		let tls = app.node_tls();
		let credential = ClientCredential::Key(client_key.clone());
		left::Watch::home(app)
			.session(backend::connect(node, tls.as_ref(), &params, credential))
			.await
	};
	let mut tried_at = std::time::Instant::now();
	let mut connected = connect(&node).await;
	// Fenced for a planned switch since the follower last asked: again, on the new primary.
	for _ in 0..crate::follow::TRIES {
		let doubt = match &connected {
			// Its home was replaced while it was tried, however long that took.
			Err(BackendError::Unreachable(_)) if app.config.homes.is_other(&node) => {
				Some(crate::follow::Doubt::Cut)
			}
			tried => crate::follow::doubt(tried, tried_at.elapsed()),
		};
		let Some(doubt) = doubt else {
			break;
		};
		if !crate::follow::open_again(app, &node, doubt, waiting).await {
			break;
		}
		node = app.config.home();
		tried_at = std::time::Instant::now();
		connected = connect(&node).await;
	}
	let backend = match connected {
		Ok(b) => b,
		Err(BackendError::Refused(m)) => {
			let m = missing_connect_hint(m, &user);
			wire::write_all(&mut client, &m.encode()).await?;
			return Ok(None);
		}
		Err(e) => {
			tracing::warn!(%node, %user, "node session: {e}");
			return refuse(
				&mut client,
				ErrorFields::fatal("08006", format!("could not open a session on {node}"))
					.with_detail(e.to_string()),
			)
			.await
			.map(|_| None);
		}
	};

	Ok(Some(Opened {
		client,
		params,
		user,
		client_key,
		backend,
		home: node,
		slot,
		minor,
	}))
}

async fn serve(app: Arc<App>, tcp: TcpStream, limit: Duration) -> Result<(), WireError> {
	// Postgres's authentication_timeout: a client that never finishes logging in gives its slot
	// back, and the connection is closed without a word, as Postgres closes it. So is one still
	// logging in when the router stops.
	let mut shutdown = app.shutdown();
	let opened = tokio::select! {
		opened = tokio::time::timeout(limit, open(&app, tcp)) => match opened {
			Ok(opened) => opened?,
			Err(_) => {
				tracing::debug!("authentication timed out");
				return Ok(());
			}
		},
		() = shutdown.wait() => return Ok(()),
	};
	let Some(Opened {
		mut client,
		params,
		user,
		client_key,
		backend,
		home,
		slot,
		minor,
	}) = opened
	else {
		return Ok(());
	};
	let key_len = if minor >= 2 { 32 } else { 4 };
	let (pid, key) = app.cancels.register(
		key_len,
		cancel::Target {
			node: home.clone(),
			tls: app.node_tls(),
			pid: backend.pid,
			key: backend.key.clone(),
		},
	);

	let mut opening = wire::authentication_ok().encode();
	for m in &backend.opening {
		opening.extend_from_slice(&m.encode());
	}
	opening.extend_from_slice(&wire::backend_key_data(pid, &key).encode());
	opening.extend_from_slice(&backend.ready.encode());
	// The cluster's database goes through the router (Phase 1) when its catalog distributes
	// something, or when this client is pooled, whatever the catalog holds; anything else is
	// relayed as it is (Phase 0).
	let database = Startup::param(&params, "database")
		.unwrap_or(&user)
		.to_string();
	let pooled = !app.config.session_roles.contains(&user)
		&& crate::router::settings::get(&app).await.transaction_pool;
	let routed = app.catalog().filter(|c| {
		(pooled || !c.relations.is_empty())
			&& c.home().is_some()
			&& database == app.config.service.database
	});
	let relayed = async {
		wire::write_all(&mut client, &opening).await?;
		match routed {
			Some(catalog) => {
				let home = catalog.home().map(|n| n.id).expect("checked");
				Router::new(
					app.clone(),
					catalog,
					client_key,
					params,
					client,
					backend,
					slot,
					home,
					pid,
					key.clone(),
				)
				.run()
				.await
			}
			None => {
				let server = fence::Server::home(&app, home);
				relay(client, backend.stream, server, shutdown).await
			}
		}
	}
	.await;
	app.cancels.forget(pid);
	crate::router::spread::clear(pid);
	relayed
}

/// The pass-through: the client's bytes to the node as they are, the node's to the client through
/// `relay_from_node`. Whichever side closes first ends the session, and so does the router's stop.
/// Also the home pass-through's relay (`passthrough.rs`), from the startup packet on.
pub(crate) async fn relay(
	client: BoxStream,
	node: BoxStream,
	server: fence::Server,
	mut shutdown: Shutdown,
) -> Result<(), WireError> {
	let (mut client_r, mut client_w) = tokio::io::split(client);
	let (mut node_r, mut node_w) = tokio::io::split(node);
	let sent = std::sync::Mutex::new(left::Sent::default());
	let up = async {
		let mut buf = vec![0u8; 8 * 1024];
		let done = async {
			loop {
				let n = client_r.read(&mut buf).await?;
				if n == 0 {
					break;
				}
				sent.lock().expect("what was sent").client_sent(&buf[..n]);
				node_w.write_all(&buf[..n]).await?;
				node_w.flush().await?;
			}
			node_w.shutdown().await?;
			Ok::<(), WireError>(())
		}
		.await;
		if done.as_ref().is_err_and(left::left) {
			// The other direction says it: it knows whether a message is half sent.
			tokio::task::yield_now().await;
			std::future::pending::<()>().await;
		}
		done
	};
	tokio::select! {
		r = up => r,
		r = relay_from_node(&mut node_r, &mut client_w, Some((&server, &sent)), &mut shutdown) => {
			let _ = client_w.shutdown().await;
			r
		}
	}
}

/// The largest notice or error held back to be read; a bigger one (never Postgres's own) passes unread.
const MAX_HELD_NOTICE: usize = 64 * 1024;

/// Copies the node's messages to the client as they arrive, reading only their headers, except a
/// NoticeResponse or ErrorResponse, which is held until it is whole: if a notice says a commit
/// stopped waiting for its synchronous standby (`wire::unconfirmed_commit`), the `COMMIT` after it
/// would tell the client yes for a commit a failover could lose, so the client is sent FATAL 08007
/// instead and the session ends. Everything before the notice reaches the client first. One that is
/// the session's last (`wire::ends_the_session`) is passed on, and the session ends there too. One that
/// refuses a write as read-only ends it with FATAL 57P01 when `server` is fenced (`fence.rs`), and a
/// server that is not the one any more and says nothing ends it with 08006, or 08007 for a commit the
/// client had sent it (`left.rs`).
///
/// When the router stops, the client is sent FATAL 57P01 (`wire::shutting_down_message`) and the
/// session ends, at once if no frame is half relayed, or else as soon as the one in progress is
/// whole: a message cut in the middle would leave the client reading the error as frame bytes.
pub async fn relay_from_node<R: AsyncRead + Unpin, W: AsyncWrite + Unpin>(
	node: &mut R,
	client: &mut W,
	server: Option<(&fence::Server, &std::sync::Mutex<left::Sent>)>,
	shutdown: &mut Shutdown,
) -> Result<(), WireError> {
	let mut buf = vec![0u8; 64 * 1024];
	let mut out: Vec<u8> = Vec::with_capacity(buf.len());
	let mut header = [0u8; 5];
	let mut header_len = 0usize;
	// Body bytes left of the frame in progress; `held` collects it when it is a notice.
	let mut left = 0usize;
	let mut held: Option<Vec<u8>> = None;
	let mut stopping = false;
	loop {
		let n = tokio::select! {
			biased;
			() = shutdown.wait(), if !stopping => None,
			n = node.read(&mut buf) => Some(n),
		};
		let Some(n) = n else {
			if left == 0 && header_len == 0 {
				return say_goodbye(client, &mut out).await;
			}
			stopping = true;
			continue;
		};
		let mut n = match n.map_err(WireError::Io) {
			Ok(n) => n,
			Err(e) if left::left(&e) => {
				let committing = server
					.is_some_and(|(_, sent)| sent.lock().expect("what was sent").committing());
				tracing::warn!(
					committing,
					"a session's server was replaced and does not answer; ending the session"
				);
				if left == 0 && header_len == 0 {
					client
						.write_all(&left::ended_message(committing).encode())
						.await?;
					client.flush().await?;
				}
				return Ok(());
			}
			Err(e) => return Err(e),
		};
		if n == 0 {
			client.write_all(&out).await?;
			client.flush().await?;
			return Ok(());
		}
		let mut i = 0;
		while i < n {
			if left == 0 {
				let take = (5 - header_len).min(n - i);
				header[header_len..header_len + take].copy_from_slice(&buf[i..i + take]);
				header_len += take;
				i += take;
				if header_len < 5 {
					continue;
				}
				header_len = 0;
				let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
				if len < 4 {
					return Err(WireError::Protocol(format!(
						"a node sent a message of length {len}"
					)));
				}
				left = len - 4;
				if header[0] == b'Z'
					&& let Some((_, sent)) = server
				{
					sent.lock().expect("what was sent").answered();
				}
				if matches!(header[0], b'N' | b'E') && left <= MAX_HELD_NOTICE {
					let mut h = Vec::with_capacity(len + 1);
					h.extend_from_slice(&header);
					held = Some(h);
				} else {
					out.extend_from_slice(&header);
				}
			} else {
				let take = left.min(n - i);
				match &mut held {
					Some(h) => h.extend_from_slice(&buf[i..i + take]),
					None => out.extend_from_slice(&buf[i..i + take]),
				}
				left -= take;
				i += take;
			}
			if left == 0
				&& header_len == 0
				&& let Some(h) = held.take()
			{
				let m = Message::new(h[0], h[5..].to_vec());
				let unconfirmed = wire::unconfirmed_commit(&m);
				let mut fenced = false;
				if let Some((server, _)) = server
					&& fence::refused_as_read_only(&m)
				{
					// The answers before it need not wait for the question.
					client.write_all(&out).await?;
					client.flush().await?;
					out.clear();
					let mut ahead = buf[i..n].to_vec();
					fenced = server.ends(fence::ended(node, &mut ahead)).await;
					// What it said meanwhile is the rest of this read.
					(i, n) = (0, ahead.len());
					ahead.resize(n.max(buf.len()), 0);
					buf = ahead;
				}
				if fenced {
					tracing::info!("a write met the fence of a planned switch; ending the session");
					out.extend_from_slice(&fence::ended_message().encode());
				} else if unconfirmed {
					tracing::warn!(
						"a commit's wait for its standby was cancelled; ending the session"
					);
					out.extend_from_slice(&wire::unconfirmed_commit_message().encode());
				} else {
					out.extend_from_slice(&h);
				}
				if fenced || unconfirmed || wire::ends_the_session(&m) {
					client.write_all(&out).await?;
					client.flush().await?;
					return Ok(());
				}
			}
			// The rest of this read is not sent: the session ends here.
			if stopping && left == 0 && header_len == 0 {
				return say_goodbye(client, &mut out).await;
			}
		}
		client.write_all(&out).await?;
		client.flush().await?;
		out.clear();
	}
}

/// What is relayed so far, then FATAL 57P01, and the session ends.
async fn say_goodbye<W: AsyncWrite + Unpin>(
	client: &mut W,
	out: &mut Vec<u8>,
) -> Result<(), WireError> {
	out.extend_from_slice(&wire::shutting_down_message().encode());
	client.write_all(out).await?;
	client.flush().await?;
	Ok(())
}

/// A role that may log in but was never granted CONNECT on the database is refused by the node
/// with 42501 "permission denied for database". Postgres says no more than that, and the fix is
/// one statement its owner runs, so the client is told which. Any other refusal passes as it is.
fn missing_connect_hint(m: Message, role: &str) -> Message {
	let fields = wire::parse_error_fields(&m.body);
	let field = |f: u8| {
		fields
			.iter()
			.find(|(k, _)| *k == f)
			.map(|(_, v)| v.as_str())
	};
	let database = field(b'M')
		.and_then(|m| m.strip_prefix("permission denied for database \""))
		.and_then(|d| d.strip_suffix('"'));
	match (field(b'C'), database) {
		(Some("42501"), Some(database)) => {
			let hint = format!(
				"Grant it as the database's owner: grant connect on database {} to {};",
				crate::catalog::quote_ident(database),
				crate::catalog::quote_ident(role)
			);
			wire::add_hint(m, &hint)
		}
		_ => m,
	}
}

/// What a client is told when its role's verifier cannot be read. A home node out of reach is
/// almost always a moment: it is restarting, failing over, or moving to another size (a resize is a
/// failover). The SQLSTATE stays Postgres's own, which drivers and pools act on by exact code: 57P03
/// is what Postgres answers while it cannot serve yet, and HikariCP, Npgsql and poolers take it as
/// "connect again". A query the home node refused is ours to fix, so it stays a plain 08006. Each
/// carries its Lepis code as the detail (`wire::lepis_code`), which tools match on instead of the
/// message.
fn verifier_refusal(e: &crate::auth::VerifierError) -> ErrorFields {
	match e {
		crate::auth::VerifierError::Unreachable(_) => ErrorFields::fatal(
			"57P03",
			"the database cannot be reached right now: it may be restarting or scaling",
		)
		.with_detail(wire::lepis_code::HOME_UNREACHABLE)
		.with_hint("Try again in a minute."),
		crate::auth::VerifierError::Refused(_) => {
			ErrorFields::fatal("08006", "Lepis cannot read roles from the home node")
				.with_detail(wire::lepis_code::ROLE_LOOKUP_REFUSED)
		}
	}
}

async fn accept(
	acceptor: &TlsAcceptor,
	stream: BoxStream,
) -> Result<tokio_rustls::server::TlsStream<BoxStream>, WireError> {
	Ok(acceptor.accept(stream).await?)
}

pub(crate) async fn refuse(client: &mut BoxStream, fields: ErrorFields) -> Result<(), WireError> {
	wire::write_all(client, &fields.message().encode()).await
}

/// The SCRAM exchange with the client. The outer Result is the connection; the inner one is
/// the verdict, as the error to send. `binding` is this connection's `tls-server-end-point`
/// data when SCRAM-SHA-256-PLUS can be offered.
async fn authenticate(
	app: &App,
	client: &mut BoxStream,
	user: &str,
	binding: Option<&[u8]>,
) -> Result<Result<ClientSecret, ErrorFields>, WireError> {
	let failed = || {
		ErrorFields::fatal(
			"28P01",
			format!("password authentication failed for user \"{user}\""),
		)
	};
	let (verifier, real) = match app.verifiers.verifier(user).await {
		Ok(v) => v,
		Err(e) => {
			tracing::error!("{e}");
			return Ok(Err(verifier_refusal(&e)));
		}
	};
	// PLUS first, as Postgres lists them: libpq takes the first it can use.
	let mechanisms: &[&str] = match binding {
		Some(_) => &[scram::MECHANISM_PLUS, scram::MECHANISM],
		None => &[scram::MECHANISM],
	};
	wire::write_all(client, &wire::authentication_sasl(mechanisms).encode()).await?;

	let m = read_password_message(client).await?;
	let (mechanism, data) = wire::parse_sasl_initial(&m.body)?;
	let chosen = match (mechanism.as_str(), binding) {
		(scram::MECHANISM_PLUS, Some(b)) => Binding::Chosen(b),
		(scram::MECHANISM, Some(_)) => Binding::Declined,
		(scram::MECHANISM, None) => Binding::NotOffered,
		_ => {
			return Ok(Err(ErrorFields::fatal(
				"28000",
				format!("SASL mechanism {mechanism} is not offered"),
			)));
		}
	};
	let (exchange, server_first) = match ServerExchange::start(verifier.clone(), &data, chosen) {
		Ok(x) => x,
		Err(e) => return Ok(Err(ErrorFields::fatal("28000", e.0))),
	};
	wire::write_all(
		client,
		&wire::authentication_sasl_continue(server_first.as_bytes()).encode(),
	)
	.await?;

	let m = read_password_message(client).await?;
	match exchange.finish(&m.body) {
		Ok((server_final, client_key)) if real => {
			wire::write_all(
				client,
				&wire::authentication_sasl_final(server_final.as_bytes()).encode(),
			)
			.await?;
			Ok(Ok(ClientSecret {
				client_key,
				verifier,
			}))
		}
		// Said as it is: the binding is checked before the proof and depends only on the
		// certificate, so naming it reveals nothing about the role, and a client being relayed
		// should be told so rather than that its password is wrong. Postgres's code too.
		Err(e) if e.0 == scram::BINDING_CHECK_FAILED => {
			tracing::warn!(%user, "SCRAM channel binding check failed");
			Ok(Err(ErrorFields::fatal("08P01", e.0)))
		}
		_ => {
			app.verifiers.forget(user);
			tracing::info!(%user, "authentication failed");
			Ok(Err(failed()))
		}
	}
}

async fn read_password_message(client: &mut BoxStream) -> Result<Message, WireError> {
	let m = wire::read_message(client, MAX_SETUP_MESSAGE_LEN).await?;
	if m.tag != b'p' {
		return Err(WireError::Protocol(format!(
			"expected a password message, got '{}'",
			char::from(m.tag)
		)));
	}
	Ok(m)
}

#[cfg(test)]
mod tests {
	use std::collections::HashMap;

	use tokio::io::{AsyncReadExt, AsyncWriteExt};
	use tokio::net::{TcpListener, TcpStream};

	use super::*;
	use crate::config::Config;

	/// A node that answers a few bytes at a time.
	struct Trickle(Vec<u8>, usize);

	impl AsyncRead for Trickle {
		fn poll_read(
			mut self: std::pin::Pin<&mut Self>,
			_: &mut std::task::Context<'_>,
			buf: &mut tokio::io::ReadBuf<'_>,
		) -> std::task::Poll<std::io::Result<()>> {
			let step = self.1;
			let n = step.min(self.0.len()).min(buf.remaining());
			let chunk: Vec<u8> = self.0.drain(..n).collect();
			buf.put_slice(&chunk);
			std::task::Poll::Ready(Ok(()))
		}
	}

	fn notice(message: &str) -> Message {
		let body = wire::Body::new()
			.byte(b'S')
			.cstr("WARNING")
			.byte(b'C')
			.cstr("01000")
			.byte(b'M')
			.cstr(message)
			.byte(0);
		body.message(b'N')
	}

	async fn relayed(bytes: &[u8], step: usize) -> Vec<u8> {
		let mut node = Trickle(bytes.to_vec(), step);
		let mut client = Vec::new();
		relay_from_node(&mut node, &mut client, None, &mut Shutdown::never())
			.await
			.unwrap();
		client
	}

	/// Reads exactly `n` bytes, or fails the test after a while.
	async fn read_n<R: AsyncRead + Unpin>(r: &mut R, n: usize) -> Vec<u8> {
		let mut got = vec![0u8; n];
		tokio::time::timeout(Duration::from_secs(5), r.read_exact(&mut got))
			.await
			.expect("in time")
			.unwrap();
		got
	}

	#[tokio::test]
	async fn a_stop_mid_frame_is_said_after_the_whole_frame_and_nothing_after_it() {
		let (mut node_w, mut node_r) = tokio::io::duplex(1 << 20);
		let (mut client_r, mut client_w) = tokio::io::duplex(1 << 20);
		let (stop, mut shutdown) = Shutdown::pulled_by_hand();
		let relay = tokio::spawn(async move {
			relay_from_node(&mut node_r, &mut client_w, None, &mut shutdown).await
		});
		let first = Message::new(b'C', b"SELECT 1\0".to_vec()).encode();
		let row = Message::new(b'D', vec![7; 1000]).encode();
		let ready = Message::new(b'Z', vec![b'I']).encode();
		// A whole message and the first part of the next one, read through by the relay...
		let mut sent = first.clone();
		sent.extend_from_slice(&row[..300]);
		node_w.write_all(&sent).await.unwrap();
		assert_eq!(read_n(&mut client_r, sent.len()).await, sent);
		// ...then the stop, in the middle of that frame. Its rest arrives with one more message.
		stop.send_replace(true);
		tokio::task::yield_now().await;
		let mut rest = row[300..].to_vec();
		rest.extend_from_slice(&ready);
		node_w.write_all(&rest).await.unwrap();
		relay.await.unwrap().unwrap();
		drop(node_w);
		let mut after = Vec::new();
		client_r.read_to_end(&mut after).await.unwrap();
		let mut want = row[300..].to_vec();
		want.extend_from_slice(&wire::shutting_down_message().encode());
		assert_eq!(
			after, want,
			"the frame is finished, then 57P01, and the Z is not sent"
		);
		let fields = wire::parse_error_fields(&after[row.len() - 300 + 5..]);
		assert!(fields.contains(&(b'S', "FATAL".to_string())), "{fields:?}");
		assert!(fields.contains(&(b'C', "57P01".to_string())), "{fields:?}");
	}

	#[tokio::test]
	async fn an_idle_relayed_session_is_told_57p01_when_the_router_stops() {
		let (client, mut client_end) = tokio::io::duplex(1 << 16);
		let (node, mut node_end) = tokio::io::duplex(1 << 16);
		let (stop, shutdown) = Shutdown::pulled_by_hand();
		let relay = {
			let home = crate::live::fake::Home::new().await;
			let app = crate::live::fake::router(&[&home], 10_000);
			let server = fence::Server::home(&app, app.config.home());
			tokio::spawn(relay(Box::new(client), Box::new(node), server, shutdown))
		};
		// Idle: a query answered whole, then nothing.
		let answer = Message::new(b'Z', vec![b'I']).encode();
		node_end.write_all(&answer).await.unwrap();
		assert_eq!(read_n(&mut client_end, answer.len()).await, answer);
		stop.send_replace(true);
		tokio::time::timeout(Duration::from_secs(5), relay)
			.await
			.expect("the session ends at once")
			.unwrap()
			.unwrap();
		let mut after = Vec::new();
		client_end.read_to_end(&mut after).await.unwrap();
		assert_eq!(after, wire::shutting_down_message().encode());
	}

	#[test]
	fn a_missing_connect_grant_is_answered_with_the_statement_that_fixes_it() {
		let refusal = |code: &str, message: &str| {
			wire::Body::new()
				.byte(b'S')
				.cstr("FATAL")
				.byte(b'C')
				.cstr(code)
				.byte(b'M')
				.cstr(message)
				.byte(b'D')
				.cstr("User does not have CONNECT privilege.")
				.byte(0)
				.message(b'E')
		};
		let m = missing_connect_hint(
			refusal("42501", "permission denied for database \"app\""),
			"app_user",
		);
		let fields = wire::parse_error_fields(&m.body);
		assert_eq!(
			fields,
			vec![
				(b'S', "FATAL".to_string()),
				(b'C', "42501".to_string()),
				(b'M', "permission denied for database \"app\"".to_string()),
				(b'D', "User does not have CONNECT privilege.".to_string()),
				(
					b'H',
					"Grant it as the database's owner: grant connect on database \"app\" to \"app_user\";"
						.to_string()
				),
			]
		);
		// Any other refusal, even with the same code, passes as it is.
		for other in [
			refusal("42501", "permission denied for table t"),
			refusal("28P01", "permission denied for database \"app\""),
		] {
			assert_eq!(missing_connect_hint(other.clone(), "u"), other);
		}
	}

	#[test]
	fn a_home_out_of_reach_is_a_moment_and_a_refused_query_is_not() {
		use crate::auth::VerifierError;
		// bamboo's resize, 2026-12-09: logins in the failover's minute read "cannot read roles".
		let away = verifier_refusal(&VerifierError::Unreachable(
			"service login: lookup failed".into(),
		));
		assert_eq!(away.code, "57P03");
		assert_eq!(
			away.message,
			"the database cannot be reached right now: it may be restarting or scaling"
		);
		assert_eq!(away.detail.as_deref(), Some("LEPIS-HOME-UNREACHABLE"));
		assert_eq!(away.hint.as_deref(), Some("Try again in a minute."));
		// The internal reason stays in the router's log, never in the client's message.
		assert!(!away.message.contains("lookup"));
		let refused = verifier_refusal(&VerifierError::Refused("the verifier query failed".into()));
		assert_eq!(refused.code, "08006");
		assert_eq!(refused.detail.as_deref(), Some("LEPIS-ROLE-LOOKUP-REFUSED"));
		assert_eq!(refused.hint, None);
	}

	#[tokio::test]
	async fn the_relay_passes_every_message_as_it_is_however_it_arrives() {
		let mut stream = Vec::new();
		for m in [
			Message::new(b'T', vec![0, 0]),
			Message::new(b'D', vec![7; 200_000]),
			notice("an ordinary warning"),
			Message::new(b'N', vec![b'x'; MAX_HELD_NOTICE + 10]),
			Message::new(b'C', b"INSERT 0 1\0".to_vec()),
			Message::new(b'Z', vec![b'I']),
		] {
			stream.extend_from_slice(&m.encode());
		}
		for step in [1, 2, 3, 5, 7, 4096, 1 << 20] {
			assert_eq!(relayed(&stream, step).await, stream, "step {step}");
		}
	}

	#[tokio::test]
	async fn the_relay_ends_the_session_before_a_commit_its_standby_did_not_confirm() {
		let mut before = Vec::new();
		for m in [
			Message::new(b'D', vec![1; 10]),
			notice("an ordinary warning"),
		] {
			before.extend_from_slice(&m.encode());
		}
		let mut stream = before.clone();
		stream.extend_from_slice(
			&notice("canceling wait for synchronous replication due to user request").encode(),
		);
		stream.extend_from_slice(&Message::new(b'C', b"COMMIT\0".to_vec()).encode());
		stream.extend_from_slice(&Message::new(b'Z', vec![b'I']).encode());
		let mut want = before;
		want.extend_from_slice(&wire::unconfirmed_commit_message().encode());
		for step in [1, 3, 64, 1 << 20] {
			assert_eq!(relayed(&stream, step).await, want, "step {step}");
		}
	}

	#[tokio::test]
	async fn the_relay_ends_the_session_when_the_node_says_it_is_over_and_stays_open() {
		// A session with a temp table ended by a fence: Postgres says so, and its process is then held
		// up on the way out, with the connection open.
		let fatal = ErrorFields::fatal(
			"57P01",
			"terminating connection due to administrator command",
		)
		.message();
		let waited = notice(
			"canceling the wait for synchronous replication and terminating connection due to administrator command",
		);
		for (last, told) in [
			(fatal.clone(), fatal),
			(waited, wire::unconfirmed_commit_message()),
		] {
			let mut before = notice("an ordinary warning").encode();
			before.extend_from_slice(
				&ErrorFields::error("42P01", "an ordinary error")
					.message()
					.encode(),
			);
			before.extend_from_slice(&Message::new(b'Z', vec![b'I']).encode());
			let said = [before.clone(), last.encode()].concat();
			let want = [before, told.encode()].concat();
			let (mut node_w, mut node_r) = tokio::io::duplex(1 << 20);
			node_w.write_all(&said).await.unwrap();
			let mut client = Vec::new();
			tokio::time::timeout(
				Duration::from_secs(3),
				relay_from_node(&mut node_r, &mut client, None, &mut Shutdown::never()),
			)
			.await
			.expect("the relay waits for a node that is done")
			.unwrap();
			assert_eq!(client, want);
		}
	}

	#[tokio::test]
	async fn a_client_that_never_logs_in_is_let_go() {
		let config: HashMap<String, String> = [
			("LEPIS_HOME", "127.0.0.1:1"),
			("LEPIS_HOME_SSLMODE", "disable"),
			("LEPIS_SERVICE_USER", "lepis"),
			("LEPIS_SERVICE_PASSWORD", "x"),
		]
		.into_iter()
		.map(|(k, v)| (k.to_string(), v.to_string()))
		.collect();
		let app = App::new(Config::from_map(&config).expect("config")).expect("app");
		let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
		let address = listener.local_addr().unwrap();
		let server = tokio::spawn(async move {
			let (tcp, _) = listener.accept().await.unwrap();
			run_with_timeout(app, tcp, Duration::from_millis(200)).await;
		});
		let mut c = TcpStream::connect(address).await.unwrap();
		// The first bytes of a startup packet, then nothing.
		c.write_all(&[0, 0, 0, 40]).await.unwrap();
		let mut buf = [0u8; 16];
		let n = tokio::time::timeout(Duration::from_secs(5), c.read(&mut buf))
			.await
			.expect("the connection is closed when the time is up")
			.unwrap_or(0);
		assert_eq!(n, 0, "nothing is said, the connection is closed");
		server.await.unwrap();
	}
}
