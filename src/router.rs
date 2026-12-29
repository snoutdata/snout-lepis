//! The session engine: one client, any number of nodes.
//!
//! The client speaks to Lepis as if it were one Postgres. Lepis reads each batch of messages (up
//! to a Sync, a Flush, or one simple Query), decides where it goes (route.rs), and relays the
//! answers back in order. The rules that keep that indistinguishable from one Postgres:
//!
//! - **One node per batch; a transaction takes in nodes as it goes.** A transaction starts on the
//!   first node it touches; a statement for another node opens the same transaction there (its
//!   BEGIN and SET LOCALs replayed), and COMMIT of a transaction on several nodes is two-phase
//!   (twopc.rs). SERIALIZABLE and savepoints do not cross nodes and are refused. A batch whose
//!   statements disagree is refused before anything is sent.
//! - **Statements for several nodes are answered by Lepis.** A read is scattered and merged
//!   (scatter.rs, merge.rs); an UPDATE or DELETE runs on every node that holds rows, an INSERT
//!   sends each row to its owner, a reference-table write and a schema change run on every
//!   node, all committed together; a schema change no transaction may hold runs node by node as
//!   a job (ddl.rs); a role statement runs on home and is then copied (roles.rs).
//! - **BEGIN is lazy.** A batch that only opens a transaction is answered by Lepis; the BEGIN is
//!   sent with the first statement that names a node.
//! - **Session state is replayed.** A session-level SET reaches every node the session uses,
//!   in order, before that node runs anything else; one undone by ROLLBACK is dropped.
//! - **Prepared statements follow the batch.** A statement prepared on one node is parsed again,
//!   silently, on any other node a later Bind sends it to.
//! - **Answers come back in the order the client asked.** Batches for the same node are
//!   pipelined; a batch for a different node waits until the earlier ones have finished.
//! - **The catalog is the one of the transaction's start.** Between transactions a session takes
//!   the router's newest catalog (a split or a move bumped the epoch), so no statement is routed
//!   by an epoch older than its transaction. Inside one it keeps its node; a statement the new
//!   catalog sends elsewhere fails with `40001` (retry the transaction), as the cutover's own
//!   abort of in-flight transactions does.
//! - **A refusal looks like any other error.** Outside a transaction Lepis answers with the
//!   ErrorResponse itself; inside one, the transaction's node raises it, so the node's
//!   transaction is aborted exactly as the client is told it is.

use std::collections::{HashMap, VecDeque};
use std::sync::Arc;

use tokio::io::AsyncWriteExt;

use crate::analyze::{self, Savepoint};
use crate::backend::{self, Backend, BackendError, BoxStream};
use crate::catalog::{Catalog, Node, NodeId};
use crate::chunk;
use crate::config::{CatalogMode, NodeAddress};
use crate::ddl::{self, DdlPlan};
use crate::frame::FrameReader;
use crate::merge::{self, Gathered, MergeError, RankRequest, Ranks, Row};
use crate::pieces;
use crate::replica;
use crate::roles::{self, RoleChange};
use crate::route::{self, AnalyzeError, ParamValue, Route, SessionVerb, Statement, TxVerb};
use crate::scatter;
use crate::scram::{ClientCredential, ClientSecret};
use crate::server::App;
use crate::twopc;
use crate::wire::{self, Body, ErrorFields, Message, WireError};

mod again;
mod askers;
mod block;
mod ended;
mod join_exec;
mod known;
mod pipeline;
mod session;

pub use askers::Askers;
use block::Block;
use ended::EndedBy;
use pipeline::Turned;

/// `"schema"."table"`.
fn qualified_name(r: &crate::catalog::RelationName) -> String {
	format!(
		"{}.{}",
		crate::catalog::quote_ident(&r.schema),
		crate::catalog::quote_ident(&r.table)
	)
}

/// SQLSTATE `cannot_connect_now`: the router's catalog is too old to route by (`plan_once`).
const CATALOG_STALE: &str = "57P03";

/// SQLSTATE `object_not_in_prerequisite_state`: a copy's router was not given the node a
/// statement needs (`unreachable`).
const NOT_GIVEN: &str = "55000";

/// A connection, read through its frame buffer and written through `get_mut`. Not split: the
/// router reads and writes each one from its own task, never both at once, so the lock a split
/// takes on every read and write would buy nothing.
type Reader = FrameReader<BoxStream>;

/// One node's session for this client.
struct Conn {
	reader: Reader,
	/// The node's own process id and cancel key for this session.
	pid: i32,
	key: Vec<u8>,
	/// Statement name → the generation of the Parse this node holds.
	prepared: HashMap<String, u64>,
	/// How many of the session's SETs this node has run, of the list `sets_list` names.
	sets_applied: usize,
	/// Which of the session's lists that is (`Router::sets_list`): of an older one it has run none.
	sets_list: u64,
	/// Statements closed by the client that this node still holds.
	closes_owed: Vec<String>,
	/// How many of the open transaction's SETs this node has run.
	tx_applied: usize,
	/// Its node's slot, given back when this closes (`gate.rs`). None outside transaction mode.
	slot: Option<crate::gate::Slot>,
	/// Since when this client has had it (`TURN`).
	since: tokio::time::Instant,
}

impl Conn {
	/// This client's from now on.
	fn taken(mut self) -> Conn {
		self.since = tokio::time::Instant::now();
		self
	}
}

/// A statement the client prepared (Parse), kept so it can be parsed again on another node.
struct Prepared {
	generation: u64,
	body: Vec<u8>,
	sql: String,
	/// The parameter types its Parse declared (0: unspecified).
	types: Vec<u32>,
}

/// Which of a node's answers reach the client.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Owner {
	/// The client's batch: everything, less the swallowed completions.
	Client,
	/// A refusal raised on the transaction's node: only the error and what follows it, so the
	/// client sees what Postgres would have shown had its first message failed.
	ErrorOnly,
}

/// A Sync (or simple Query) sent to a node whose ReadyForQuery has not come back.
struct InFlight {
	node: NodeId,
	owner: Owner,
	/// ParseComplete / CloseComplete answers to drop, in the order they will arrive.
	swallow: VecDeque<bool>,
	/// The batch ROLLed BACK (for the SET bookkeeping).
	rolls_back: bool,
	/// The transaction it leaves open after the end of the one before it.
	next: Option<Block>,
	/// The SETs of the batch, outside a transaction: they stand if it did not fail.
	noted: Option<session::Noted>,
	failed: bool,
	/// How many statements of it were completed. One that failed before the first did nothing at all.
	completed: usize,
	/// What it set and ended in one, instead of `noted`.
	set_and_ended: Option<session::InOneBatch>,
	/// A read sent to a replica: its answers are held back until its ReadyForQuery, so one the
	/// replica refuses as a write (25006) is run again on the primary unseen (replica.rs).
	retry: Option<Retry>,
	/// A statement in a transaction of its own: its answers are held back until its
	/// ReadyForQuery, so one a chunk or range move refused (the 40001 of `moved_refusal`) runs
	/// again where the rows are now, unseen, instead of the client being told to retry.
	replan: Option<Replan>,
	/// When it was sent, for the node's timings (timing.rs).
	sent: std::time::Instant,
}

/// A statement that may run again after a move refused it (`InFlight::replan`).
struct Replan {
	batch: Vec<Message>,
	/// The answers so far, for the client once the node has answered the whole batch.
	held: Vec<u8>,
	/// A move refused it.
	moved: bool,
	/// How often it has run again already.
	tries: u8,
}

/// How often a statement a move refused runs again before the client is told to retry: a move's
/// cutover refuses a statement once; a second refusal is a second move (or a router behind).
const REPLAN_TRIES: u8 = 3;

/// How long a statement a move refused waits for the router to load the catalog the move wrote
/// before it runs again: a cutover waits for every router's ack for at most `ack_timeout_ms`
/// (2 s by default).
const REPLAN_WAIT: std::time::Duration = std::time::Duration::from_secs(2);

/// A replica read's way back to its node.
struct Retry {
	primary: NodeId,
	batch: Vec<Message>,
	/// The answers so far, for the client once the replica has answered the whole batch.
	held: Vec<u8>,
	/// The replica refused it as a write.
	refused: bool,
}

/// How much of a replica read's answer is held back before it goes to the client as it comes
/// (and can no longer be run again on the primary).
const HOLD_AT: usize = 1 << 20;

pub struct Router {
	app: Arc<App>,
	catalog: Arc<Catalog>,
	secret: ClientSecret,
	startup: Vec<(String, String)>,
	client_r: Reader,
	/// The client's own connection failed or closed: nothing more can be said to it.
	client_gone: bool,
	/// What the client is told when the session ends with an error, instead of "a node was lost".
	end_with: Option<Message>,
	/// The router's stop, watched wherever the session waits for its next event.
	shutdown: crate::server::Shutdown,
	out: Vec<u8>,
	conns: HashMap<NodeId, Conn>,
	/// The node the open transaction is on.
	pinned: Option<NodeId>,
	/// A BEGIN the client sent that no node has seen yet.
	unbound_begin: Option<String>,
	/// Lepis told the client that its open transaction failed, and no server knows it (`fails_here`).
	failed_here: bool,
	tx_status: u8,
	/// A COMMIT was sent and is not answered.
	committing: bool,
	statements: HashMap<String, Prepared>,
	/// One of them may take long to read (`takes_long`): the session had such a text.
	long_prepared: bool,
	generation: u64,
	portals: HashMap<String, NodeId>,
	sets: Vec<String>,
	pending_sets: Vec<String>,
	/// The open transaction's savepoints, each with how many of `pending_sets` were before it.
	saves: Vec<(String, usize)>,
	/// Counts the times `sets` was shortened (`shorten_sets`): a node session kept in the pool meanwhile
	/// counts its place in the list it knew.
	sets_list: u64,
	/// How many entries `sets` had when it was last shortened.
	sets_stood: usize,
	/// Where in `sets` the batch being sent noted its own (`InFlight::noted`).
	noted: Option<session::Noted>,
	/// The same of one that ends a transaction as well (`InFlight::set_and_ended`).
	in_one_batch: Option<session::InOneBatch>,
	search_path: Vec<String>,
	/// What was understood of the statements it runs, and of all sessions' (known.rs).
	known: std::cell::RefCell<known::Known>,
	/// Each node address's TLS client configuration, built once (cancel targets need it).
	tls: std::cell::RefCell<HashMap<String, Option<Arc<rustls::ClientConfig>>>>,
	search_path_dirty: bool,
	/// The first of `queued` waits until nothing is under way (`Plan::Later`).
	put_back: bool,
	/// The first of `queued` was put back before any of it stood (`again.rs`).
	turned: again::Turned,
	inflight: VecDeque<InFlight>,
	/// Complete batches waiting for their turn.
	queued: VecDeque<Vec<Message>>,
	/// The batch being collected.
	batch: Vec<Message>,
	/// After an error the client is told about, discard until its Sync (protocol rule).
	skip_until_sync: bool,
	/// The batch on its way, when its ReadyForQuery is not the client's (pipeline.rs).
	flushing: Option<pipeline::Flushing>,
	/// The transaction block open is Lepis's own, made for a client that flushed before its Sync
	/// (pipeline.rs).
	own_block: bool,
	/// Bytes of COPY rows waiting in `queued` for a node's go-ahead (pipeline.rs).
	held: usize,
	/// A COPY FROM STDIN is running on this node.
	copy_in: Option<NodeId>,
	/// A COPY Lepis is splitting across nodes.
	copy_split: Option<CopySplit>,
	/// What is waiting in `out` must reach the client before Lepis waits again.
	flush_due: bool,
	cancel_pid: i32,
	/// The client's cancel key (Lepis's own), for `spread`.
	cancel_key: Vec<u8>,
	/// The node a cancel from the client currently reaches.
	cancel_node: NodeId,
	/// Array types of types the home node was asked about (ranking, merge.rs).
	array_types: HashMap<u32, u32>,
	/// Whether user types have collations, as the home node said (scatter.rs).
	collatable: HashMap<u32, bool>,
	/// The catalog moved while the open transaction ran.
	moved_in_tx: bool,
	/// How often the statement on its way has run again after a move refused it (`Replan`).
	replan_tries: u8,
	/// The nodes the open transaction runs on, in the order it reached them.
	participants: Vec<NodeId>,
	/// The open transaction's BEGIN, as the client wrote it (replayed on each node it joins).
	tx_begin: Option<String>,
	/// The open transaction's SETs and SET LOCALs, replayed on each node it joins.
	tx_replay: Vec<String>,
	/// The open transaction used a savepoint.
	tx_savepoint: bool,
	coordinator: Option<Arc<twopc::Coordinator>>,
	/// Index → its table, as the home node said (ddl.rs `NeedIndexOwners`).
	index_owners: HashMap<crate::catalog::RelationName, crate::catalog::RelationName>,
	/// Role statements sent to the home node and not yet copied to the others.
	roles_owed: Vec<RoleChange>,
	/// The role the client logged in as (the pool's key).
	role: String,
	settings: Arc<Settings>,
	settings_read: std::time::Instant,
	/// The catalog's home node (looked up once per catalog).
	home_id: NodeId,
	/// Node sessions set aside between transactions (transaction pooling), and when they go to
	/// the pool.
	parked: Vec<(NodeId, Conn)>,
	parked_until: Option<tokio::time::Instant>,
	/// They are kept for the rest of a turn, though others wait.
	in_turn: bool,
	/// The catalog this session's connections were opened by, when it has taken a newer one since and has not looked
	/// through them (`close_left_behind`).
	opened_by: Option<Arc<Catalog>>,
	/// The JWT claim the transaction (or session) is routed by.
	claim: Option<Claim>,
	/// What the plan just made notes of the claim and of roles, once its batch goes out (`note_planned`): a batch can
	/// be planned more than once, and one behind an error never runs.
	claim_due: Option<Claim>,
	roles_due: Vec<RoleChange>,
	/// The session sent something that may write: its reads stay on the primaries from now on,
	/// so it reads what it wrote (replica.rs).
	wrote: bool,
	/// The planned batch's messages that name chunk tables, with their new text (`plan_once`):
	/// a Query's whole string, a Bind's statement. Taken by the next `forward`.
	rewrites_due: Vec<(usize, String)>,
	/// The batch being forwarded's Bind rewrites, by message index.
	bind_rewrites: HashMap<usize, String>,
	/// A prepared statement → the per-chunk statements made from it on the nodes (`forward`).
	derived: HashMap<String, Vec<String>>,
	/// A join (join.rs) is running its rewritten read: what it plans is not joined again.
	in_join: bool,
}

impl Router {
	#[allow(clippy::too_many_arguments)]
	pub fn new(
		app: Arc<App>,
		catalog: Arc<Catalog>,
		secret: ClientSecret,
		startup: Vec<(String, String)>,
		client: BoxStream,
		home: Backend,
		slot: Option<crate::gate::Slot>,
		home_id: NodeId,
		cancel_pid: i32,
		cancel_key: Vec<u8>,
	) -> Router {
		let role = startup
			.iter()
			.find(|(k, _)| k == "user")
			.map(|(_, v)| v.clone())
			.unwrap_or_default();
		let shutdown = app.shutdown();
		let mut conns = HashMap::new();
		conns.insert(
			home_id,
			Conn {
				reader: FrameReader::of_server(home.stream),
				pid: home.pid,
				key: home.key,
				prepared: HashMap::new(),
				sets_applied: 0,
				sets_list: 0,
				closes_owed: Vec::new(),
				tx_applied: 0,
				slot,
				since: tokio::time::Instant::now(),
			},
		);
		Router {
			app,
			catalog,
			secret,
			startup,
			client_r: FrameReader::new(client),
			client_gone: false,
			end_with: None,
			shutdown,
			out: Vec::new(),
			conns,
			pinned: None,
			unbound_begin: None,
			failed_here: false,
			tx_status: b'I',
			committing: false,
			statements: HashMap::new(),
			long_prepared: false,
			generation: 0,
			portals: HashMap::new(),
			sets: Vec::new(),
			pending_sets: Vec::new(),
			saves: Vec::new(),
			sets_list: 0,
			sets_stood: 0,
			noted: None,
			in_one_batch: None,
			search_path: vec!["public".into()],
			known: Default::default(),
			tls: Default::default(),
			search_path_dirty: true,
			put_back: false,
			turned: Default::default(),
			inflight: VecDeque::new(),
			queued: VecDeque::new(),
			batch: Vec::new(),
			skip_until_sync: false,
			flushing: None,
			own_block: false,
			held: 0,
			copy_in: None,
			copy_split: None,
			flush_due: false,
			cancel_pid,
			cancel_key,
			cancel_node: home_id,
			array_types: HashMap::new(),
			collatable: HashMap::new(),
			moved_in_tx: false,
			replan_tries: 0,
			participants: Vec::new(),
			tx_begin: None,
			tx_replay: Vec::new(),
			tx_savepoint: false,
			coordinator: None,
			index_owners: HashMap::new(),
			roles_owed: Vec::new(),
			role,
			settings: Arc::new(Settings::default()),
			home_id,
			parked: Vec::new(),
			parked_until: None,
			in_turn: false,
			opened_by: None,
			claim: None,
			claim_due: None,
			roles_due: Vec::new(),
			wrote: false,
			rewrites_due: Vec::new(),
			bind_rewrites: HashMap::new(),
			derived: HashMap::new(),
			in_join: false,
			settings_read: std::time::Instant::now()
				.checked_sub(settings::FRESH * 2)
				.unwrap_or_else(std::time::Instant::now),
		}
	}

	fn home(&self) -> NodeId {
		self.home_id
	}

	/// Runs until the client leaves.
	/// Serves the client until it leaves. A session that ends for any reason but the client's own
	/// (a node's connection broke or could not be opened) tells the client so before it closes, as
	/// a FATAL `08006` naming the node and what was lost, the way Postgres says FATAL before it
	/// drops a session, instead of closing the socket without a word (which a driver reports as
	/// "connection terminated unexpectedly"; found by the node-failure drill, 2026-10-15).
	pub async fn run(mut self) -> Result<(), WireError> {
		let result = self.relay().await;
		if let Err(e) = &result
			&& !self.client_gone
		{
			let committing = self.committing && !self.inflight.is_empty();
			let fatal = (self.end_with.take()).unwrap_or_else(|| match crate::left::left(e) {
				true => crate::left::ended_message(committing),
				false => node_lost_message(e),
			});
			let _ = self.flush_client().await;
			let client = self.client_r.get_mut();
			let _ = client.write_all(&fatal.encode()).await;
			let _ = client.flush().await;
		}
		result
	}

	async fn relay(&mut self) -> Result<(), WireError> {
		self.refresh_settings().await;
		loop {
			// One write per answer, not per message: the client is sent what is waiting when
			// nothing more is in flight, when a batch has ended (its ReadyForQuery) or a COPY
			// waits for the client, or when a lot is waiting.
			if self.inflight.is_empty() || self.flush_due || self.out.len() >= FLUSH_AT {
				self.flush_client().await?;
				self.flush_due = false;
				if self.inflight.is_empty() {
					self.at_rest();
					// Refused and never passed on (a read a replica gave back).
					for c in self.conns.values_mut() {
						c.reader.forget_refusal();
					}
				}
			}
			if self.can_release() {
				self.release().await?;
			}
			// Responses come from the node at the front of the queue; with nothing in flight, the
			// home node may still send notifications.
			let front = self.inflight.front().map(|f| f.node);
			let listen_node = if self.copy_split.is_some() {
				None
			} else {
				front.or(Some(self.home()))
			};
			let parked_until = self.parked_until;
			// Rows no COPY has taken yet wait up to a limit: past it only the node is heard.
			let room = self.held < pipeline::HELD_MAX;
			let Router {
				client_r,
				conns,
				parked,
				in_turn,
				shutdown,
				..
			} = self;
			let node_reader = listen_node
				.and_then(|n| conns.get_mut(&n))
				.map(|c| &mut c.reader);
			// Here the client has been sent only whole messages (`out` holds nothing else), so the
			// router's stop can end the session at this point without cutting one.
			let event = match (node_reader, parked_until) {
				(Some(r), _) => tokio::select! {
					m = client_r.next(), if room => Event::client(m),
					m = r.next() => match m {
						Ok(m) => Event::Node(listen_node.expect("set"), m),
						Err(e) => Event::NodeLost(listen_node.expect("set"), e),
					},
					() = shutdown.wait() => Event::Shutdown,
				},
				(None, Some(until)) => tokio::select! {
					m = client_r.next(), if room => Event::client(m),
					() = tokio::time::sleep_until(until) => Event::Idle,
					() = asked_for(parked), if !*in_turn => Event::Idle,
					() = shutdown.wait() => Event::Shutdown,
				},
				(None, None) => tokio::select! {
					m = client_r.next() => Event::client(m),
					() = shutdown.wait() => Event::Shutdown,
				},
			};
			let event = match event {
				Event::ClientGone(e) => {
					self.client_gone = true;
					self.run_what_waits().await?;
					return Err(e);
				}
				event => event,
			};
			match event {
				Event::Client(m) => {
					if !self.on_client(m).await? {
						return Ok(());
					}
					// The rest of what the client has already sent (a batch arrives in one read).
					while let Some(m) = self
						.client_r
						.take()
						.inspect_err(|_| self.client_gone = true)?
					{
						if !self.on_client(m).await? {
							return Ok(());
						}
					}
				}
				Event::Node(n, m) => {
					self.on_node(n, m).await?;
					// The rest of what this node has already sent, without another wait: a
					// node's answer usually arrives in one read.
					while self.inflight.front().is_some_and(|f| f.node == n) {
						let next = match self.conns.get_mut(&n).map(|c| c.reader.take()).transpose()
						{
							Ok(next) => next.flatten(),
							Err(e) => {
								self.node_lost(n, e).await?;
								break;
							}
						};
						let Some(m) = next else {
							break;
						};
						self.on_node(n, m).await?;
					}
					self.dispatch().await?;
				}
				Event::NodeLost(n, e) => {
					self.node_lost(n, e).await?;
					self.dispatch().await?;
				}
				Event::Idle => self.publish(),
				Event::Shutdown => return self.shut_down().await,
				Event::ClientGone(e) => return Err(e),
			}
		}
	}

	/// The router is stopping: the nodes' sessions are closed (an open transaction on them rolls
	/// back, as Postgres rolls back one whose session is terminated) and the client is told FATAL
	/// 57P01 after what it is owed so far, by `run`. Nothing goes back to the pool.
	async fn shut_down(&mut self) -> Result<(), WireError> {
		let parked = self.parked.iter_mut().map(|(_, c)| c);
		for c in self.conns.values_mut().chain(parked) {
			let _ = c
				.reader
				.get_mut()
				.write_all(&wire::terminate().encode())
				.await;
		}
		self.end_with = Some(wire::shutting_down_message());
		Err(WireError::Protocol("the router is stopping".into()))
	}

	async fn on_client(&mut self, m: Message) -> Result<bool, WireError> {
		if self.queued.is_empty() && self.copy_split.is_some() && m.tag != b'X' {
			self.copy_across(m).await?;
			return Ok(true);
		}
		if self.queued.is_empty()
			&& let Some(node) = self.copy_in
			&& matches!(m.tag, b'd' | b'c' | b'f' | b'H' | b'S')
		{
			self.copy_to(node, m).await?;
			return Ok(true);
		}
		if self.skip_until_sync {
			if m.tag == b'S' {
				self.skip_until_sync = false;
				self.sync_after_error().await?;
				return Ok(true);
			}
			if m.tag != b'X' {
				return Ok(true);
			}
		}
		match m.tag {
			b'X' => {
				self.run_what_waits().await?;
				for c in self.conns.values_mut() {
					let _ = c
						.reader
						.get_mut()
						.write_all(&wire::terminate().encode())
						.await;
				}
				// Idle sessions set aside are healthy: another client can have them.
				self.publish();
				return Ok(false);
			}
			b'Q' | b'S' | b'H' | b'P' | b'B' | b'D' | b'E' | b'C' | b'F' | b'd' | b'c' | b'f' => {
				self.enqueue(m)
			}
			other => {
				// The client's own fault: not reported to it as a node lost.
				self.client_gone = true;
				return Err(WireError::Protocol(format!(
					"unexpected message '{}'",
					char::from(other)
				)));
			}
		}
		self.dispatch().await?;
		self.at_rest();
		Ok(true)
	}

	async fn on_node(&mut self, n: NodeId, m: Message) -> Result<(), WireError> {
		// Only for an error: this is the way of every row.
		let by = match (m.tag, self.inflight.front().map(|f| f.sent)) {
			(b'E', Some(sent)) => Box::pin(self.ended_by(&m, n, sent)).await,
			_ => EndedBy::Other,
		};
		let (m, moved) = self.moved_refusal(m, by);
		// The COMMIT that follows this notice would tell the client yes for a commit its standby
		// may not have: the session ends before it is read (L21).
		if wire::unconfirmed_commit(&m) {
			tracing::warn!(node = %n, "a commit's wait for its standby was cancelled; ending the session");
			self.end_with = Some(wire::unconfirmed_commit_message());
			return Err(WireError::Protocol(
				"a commit its synchronous standby did not confirm".into(),
			));
		}
		let Some(front) = self.inflight.front_mut() else {
			// Asynchronous messages while idle: notifications, notices, parameter changes.
			if matches!(m.tag, b'A' | b'N' | b'S') {
				put_message(&mut self.out, &m);
			}
			return Ok(());
		};
		debug_assert_eq!(front.node, n);
		if front.retry.is_some() {
			return self.on_replica_answer(m).await;
		}
		if front.replan.is_some() {
			if !matches!(m.tag, b'G' | b'H' | b'W') {
				return self.on_replan_answer(m, moved).await;
			}
			// A COPY: its rows come from (or go to) the client as they flow, so it cannot run
			// again unseen. What was held goes first, and the COPY goes on as any statement.
			let held = front.replan.take().map(|r| r.held).unwrap_or_default();
			self.out.extend_from_slice(&held);
		}
		let front = self.inflight.front_mut().expect("front exists");
		let mut forward = match front.owner {
			Owner::Client => true,
			Owner::ErrorOnly => matches!(m.tag, b'E' | b'N' | b'Z'),
		};
		if matches!(m.tag, b'Z' | b'G' | b'W' | b's') {
			self.flush_due = true;
		}
		match m.tag {
			b'1' | b'3' => {
				if front.swallow.pop_front() == Some(true) {
					forward = false;
				}
			}
			b'G' => self.copy_in = Some(n),
			b'Z' => {
				let done = self.inflight.pop_front().expect("front exists");
				if done.owner == Owner::Client {
					crate::timing::record(done.node, done.sent.elapsed());
				}
				let status = m.body.first().copied().unwrap_or(b'I');
				let undone = match done.set_and_ended {
					Some(b) => {
						let whole = !done.failed;
						self.settle_batch(done.node, b, done.completed, whole, status);
						false
					}
					// A text Postgres can't read runs nothing, and a COMMIT that fails is a ROLLBACK.
					None => self.undone(done.rolls_back) || done.failed && done.completed == 0,
				};
				self.after_ready(done.node, status, undone, done.next);
				if let Some(n) = done.noted {
					self.settle_sets(n, done.failed);
				}
				self.copy_in = None;
				if let Some(f) = self.flushing.take() {
					self.flush_answered(f).await?;
				} else if forward {
					put_message(&mut self.out, &m);
				}
				self.at_rest();
				return Ok(());
			}
			// `s`: it has more rows, and is executed again for them. `I`: there was nothing in it.
			b'C' | b's' | b'I' => front.completed += 1,
			b'E' => {
				front.failed = true;
				if let Some(f) = self.flushing.as_mut() {
					f.failed = true;
				}
			}
			_ => {}
		}
		if forward {
			put_message(&mut self.out, &m);
		}
		Ok(())
	}

	/// A node's connection broke. A replica's, while it answers a read nothing of which has reached
	/// the client yet (its `Retry` still holds the answer), costs the session nothing: the replica
	/// is passed over until its next reading says it keeps up, and the read runs on the node.
	/// Anything else ends the session, as a node lost always has.
	async fn node_lost(&mut self, n: NodeId, e: WireError) -> Result<(), WireError> {
		let retrying = self
			.inflight
			.front()
			.is_some_and(|f| f.node == n && f.retry.is_some());
		if !retrying {
			return Err(e);
		}
		let done = self.inflight.pop_front().expect("front exists");
		let retry = done.retry.expect("a replica read");
		tracing::warn!(node = %retry.primary, "a read replica's connection broke mid-read ({e}); the read runs on its node");
		self.replica_down(n);
		self.ensure_conn(retry.primary).await?;
		self.catch_up_sets(retry.primary).await?;
		self.forward(retry.primary, retry.batch, false, None).await
	}

	/// A replica whose connection broke: its session is dropped, and it serves no read until its
	/// next reading says it keeps up (replica.rs `mark_down`).
	fn replica_down(&mut self, id: NodeId) {
		self.conns.remove(&id);
		let primary = replica::primary_of(id).and_then(|p| self.catalog.nodes.get(&p).cloned());
		if let (Some(p), Some(r)) = (primary, self.node_of(id)) {
			replica::mark_down(&p, &r);
		}
	}

	/// One answer to a read on a replica (`Retry`): held back, and at its ReadyForQuery either
	/// given to the client or, if the replica refused the read as a write, dropped while the
	/// batch runs again on the node.
	async fn on_replica_answer(&mut self, m: Message) -> Result<(), WireError> {
		let front = self.inflight.front_mut().expect("front exists");
		let mut forward = true;
		match m.tag {
			b'1' | b'3' => {
				if front.swallow.pop_front() == Some(true) {
					forward = false;
				}
			}
			b'E' => {
				let refused = wire::parse_error_fields(&m.body)
					.into_iter()
					.any(|(k, v)| k == b'C' && v == replica::READ_ONLY);
				if refused {
					front.retry.as_mut().expect("a replica read").refused = true;
				}
			}
			b'Z' => {
				let done = self.inflight.pop_front().expect("front exists");
				let retry = done.retry.expect("a replica read");
				self.flush_due = true;
				if retry.refused {
					tracing::debug!(node = %retry.primary, "a read a replica refused as a write runs on its node");
					self.wrote = true;
					self.ensure_conn(retry.primary).await?;
					self.catch_up_sets(retry.primary).await?;
					return self.forward(retry.primary, retry.batch, false, None).await;
				}
				let status = m.body.first().copied().unwrap_or(b'I');
				let undone = self.undone(done.rolls_back);
				self.after_ready(done.node, status, undone, done.next);
				self.out.extend_from_slice(&retry.held);
				put_message(&mut self.out, &m);
				return Ok(());
			}
			_ => {}
		}
		let retry = front.retry.as_mut().expect("a replica read");
		if forward {
			put_message(&mut retry.held, &m);
		}
		if retry.held.len() >= HOLD_AT && !retry.refused {
			// Too long to hold: it goes to the client as it comes, and can no longer run again.
			let held = std::mem::take(&mut retry.held);
			front.retry = None;
			self.out.extend_from_slice(&held);
		}
		Ok(())
	}

	/// One answer to a statement in a transaction of its own (`Replan`): held back, and at its
	/// ReadyForQuery either given to the client or, if a move refused it and its transaction is
	/// over (nothing of it stands), dropped while the statement is planned again against the
	/// catalog the move wrote and sent where its rows are now.
	async fn on_replan_answer(&mut self, m: Message, moved: bool) -> Result<(), WireError> {
		let front = self.inflight.front_mut().expect("front exists");
		let mut forward = true;
		match m.tag {
			b'1' | b'3' => {
				if front.swallow.pop_front() == Some(true) {
					forward = false;
				}
			}
			b'E' if moved => front.replan.as_mut().expect("a replan").moved = true,
			b'Z' => {
				let done = self.inflight.pop_front().expect("front exists");
				let replan = done.replan.expect("a replan");
				self.flush_due = true;
				crate::timing::record(done.node, done.sent.elapsed());
				let status = m.body.first().copied().unwrap_or(b'I');
				let undone = self.undone(done.rolls_back);
				self.after_ready(done.node, status, undone, done.next);
				if replan.moved && status == b'I' && replan.tries < REPLAN_TRIES {
					tracing::info!(
						node = %done.node,
						tries = replan.tries + 1,
						"a statement a move refused runs again where its rows are now"
					);
					self.replan_tries = replan.tries + 1;
					newer_catalog(self.app.clone(), self.catalog.epoch).await;
					self.queued.push_front(replan.batch);
					return self.dispatch().await;
				}
				self.replan_tries = 0;
				self.out.extend_from_slice(&replan.held);
				put_message(&mut self.out, &m);
				return Ok(());
			}
			_ => {}
		}
		let front = self.inflight.front_mut().expect("front exists");
		let replan = front.replan.as_mut().expect("a replan");
		if forward {
			put_message(&mut replan.held, &m);
		}
		if replan.held.len() >= HOLD_AT && !replan.moved {
			// Too long to hold: it goes to the client as it comes, and can no longer run again.
			let held = std::mem::take(&mut replan.held);
			front.replan = None;
			self.replan_tries = 0;
			self.out.extend_from_slice(&held);
		}
		Ok(())
	}

	/// Whether a batch about to go to `plan`'s node may run again, unseen, if a move refuses it
	/// (`Replan`): one statement (or one simple query's statements) in a transaction of its own,
	/// so a refusal leaves nothing of it standing; nothing else of the session's on its way, so
	/// running it again cannot reorder it after what the client sent next; and nothing that
	/// changes the session (BEGIN, SET, a named prepared statement, a Close), which a second run
	/// would repeat.
	fn replannable(&self, plan: &Plan, batch: &[Message]) -> bool {
		let Plan::Node {
			sessions,
			begin: None,
			join: false,
			..
		} = plan
		else {
			return false;
		};
		if !sessions.is_empty()
			|| self.flushing.is_some()
			|| !self.inflight.is_empty()
			|| !self.queued.is_empty()
			|| self.in_tx()
			|| !self.participants.is_empty()
			|| self.copy_in.is_some()
			|| self.copy_split.is_some()
		{
			return false;
		}
		let one_sync = batch
			.iter()
			.filter(|m| matches!(m.tag, b'S' | b'Q'))
			.count() == 1
			&& !batch.iter().any(|m| m.tag == b'F' || m.tag == b'C');
		let named_parse = batch.iter().any(|m| {
			m.tag == b'P' && parse_parse(&m.body).map_or(true, |(name, _)| !name.is_empty())
		});
		if !one_sync || named_parse {
			return false;
		}
		self.batch_statements(batch).is_some_and(|s| {
			!s.is_empty()
				&& s.iter().all(|sql| match &*self.analyze(sql) {
					Ok(stmts) => {
						!stmts.is_empty()
							&& stmts.iter().all(|st| {
								st.tx.is_none()
									&& st.session.is_none() && st.session_bound.is_none()
							})
					}
					Err(_) => false,
				})
		})
	}

	/// Whether the transaction that ends now is taken back: by the batch's ROLLBACK, or because it had failed.
	fn undone(&self, rolls_back: bool) -> bool {
		rolls_back || self.tx_status == b'E'
	}

	fn after_ready(&mut self, node: NodeId, status: u8, undone: bool, next: Option<Block>) {
		self.tx_status = status;
		self.committing = false;
		// That transaction is over, and the next one is open there: AND CHAIN, or a BEGIN sent with its end.
		if let Some(next) = next
			&& status == b'T'
		{
			self.begin_next(node, next, undone);
		}
		match status {
			b'I' => {
				self.settle_pending(node, undone);
				self.end_tx_state();
			}
			_ => {
				self.pinned = Some(node);
				if !self.participants.contains(&node) {
					self.participants.push(node);
				}
			}
		}
	}

	fn tx_status_now(&self) -> u8 {
		if self.unbound_begin.is_none() || self.pinned.is_some() {
			self.tx_status
		} else if self.failed_here {
			b'E'
		} else {
			b'T'
		}
	}

	/// Sends the client what is waiting for it: every answer passes here, whichever way its statement
	/// ran. A write refused by a server that is fenced (`fence.rs`) ends the session instead.
	async fn flush_client(&mut self) -> Result<(), WireError> {
		if let Some(at) = self.met_a_fence().await {
			tracing::info!("a write met the fence of a planned switch; ending the session");
			self.out.truncate(at);
			self.end_with = Some(crate::fence::ended_message());
			return Err(WireError::Protocol("the server is fenced".into()));
		}
		if !self.out.is_empty() {
			self.client_r.get_mut().write_all(&self.out).await?;
			self.client_r.get_mut().flush().await?;
			self.out.clear();
		}
		// What one large answer took is given back when nothing more is on its way.
		if self.inflight.is_empty() && self.out.capacity() > OUT_KEPT {
			self.out = Vec::new();
		}
		Ok(())
	}

	/// Where in `out` a refused write starts, when the server that refused it is fenced.
	async fn met_a_fence(&mut self) -> Option<usize> {
		let refused: Vec<NodeId> = (self.conns.iter())
			.filter(|(n, c)| c.reader.refused() && replica::primary_of(**n).is_none())
			.map(|(n, _)| *n)
			.collect();
		if refused.is_empty() {
			return None;
		}
		// None: held back, or not here yet.
		let at = crate::fence::refusal_in(&self.out)?;
		for n in refused {
			let node = self.node_of(n)?;
			let server = crate::fence::Server {
				app: self.app.clone(),
				address: self.app.config.address_of(&node).ok()?,
				database: node.dbname,
			};
			let reader = &mut self.conns.get_mut(&n)?.reader;
			reader.forget_refusal();
			if server.ends(reader.ended()).await {
				return Some(at);
			}
		}
		None
	}

	// -----------------------------------------------------------------------------------------
	// Planning and dispatch.

	/// Sends queued batches while order allows: a batch goes out when nothing is in flight, or
	/// when everything in flight is on the same node.
	async fn dispatch(&mut self) -> Result<(), WireError> {
		while let Some(next) = self.queued.front() {
			// Planning may need the home node idle (search_path), so plan only when idle or
			// when the plan can be made without it.
			if self.inflight.is_empty() {
				self.put_back = false;
			} else if self.search_path_dirty || self.put_back {
				return Ok(());
			}
			let goes_on = if self.takes_long(next) {
				self.long_prepared = true;
				// In a box: the others keep no room for it.
				crate::turns::aside(Box::pin(self.dispatch_next())).await?
			} else {
				self.dispatch_next().await?
			};
			if !goes_on {
				return Ok(());
			}
		}
		Ok(())
	}

	/// Whether a text that takes long to read has to be read for the batch: its own, or of the statement it binds.
	fn takes_long(&self, batch: &[Message]) -> bool {
		use crate::parse::{LONG, SHORT, takes_long};
		batch.iter().any(|m| match m.tag {
			b'Q' | b'P' if m.body.len() > LONG => true,
			b'Q' if m.body.len() > SHORT => takes_long(&cstr(&m.body)),
			b'P' if m.body.len() > SHORT => {
				parse_parse(&m.body).is_ok_and(|(_, sql)| takes_long(&sql))
			}
			b'B' if self.long_prepared => (bind_names(&m.body).ok())
				.and_then(|(_, name)| self.statements.get(&name))
				.is_some_and(|p| takes_long(&p.sql)),
			_ => false,
		})
	}

	/// Sends the first queued batch, and says whether the next one may be looked at.
	async fn dispatch_next(&mut self) -> Result<bool, WireError> {
		let batch = self.queued.pop_front().expect("front exists");
		let batch = match self.in_pipeline(batch).await? {
			Turned::Go(b) => b,
			Turned::Done => return Ok(true),
			Turned::Wait(b) => {
				self.queued.push_front(b);
				return Ok(false);
			}
		};
		if self.failed_here {
			if !self.inflight.is_empty() {
				self.queued.push_front(batch);
				return Ok(false);
			}
			if self.answers_failed(&batch).await? {
				self.answered_here().await?;
				return Ok(true);
			}
		}
		let plan = match self.plan(&batch).await {
			Ok(p) => p,
			Err(e) => {
				self.queued.push_front(batch);
				return Err(e);
			}
		};
		let due = std::mem::take(&mut self.rewrites_due);
		self.bind_rewrites.clear();
		let (batch, asked) = if matches!(plan, Plan::Node { .. }) {
			let (batch, asked, binds) = rewritten(batch, due);
			self.bind_rewrites.extend(binds);
			(batch, asked)
		} else {
			(batch, None)
		};
		if matches!(plan, Plan::Later) {
			self.queued.push_front(batch);
			return Ok(false);
		}
		let (plan, retry_on) = if self.flushing.is_some() {
			(plan, None)
		} else {
			self.on_replica(plan, &batch).await
		};
		let target = match &plan {
			Plan::Node { node, .. } => Some(*node),
			Plan::Local
			| Plan::Later
			| Plan::Refuse(_)
			| Plan::Gather { .. }
			| Plan::Join { .. }
			| Plan::EndTx { .. }
			| Plan::Fanout(_)
			| Plan::Job(_)
			| Plan::Copy { .. }
			| Plan::NeedIndexOwners(_) => None,
		};
		if self.busy_elsewhere(target) {
			self.queued.push_front(asked.unwrap_or(batch));
			return Ok(false);
		}
		self.note_planned();
		let kept = retry_on.map(|primary| (primary, batch.clone()));
		// As the client sent it: planned again, a statement that names a chunk table would go
		// back to where that chunk was.
		let sent = asked.as_ref().unwrap_or(&batch);
		let again = (kept.is_none() && self.replannable(&plan, sent)).then(|| sent.clone());
		if again.is_none() {
			self.replan_tries = 0;
		}
		let turned = self.turned.times;
		match (self.execute(plan, batch).await, kept, target) {
			(Ok(()), Some((primary, batch)), _) => {
				if let Some(f) = self.inflight.back_mut() {
					f.retry = Some(Retry {
						primary,
						batch,
						held: Vec::new(),
						refused: false,
					});
				}
			}
			(Ok(()), None, _) => {
				if let Some(batch) = again
					&& let Some(f) = self.inflight.back_mut()
				{
					f.replan = Some(Replan {
						batch,
						held: Vec::new(),
						moved: false,
						tries: self.replan_tries,
					});
				}
			}
			// The replica's connection broke as the read went out: the read runs on the node.
			(Err(e), Some((primary, batch)), Some(at)) => {
				tracing::warn!(node = %primary, "a read replica's connection broke ({e}); the read runs on its node");
				self.inflight.retain(|f| f.node != at);
				self.replica_down(at);
				self.ensure_conn(primary).await?;
				self.catch_up_sets(primary).await?;
				self.forward(primary, batch, false, None).await?;
			}
			(Err(e), _, _) => return Err(e),
		}
		if self.turned.times > turned {
			return Ok(true);
		}
		self.turned = Default::default();
		if self.inflight.is_empty() {
			self.answered_here().await?;
		}
		Ok(true)
	}

	/// The client leaves. What it had sent before runs all the same, though it waits here behind another statement or
	/// has only just reached its server: on Postgres a client's leaving is seen after the statements it sent. Nobody
	/// hears the answers. The last one under way is the server's to end, as ever.
	async fn run_what_waits(&mut self) -> Result<(), WireError> {
		while (!self.queued.is_empty() || self.inflight.len() > 1)
			&& self.copy_in.is_none()
			&& self.copy_split.is_none()
		{
			let Some(n) = self.inflight.front().map(|f| f.node) else {
				break;
			};
			let Router {
				conns, shutdown, ..
			} = self;
			let c = conns.get_mut(&n).expect("in flight");
			let m = tokio::select! {
				m = c.reader.next() => m?,
				() = shutdown.wait() => break,
			};
			self.on_node(n, m).await?;
			self.out.clear();
			if self.inflight.is_empty() {
				self.dispatch().await?;
			}
		}
		Ok(())
	}

	/// The batch just planned goes out: its claim, and the roles it changes.
	fn note_planned(&mut self) {
		self.roles_owed.append(&mut self.roles_due);
		// In a failed transaction it sets nothing.
		if let Some(c) = self.claim_due.take()
			&& self.tx_status != b'E'
		{
			// Set on every node the transaction (or session) reaches later as well.
			let replay = Self::claim_replay(&c);
			if c.local {
				self.tx_replay.push(replay);
			} else {
				self.sets.push(replay);
			}
			self.claim = Some(c);
		}
	}

	fn busy_elsewhere(&self, target: Option<NodeId>) -> bool {
		// A replica read may yet run again on its primary, and a statement a move refused where
		// its rows are now: nothing goes out behind either.
		if self
			.inflight
			.iter()
			.any(|f| f.retry.is_some() || f.replan.is_some())
		{
			return true;
		}
		match target {
			None => !self.inflight.is_empty(),
			Some(n) => self.inflight.iter().any(|f| f.node != n),
		}
	}

	/// Every statement of a batch, by its text: its Query, its Parse, or the statement its Bind
	/// names. None when a Bind names one Lepis does not hold.
	fn batch_statements(&self, batch: &[Message]) -> Option<Vec<String>> {
		let mut out = Vec::new();
		let mut parsed = Vec::new();
		for m in batch {
			match m.tag {
				b'Q' => out.push(cstr(&m.body)),
				b'P' => {
					let (name, sql) = parse_parse(&m.body).ok()?;
					parsed.push(name);
					out.push(sql);
				}
				b'B' => {
					let (_, stmt) = bind_names(&m.body).ok()?;
					if !parsed.contains(&stmt) {
						out.push(self.statements.get(&stmt)?.sql.clone());
					}
				}
				_ => {}
			}
		}
		Some(out)
	}

	/// Whether every statement of the batch only reads (replica.rs `read_only`), apart from
	/// transaction control and session commands, which write nothing.
	fn batch_reads(&self, statements: &[String]) -> bool {
		statements.iter().all(|sql| match &*self.analyze(sql) {
			Ok(stmts) => stmts
				.iter()
				.all(|s| s.tx.is_some() || s.session.is_some() || replica::read_only(&s.sql)),
			Err(_) => false,
		})
	}

	/// The node `id` names: a catalog node, or a node's replica at its address (replica.rs).
	fn node_of(&self, id: NodeId) -> Option<Node> {
		match replica::primary_of(id) {
			Some(primary) => {
				let n = self.catalog.nodes.get(&primary)?;
				Some(self.settings.read_replicas.get(&n.name)?.node(n))
			}
			None => self.catalog.nodes.get(&id).cloned(),
		}
	}

	/// The replica a node's reads may go to now, connected: configured, keeping up, reachable.
	async fn replica_for(&mut self, node: NodeId) -> Option<NodeId> {
		// A copy's router reaches only the nodes it was given, and no replica among them.
		if self.app.config.catalog == CatalogMode::Route {
			return None;
		}
		let n = self.catalog.nodes.get(&node)?.clone();
		let r = self.settings.read_replicas.get(&n.name)?.clone();
		let rn = r.node(&n);
		if !replica::usable(&self.app, &n, &rn, r.max_lag_bytes).await {
			return None;
		}
		if self.ensure_conn(rn.id).await.is_err() || self.catch_up_sets(rn.id).await.is_err() {
			self.conns.remove(&rn.id);
			replica::mark_down(&n, &rn);
			return None;
		}
		Some(rn.id)
	}

	/// A read of a session that asked for replicas, moved to them (replica.rs): one node's read
	/// to its replica, with the node to run it again on if the replica refuses it as a write; a
	/// read across nodes with each node's worker on its replica where it has one. Marks the
	/// session written by anything else.
	async fn on_replica(&mut self, plan: Plan, batch: &[Message]) -> (Plan, Option<NodeId>) {
		// Nothing to read from, or a session that did not ask: nothing to look at.
		if self.settings.read_replicas.is_empty()
			|| !replica::wants_replica(&self.startup, &self.sets)
		{
			return (plan, None);
		}
		let reads = match &plan {
			Plan::Refuse(_) | Plan::Local => true,
			_ => self
				.batch_statements(batch)
				.is_some_and(|s| self.batch_reads(&s)),
		};
		if !reads {
			self.wrote = true;
		}
		let one_sync = batch
			.iter()
			.filter(|m| matches!(m.tag, b'S' | b'Q'))
			.count() == 1
			&& !batch.iter().any(|m| m.tag == b'F');
		let reads_data = self.batch_statements(batch).is_some_and(|s| {
			!s.is_empty()
				&& s.iter().all(|sql| match &*self.analyze(sql) {
					Ok(stmts) => {
						!stmts.is_empty() && stmts.iter().all(|s| replica::read_only(&s.sql))
					}
					Err(_) => false,
				})
		});
		if !reads
			|| self.wrote
			|| !one_sync
			|| !reads_data
			|| self.in_tx()
			|| self.pinned.is_some()
			|| self.tx_status != b'I'
			|| self.unbound_begin.is_some()
			|| !self.participants.is_empty()
		{
			return (plan, None);
		}
		match plan {
			Plan::Node {
				node,
				sessions,
				tx_verbs,
				begin: None,
				join: false,
			} if sessions.is_empty() => match self.replica_for(node).await {
				Some(r) => (
					Plan::Node {
						node: r,
						sessions,
						tx_verbs,
						begin: None,
						join: false,
					},
					Some(node),
				),
				None => (
					Plan::Node {
						node,
						sessions,
						tx_verbs,
						begin: None,
						join: false,
					},
					None,
				),
			},
			Plan::Gather { nodes, sql, .. }
				if scatter::explained(&sql).is_none() && nodes.len() > 1 =>
			{
				let mut on = Vec::with_capacity(nodes.len());
				for n in &nodes {
					on.push(self.replica_for(*n).await.unwrap_or(*n));
				}
				if on == nodes {
					on.clear();
				}
				(Plan::Gather { nodes, sql, on }, None)
			}
			other => (other, None),
		}
	}

	/// Folds one query's statements into what the batch needs; a refusal stops the batch.
	fn consider(
		&self,
		acc: &mut Acc,
		stmts: &[Statement],
		params: &[ParamValue],
	) -> Option<route::Refusal> {
		for (si, s) in stmts.iter().enumerate() {
			if self.pooled()
				&& let Some(what) = s.session_bound
			{
				return Some(route::Refusal {
					code: route::NOT_ACROSS_NODES,
					message: format!("{what} outlives the transaction, and with transaction pooling the next transaction may run on another backend"),
					hint: "Set the cluster's pool_mode to session for this, or keep the state inside one transaction.".into(),
				});
			}
			// The JWT claims a data API request sets: the transaction goes to that key's node.
			if self.settings.route_claim.is_some()
				&& let Some((json, local)) = analyze::jwt_claims(&s.sql, params)
			{
				match self.claim_from(&json, local) {
					Some(Ok(c)) => {
						acc.targets.push(c.node);
						acc.claim = Some(c);
					}
					Some(Err(r)) => return Some(r),
					None => {}
				}
			}
			if let Some(v) = s.tx {
				acc.tx_verbs.push(v);
				continue;
			}
			if let Some(v) = s.session {
				acc.sessions.push((v, s.sql.clone()));
				continue;
			}
			acc.statements += 1;
			// All it could be about is on the one server.
			if s.unread {
				acc.data = true;
				acc.targets.push(self.home());
				continue;
			}
			// Schema changes and role statements: where and how (ddl.rs, roles.rs).
			if matches!(s.facts.kind, route::Kind::Ddl | route::Kind::Other) {
				let names: Vec<crate::catalog::RelationName> =
					s.facts.tables.iter().map(|t| t.name.clone()).collect();
				// A chunked table's schema change runs on its shell and is then copied onto its
				// chunk tables, on every node, also with one node.
				if let Some(chunked) = self.chunked_ddl(&names) {
					match ddl::plan_uncollapsed(&s.sql, &names, &self.catalog, &self.index_owners) {
						DdlPlan::Transactional(ddl::Target::Everywhere)
						| DdlPlan::PerNode(ddl::Target::Everywhere)
							if let Some(r) = self.copy_refusal() =>
						{
							return Some(r);
						}
						DdlPlan::Transactional(ddl::Target::Everywhere) => {
							acc.data = true;
							acc.fanouts.push(self.chunked_ddl_fanout(&s.sql, &chunked));
							continue;
						}
						DdlPlan::PerNode(ddl::Target::Everywhere) => {
							acc.data = true;
							acc.jobs.push(s.sql.clone());
							continue;
						}
						DdlPlan::NeedIndexOwners(names) => {
							acc.index_owners.extend(names);
							continue;
						}
						DdlPlan::Refuse(r) => return Some(r),
						_ => {}
					}
				}
				match ddl::plan(&s.sql, &names, &self.catalog, &self.index_owners) {
					DdlPlan::NotDdl
					| DdlPlan::Transactional(ddl::Target::Home)
					| DdlPlan::PerNode(ddl::Target::Home) => {}
					DdlPlan::Transactional(ddl::Target::Everywhere)
					| DdlPlan::PerNode(ddl::Target::Everywhere)
					| DdlPlan::Role(_)
						if let Some(r) = self.copy_refusal() =>
					{
						return Some(r);
					}
					DdlPlan::Transactional(ddl::Target::Everywhere) => {
						acc.data = true;
						acc.fanouts.push(Fanout {
							nodes: ddl::nodes(ddl::Target::Everywhere, &self.catalog),
							sql: s.sql.clone(),
							same_count: false,
							insert: false,
							written: Vec::new(),
							per_node: None,
							rows: None,
							ddl: true,
							simple: false,
							tag_at: 0,
							before: None,
						});
						continue;
					}
					DdlPlan::PerNode(ddl::Target::Everywhere) => {
						acc.data = true;
						acc.jobs.push(s.sql.clone());
						continue;
					}
					DdlPlan::Role(change) => acc.roles.push(change),
					DdlPlan::NeedIndexOwners(names) => {
						acc.index_owners.extend(names);
						continue;
					}
					DdlPlan::Refuse(r) => return Some(r),
				}
			}
			// No relation at all, or only the system catalogs (identical on every node): it
			// runs wherever the batch or the transaction already is.
			if s.facts.tables.iter().all(|t| {
				t.name.schema == "pg_catalog"
					|| t.name.schema == "information_schema"
					|| t.name.table.starts_with("pg_")
			}) && !s.facts.tables.iter().any(|t| t.written)
			{
				continue;
			}
			acc.data = true;
			let r = route::route(&s.facts, &self.catalog, params);
			let r = match acc.claim.as_ref().or(self.claim.as_ref()) {
				Some(c) => match self.claimed(r, &s.facts, params, c) {
					Ok(r) => r,
					Err(e) => return Some(e),
				},
				None => r,
			};
			match r {
				Route::Node(n) => {
					// EXPLAIN of a read on one node: Lepis adds its own routing line.
					if s.facts.kind == route::Kind::Select
						&& s.sql
							.trim_start()
							.get(..7)
							.is_some_and(|w| w.eq_ignore_ascii_case("explain"))
						&& scatter::is_explain(&s.sql)
					{
						acc.explains.push((n, s.sql.clone()));
					}
					if n != self.home() {
						let lower = s.sql.to_ascii_lowercase();
						if lower.contains("nextval") || lower.contains("setval") {
							acc.off_home.push(s.sql.clone());
						}
					}
					match self.chunk_step(s, params, None, n) {
						ChunkStep::Plain => {}
						ChunkStep::Rewrite(sql) => acc.rewrites.push((acc.msg, si, sql)),
						ChunkStep::Split(f) => {
							acc.fanouts.push(f);
							continue;
						}
						ChunkStep::Copy(nodes) => {
							acc.copies.push((nodes, s.sql.clone()));
							continue;
						}
						ChunkStep::Refuse(r) => return Some(r),
					}
					acc.targets.push(n);
				}
				Route::Home => acc.targets.push(self.home()),
				Route::Refuse(r) => return Some(r),
				Route::Scatter(nodes) => acc.gathers.push((nodes, s.sql.clone())),
				Route::SplitCopy(nodes) => acc.copies.push((nodes, s.sql.clone())),
				Route::Fanout { nodes, same_count } => {
					let written = s
						.facts
						.tables
						.iter()
						.filter(|t| t.written)
						.map(|t| t.name.clone())
						.collect();
					acc.fanouts.push(Fanout {
						nodes,
						sql: s.sql.clone(),
						same_count,
						insert: s.facts.kind == route::Kind::Insert,
						written,
						per_node: None,
						rows: None,
						ddl: false,
						simple: false,
						tag_at: 0,
						before: None,
					});
				}
				Route::SplitInsert(groups) => {
					let first = groups
						.first()
						.map(|(n, _)| *n)
						.unwrap_or_else(|| self.home());
					match self.chunk_step(s, params, Some(&groups), first) {
						ChunkStep::Split(f) => {
							acc.fanouts.push(f);
							continue;
						}
						ChunkStep::Refuse(r) => return Some(r),
						_ => {}
					}
					// Each node its own rows, in one two-phase commit.
					let rows: Vec<Vec<usize>> = groups.iter().map(|(_, r)| r.clone()).collect();
					let per_node = match scatter::split_insert(&s.sql, &rows) {
						Ok(p) => p,
						Err(r) => return Some(r),
					};
					acc.fanouts.push(Fanout {
						nodes: groups.iter().map(|(n, _)| *n).collect(),
						sql: s.sql.clone(),
						same_count: false,
						insert: true,
						written: Vec::new(),
						per_node: Some(per_node),
						rows: Some(rows),
						ddl: false,
						simple: false,
						tag_at: 0,
						before: None,
					});
				}
			}
		}
		None
	}

	/// The chunked tables a schema change names, directly or through an index Lepis knows the
	/// table of; Some(empty) when it names something the catalog does not know (an index whose
	/// table is to be looked up), None when chunked storage has nothing to do with it.
	fn chunked_ddl(
		&self,
		names: &[crate::catalog::RelationName],
	) -> Option<Vec<crate::catalog::RelationName>> {
		if self.catalog.chunked.is_empty() {
			return None;
		}
		let mut out = Vec::new();
		let mut unknown = false;
		for n in names {
			let t = self.index_owners.get(n).unwrap_or(n);
			if self.catalog.chunked.contains(t) {
				if !out.contains(t) {
					out.push(t.clone());
				}
			} else if !self.catalog.relations.contains_key(t) {
				unknown = true;
			}
		}
		(unknown || !out.is_empty()).then_some(out)
	}

	/// A chunked table's schema change on every node: the statement on the shell, then each
	/// table's chunks made to match it (`chunk::sync_sql`); a DROP TABLE drops the chunk tables
	/// first, in its transaction.
	fn chunked_ddl_fanout(&self, sql: &str, chunked: &[crate::catalog::RelationName]) -> Fanout {
		let nodes = ddl::nodes(ddl::Target::Everywhere, &self.catalog);
		let drop = crate::parse::parse(sql).ok().and_then(|p| {
			let n = p.protobuf.stmts.first()?.stmt.as_deref()?.node.clone()?;
			match n {
				pg_query::NodeEnum::DropStmt(d)
					if d.remove_type == pg_query::protobuf::ObjectType::ObjectTable as i32 =>
				{
					Some(d.behavior == pg_query::protobuf::DropBehavior::DropCascade as i32)
				}
				_ => None,
			}
		});
		let server = |n: &NodeId| (self.catalog.nodes.get(n)).map_or("", |n| n.name.as_str());
		let must_exist = !ddl::allows_missing(sql);
		let before = nodes
			.iter()
			.map(|n| chunk::before_change_sql(chunked, server(n), must_exist))
			.collect();
		let tag_at = usize::from(drop.is_some());
		let per_node = nodes
			.iter()
			.map(|n| match drop {
				Some(cascade) => format!("{};\n{sql}", chunk::drop_chunks_sql(chunked, cascade)),
				None => {
					let mut t = sql.trim_end().trim_end_matches(';').to_string();
					t.push_str(";\n");
					t.push_str(&chunk::after_change_sql(chunked, server(n)));
					for c in chunked {
						t.push_str(";\n");
						t.push_str(&chunk::sync_sql(c));
					}
					t
				}
			})
			.collect();
		Fanout {
			per_node: Some(per_node),
			nodes,
			sql: sql.to_string(),
			same_count: false,
			insert: false,
			written: Vec::new(),
			rows: None,
			ddl: true,
			simple: true,
			tag_at,
			before: Some(before),
		}
	}

	/// What chunked storage asks of one statement `route` sent to `node`, or split by row into
	/// `groups`.
	fn chunk_step(
		&self,
		s: &Statement,
		params: &[ParamValue],
		groups: Option<&[(NodeId, Vec<usize>)]>,
		node: NodeId,
	) -> ChunkStep {
		let catalog = &self.catalog;
		if catalog.chunked.is_empty()
			|| !s
				.facts
				.tables
				.iter()
				.any(|t| catalog.chunked.contains(&t.name))
		{
			return ChunkStep::Plain;
		}
		let path = self.search_path.clone();
		let resolve = move |sch: &str, t: &str| analyze::resolve_name(catalog, &path, sch, t);
		let is_chunked = |r: &crate::catalog::RelationName| catalog.chunked.contains(r);
		if let Some(m) = chunk::only_refusal(&s.sql, &is_chunked, &resolve) {
			return ChunkStep::Refuse(route::Refusal {
				code: route::NOT_ACROSS_NODES,
				message: m,
				hint: "Leave out ONLY.".into(),
			});
		}
		match s.facts.kind {
			route::Kind::CopyFrom => return ChunkStep::Copy(vec![node]),
			route::Kind::CopyTo => {
				return chunk::copy_to_sql(&s.sql, &is_chunked, &resolve)
					.map_or(ChunkStep::Plain, ChunkStep::Rewrite);
			}
			_ => {}
		}
		let ch = match route::chunking(&s.facts, catalog, params) {
			Ok(c) => c,
			Err(Route::Refuse(r)) => return ChunkStep::Refuse(r),
			Err(_) => return ChunkStep::Plain,
		};
		if let Some(t) = &ch.insert_unknown {
			return ChunkStep::Refuse(route::Refusal {
				code: route::NOT_ACROSS_NODES,
				message: format!(
					"{t} is stored in chunks, and Lepis can tell a row's chunk only from an INSERT … VALUES"
				),
				hint: "Insert the rows with INSERT … VALUES (or COPY), or read them first and insert the values.".into(),
			});
		}
		let target = s
			.facts
			.tables
			.iter()
			.find(|t| t.written && catalog.chunked.contains(&t.name))
			.map(|t| t.name.clone());
		if let (Some(rows), Some(target)) = (&ch.insert_rows, &target)
			&& (groups.is_some() || !ch.map.contains_key(target))
		{
			// Each (node, chunk) its own rows, in one two-phase commit.
			let all: Vec<(NodeId, Vec<usize>)> = match groups {
				Some(g) => g.to_vec(),
				None => vec![(node, (0..rows.len()).collect())],
			};
			let mut parts: Vec<(NodeId, u32, Vec<usize>)> = Vec::new();
			for (n, idx) in all {
				for i in idx {
					let c = rows[i];
					match parts.iter_mut().find(|(pn, pc, _)| *pn == n && *pc == c) {
						Some((_, _, v)) => v.push(i),
						None => parts.push((n, c, vec![i])),
					}
				}
			}
			let lists: Vec<Vec<usize>> = parts.iter().map(|(_, _, r)| r.clone()).collect();
			let pieces = match scatter::split_insert(&s.sql, &lists) {
				Ok(p) => p,
				Err(r) => return ChunkStep::Refuse(r),
			};
			let mut per = Vec::with_capacity(pieces.len());
			for (piece, (_, c, _)) in pieces.iter().zip(&parts) {
				let mut map = ch.map.clone();
				map.insert(target.clone(), *c);
				match chunk::rewrite(piece, &map, &resolve) {
					Ok(sql) => per.push(sql),
					Err(e) => {
						return ChunkStep::Refuse(route::Refusal {
							code: route::NOT_ACROSS_NODES,
							message: e,
							hint: "Insert the rows of each distribution key value in a statement of their own.".into(),
						});
					}
				}
			}
			return ChunkStep::Split(Fanout {
				nodes: parts.iter().map(|(n, _, _)| *n).collect(),
				sql: s.sql.clone(),
				same_count: false,
				insert: true,
				written: Vec::new(),
				per_node: Some(per),
				rows: Some(lists),
				ddl: false,
				simple: false,
				tag_at: 0,
				before: None,
			});
		}
		if ch.map.is_empty() {
			return ChunkStep::Plain;
		}
		match chunk::rewrite(&s.sql, &ch.map, &resolve) {
			Ok(sql) => ChunkStep::Rewrite(sql),
			// The shell answers a read, UPDATE or DELETE correctly; an INSERT it would refuse.
			Err(e) if s.facts.kind == route::Kind::Insert => ChunkStep::Refuse(route::Refusal {
				code: route::NOT_ACROSS_NODES,
				message: e,
				hint: "Write the INSERT more plainly (a VALUES list, no nested WITH writes)."
					.into(),
			}),
			Err(_) => ChunkStep::Plain,
		}
	}

	/// Takes the router's newest catalog: between transactions at once, inside one noting that
	/// it moved. Only with nothing in flight, so the transaction state it reads is current.
	fn refresh_catalog(&mut self) {
		if !self.inflight.is_empty() {
			return;
		}
		if let Some(fresh) = self.app.catalog()
			&& fresh.epoch != self.catalog.epoch
			&& fresh.home().is_some()
		{
			// A BEGIN no node has seen yet has read nothing: its transaction starts on the new one.
			if self.pinned.is_some() || self.tx_status != b'I' {
				self.moved_in_tx = true;
			}
			self.home_id = fresh.home().map(|n| n.id).unwrap_or(self.home_id);
			let old = std::mem::replace(&mut self.catalog, fresh);
			self.opened_by.get_or_insert(old);
		}
		self.close_left_behind();
	}

	/// Closes what this session has open to a server that the newer catalog has at another address (`node.failover`:
	/// it is another server now) or not at all; the next statement dials the new address. What it has set aside too:
	/// nobody else could take it, and it would keep its place at that address (`gate.rs`) from a server added there
	/// later. Not inside a transaction, which fails as it would have: then after its end.
	fn close_left_behind(&mut self) {
		if self.tx_status != b'I' || self.pinned.is_some() {
			return;
		}
		let Some(old) = self.opened_by.take() else {
			return;
		};
		let new = self.catalog.clone();
		let stays = |id: &NodeId| match (old.nodes.get(id), new.nodes.get(id)) {
			// `node.remove` keeps the server's row.
			(_, Some(b)) if b.state == crate::catalog::NodeState::Removed => false,
			(Some(a), Some(b)) => a.host == b.host && a.port == b.port && a.dbname == b.dbname,
			(Some(_), None) => false,
			(None, _) => true,
		};
		self.conns.retain(|id, _| stays(id));
		self.parked.retain(|(id, _)| stays(id));
	}

	/// Plans a batch. Anything that reads or changes the transaction's state waits for the
	/// batches still on their way back first: their ReadyForQuery is what says whether a
	/// transaction is open, and on which nodes.
	async fn plan(&mut self, batch: &[Message]) -> Result<Plan, WireError> {
		let p = self.plan_settled(batch).await?;
		Ok(match self.unreachable(&p) {
			Some(r) => Plan::Refuse(r),
			None => p,
		})
	}

	/// A schema change that reaches every node, or a role change, on a copy's router: refused,
	/// since only the home's router makes them. None on the home's own router.
	fn copy_refusal(&self) -> Option<route::Refusal> {
		(self.app.config.catalog == CatalogMode::Route).then(|| route::Refusal {
			code: route::NOT_ACROSS_NODES,
			message: "schema and role changes go through the home's router, not a copy's".into(),
			hint: "Run it through the project's home router.".into(),
		})
	}

	/// A plan that needs a node this copy's router was not given an address for: refused before
	/// anything is sent, since the node is never dialled at the catalog's address.
	fn unreachable(&self, p: &Plan) -> Option<route::Refusal> {
		if self.app.config.catalog != CatalogMode::Route {
			return None;
		}
		let nodes: Vec<NodeId> = match p {
			Plan::Node { node, .. } => vec![*node],
			Plan::Fanout(f) => f.nodes.clone(),
			Plan::Copy { nodes, .. } => nodes.clone(),
			Plan::Gather { nodes, on, .. } => nodes.iter().chain(on).copied().collect(),
			// A join may read from, and copy rows to, any node that holds rows.
			Plan::Join { .. } => crate::twopc::writable_nodes(&self.catalog),
			Plan::EndTx { .. }
			| Plan::Job(_)
			| Plan::NeedIndexOwners(_)
			| Plan::Local
			| Plan::Later
			| Plan::Refuse(_) => Vec::new(),
		};
		nodes.into_iter().find_map(|id| {
			let n = self.node_of(id)?;
			let e = self.app.config.address_of(&n).err()?;
			Some(route::Refusal {
				code: NOT_GIVEN,
				message: e,
				hint: "The copy reaches the node once it is made again with it; until then, run this through the project's home router.".into(),
			})
		})
	}

	/// Later, when the plan depends on the batches still on their way back. It is not waited for here: their answers,
	/// however large, go on to the client meanwhile.
	async fn plan_settled(&mut self, batch: &[Message]) -> Result<Plan, WireError> {
		let mut p = self.plan_once(batch).await?;
		if let Plan::NeedIndexOwners(names) = &p {
			if let Some(e) = self.learn_index_owners(names.clone()).await? {
				return Ok(Plan::Refuse(as_refusal(&e)));
			}
			p = self.plan_once(batch).await?;
			if let Plan::NeedIndexOwners(names) = &p {
				// Indexes the home node does not have: the statement fails there as it should.
				for n in names.clone() {
					self.index_owners.insert(n.clone(), n);
				}
				p = self.plan_once(batch).await?;
			}
		}
		if let Plan::Refuse(r) = &p
			&& let Some(sql) = self.joinable(batch, r)
		{
			p = Plan::Join {
				sql,
				why: r.clone(),
			};
		}
		if self.inflight.is_empty() || !self.depends_on_tx(&p, batch) {
			return Ok(p);
		}
		self.put_back = true;
		Ok(Plan::Later)
	}

	fn depends_on_tx(&self, p: &Plan, batch: &[Message]) -> bool {
		let plain = matches!(p, Plan::Node { join: false, begin: None, sessions, tx_verbs, .. }
			if sessions.is_empty() && tx_verbs.is_empty());
		if !plain
			|| self.pinned.is_some()
			|| self.tx_status != b'I'
			|| !self.participants.is_empty()
		{
			return true;
		}
		batch.iter().any(|m| {
			let sql = match m.tag {
				b'Q' => cstr(&m.body),
				b'P' => parse_parse(&m.body).map(|(_, s)| s).unwrap_or_default(),
				_ => return false,
			};
			self.analyze(&sql)
				.as_ref()
				.as_ref()
				.map_or(true, |v| v.iter().any(|s| s.tx.is_some()))
		})
	}

	async fn plan_once(&mut self, batch: &[Message]) -> Result<Plan, WireError> {
		self.refresh_settings().await;
		self.refresh_catalog();
		if self.search_path_dirty && self.inflight.is_empty() && self.may_ask_path(batch) {
			self.refresh_search_path().await?;
		}
		let mut acc = Acc::default();
		// Statements this batch parses, for its own Binds (they reach self.statements only when
		// the batch is sent).
		let mut parsed_here: HashMap<String, (String, Vec<u8>)> = HashMap::new();
		let mut bound_here: Vec<String> = Vec::new();

		// Messages whose statements name chunk tables: (message, its new text).
		let mut due: Vec<(usize, String)> = Vec::new();
		// The nodes of the portals this batch closes.
		let mut closed: Vec<NodeId> = Vec::new();
		for (mi, m) in batch.iter().enumerate() {
			acc.msg = mi;
			let analysed: Option<(Arc<Analysed>, Vec<ParamValue>)> = match m.tag {
				b'Q' => {
					let sql = cstr(&m.body);
					Some((self.analyze(&sql), Vec::new()))
				}
				b'P' => {
					let (name, sql) = parse_parse(&m.body)?;
					if crate::parse::row_too_long(&sql) {
						return Ok(Plan::Refuse(row_too_long()));
					}
					parsed_here.insert(name, (sql, m.body.clone()));
					None
				}
				b'B' => {
					let (portal, stmt, params) = parse_bind(&m.body)?;
					bound_here.push(portal);
					// An unknown statement: the node will say it does not exist.
					let known: Option<(&str, std::borrow::Cow<[u32]>)> = parsed_here
						.get(&stmt)
						.map(|(s, b)| {
							(
								s.as_str(),
								std::borrow::Cow::Owned(parse_param_types(b).unwrap_or_default()),
							)
						})
						.or_else(|| {
							self.statements.get(&stmt).map(|p| {
								(
									p.sql.as_str(),
									std::borrow::Cow::Borrowed(p.types.as_slice()),
								)
							})
						});
					match known {
						Some((sql, declared)) => {
							// A parameter whose type the Parse declared is that type's value.
							let params = params
								.into_iter()
								.enumerate()
								.map(|(i, p)| match declared.get(i) {
									Some(&oid) if oid != 0 && p != ParamValue::Null => {
										ParamValue::Declared(oid, Box::new(p))
									}
									_ => p,
								})
								.collect();
							Some((self.analyze(sql), params))
						}
						None => None,
					}
				}
				b'E' | b'D' | b'C' => {
					// A portal from an earlier batch: its node is a target. One this batch binds
					// is the Bind's, wherever the old one of that name was.
					if let Some(name) = portal_ref(m)
						&& !bound_here.contains(&name)
						&& let Some(n) = self.portals.get(&name)
					{
						match m.tag {
							b'C' => closed.push(*n),
							_ => acc.targets.push(*n),
						}
					}
					None
				}
				_ => None,
			};
			let Some((result, params)) = analysed else {
				continue;
			};
			match &*result {
				Ok(stmts) => {
					if let Some(r) = self.consider(&mut acc, stmts, &params) {
						return Ok(Plan::Refuse(r));
					}
					if acc.rewrites.iter().any(|r| r.0 == mi) {
						let text: Vec<&str> = stmts
							.iter()
							.enumerate()
							.map(|(si, st)| {
								acc.rewrites
									.iter()
									.find(|r| r.0 == mi && r.1 == si)
									.map_or(st.sql.as_str(), |r| r.2.as_str())
							})
							.collect();
						due.push((mi, text.join(";\n")));
					}
				}
				Err(AnalyzeError::Unsupported(msg)) => {
					return Ok(Plan::Refuse(route::Refusal {
						code: route::NOT_ACROSS_NODES,
						message: msg.clone(),
						hint: "Rewrite the statement without it, or pin it to one distribution key value."
							.into(),
					}));
				}
				// One server would run it as well, and what it sets there wouldn't be known.
				Err(AnalyzeError::Syntax(said, _)) if said == crate::parse::ROW_TOO_LONG => {
					return Ok(Plan::Refuse(row_too_long()));
				}
				Err(AnalyzeError::Syntax(_, pieces)) => {
					// The home node decides: a real syntax error is its error to give; a statement
					// it accepts and Lepis cannot read is refused rather than guessed at.
					if self.catalog.nodes.len() > 1 {
						let sql = match m.tag {
							b'Q' => cstr(&m.body),
							_ => {
								let (_, stmt, _) = parse_bind(&m.body)?;
								parsed_here
									.get(&stmt)
									.map(|(sql, _)| sql.clone())
									.or_else(|| self.statements.get(&stmt).map(|p| p.sql.clone()))
									.unwrap_or_default()
							}
						};
						if let Some(r) = self.unreadable(&sql).await? {
							return Ok(Plan::Refuse(r));
						}
					}
					// It runs there as it is. What it does to the session and the transaction is noted all the
					// same; nothing is refused for a part of it.
					acc.tx_verbs.extend(pieces.iter().filter_map(|s| s.tx));
					acc.sessions.extend(
						(pieces.iter()).filter_map(|s| s.session.map(|v| (v, s.sql.clone()))),
					);
					acc.statements += 1;
					acc.targets.push(self.pinned.unwrap_or(self.home()));
				}
			}
		}

		// A driver that read in parts closes its portal in the batch that ends the transaction (pgJDBC with a
		// fetch size). The end of one on several nodes closes it on each: that is still an end sent alone.
		let end_alone = self.participants.len() > 1
			&& matches!(acc.tx_verbs[..], [TxVerb::Commit | TxVerb::Rollback])
			&& acc.statements == 0
			&& acc.sessions.is_empty()
			&& acc.targets.is_empty();
		if !end_alone {
			acc.targets.append(&mut closed);
		}

		// A catalog this router cannot confirm is current (live.rs `Freshness`): a statement that
		// reads or writes user tables is refused before anything reaches a node, inside a
		// transaction as outside (`refuse` has the transaction's node raise it). 57P03 is what
		// Postgres itself answers while it cannot serve yet (starting up, or in recovery): the
		// statement is not at fault and may be sent again later. Not 40001, which tells a client
		// to retry the transaction at once, a tight loop for as long as the home node is away.
		if acc.data
			&& let Some(age) = self.app.freshness.stale_at(std::time::Instant::now())
		{
			return Ok(Plan::Refuse(route::Refusal {
				code: CATALOG_STALE,
				message: format!(
					"this router has not reached the home node for {} s, so its catalog of where rows live may be out of date",
					age.as_secs()
				),
				hint: "Try again once the home node answers; the router resumes by itself.".into(),
			}));
		}

		let Acc {
			mut targets,
			tx_verbs,
			sessions,
			data,
			statements,
			gathers,
			explains,
			fanouts,
			off_home,
			jobs,
			roles,
			index_owners,
			copies,
			claim,
			msg: _,
			rewrites: _,
		} = acc;
		self.rewrites_due = due;
		self.claim_due = claim;
		self.roles_due.clear();
		if let Some((nodes, sql)) = copies.first() {
			if copies.len() > 1 || statements > 1 || !sessions.is_empty() || !tx_verbs.is_empty() {
				return Ok(Plan::Refuse(route::Refusal {
					code: route::NOT_ACROSS_NODES,
					message: "a COPY across nodes must be sent on its own".into(),
					hint: "Send the COPY as a statement of its own.".into(),
				}));
			}
			if let Some(r) = self.gather_refusal(batch) {
				return Ok(Plan::Refuse(r));
			}
			// A Parse or Describe of the COPY alone is the home node's to answer; the COPY runs
			// at its Execute.
			if batch.iter().any(|m| matches!(m.tag, b'Q' | b'E')) {
				return Ok(Plan::Copy {
					nodes: nodes.clone(),
					sql: sql.clone(),
				});
			}
			targets.push(self.home());
		}
		if !index_owners.is_empty() {
			return Ok(Plan::NeedIndexOwners(index_owners));
		}
		if let Some(sql) = jobs.first() {
			if jobs.len() > 1 || statements > 1 || !sessions.is_empty() || !tx_verbs.is_empty() {
				return Ok(Plan::Refuse(route::Refusal {
					code: route::NOT_ACROSS_NODES,
					message: "a schema change that runs node by node must be sent on its own"
						.into(),
					hint:
						"Send it as a statement of its own, not in one string or batch with others."
							.into(),
				}));
			}
			if self.in_tx() {
				return Ok(Plan::Refuse(route::Refusal {
					code: "25001",
					message: "this statement cannot run inside a transaction block".into(),
					hint: "Run it outside the transaction block.".into(),
				}));
			}
			if let Some(r) = self.shape_refusal(batch) {
				return Ok(Plan::Refuse(r));
			}
			return Ok(Plan::Job(sql.clone()));
		}
		self.roles_due = roles;
		for sql in &off_home {
			if let Some(r) = self.sequence_refusal(sql).await? {
				return Ok(Plan::Refuse(r));
			}
		}
		if let Some(f) = fanouts.first() {
			if fanouts.len() > 1 || statements > 1 || !sessions.is_empty() || !tx_verbs.is_empty() {
				return Ok(Plan::Refuse(route::Refusal {
					code: route::NOT_ACROSS_NODES,
					message: "a write to several nodes must be sent on its own".into(),
					hint:
						"Send it as a statement of its own, not in one string or batch with others."
							.into(),
				}));
			}
			if let Some(r) = self.shape_refusal(batch) {
				return Ok(Plan::Refuse(r));
			}
			if self.participants.len() > 1 && self.tx_status == b'E' {
				return Ok(Plan::Refuse(route::Refusal {
					code: "25P02",
					message: "this transaction has already failed on one of its nodes; nothing more runs in it".into(),
					hint: "End it with ROLLBACK.".into(),
				}));
			}
			if self.pinned.is_some() && self.moved_in_tx {
				return Ok(Plan::Refuse(route::Refusal {
					code: "40001",
					message: "the rows this statement needs moved to another node while the transaction ran".into(),
					hint: "Retry the transaction.".into(),
				}));
			}
			if self.pinned.is_some()
				&& f.nodes.iter().any(|n| !self.participants.contains(n))
				&& let Some(r) = self.join_refusal()
			{
				return Ok(Plan::Refuse(r));
			}
			return Ok(Plan::Fanout(f.clone()));
		}
		// A read across nodes is answered by Lepis from every node's answer (scatter.rs). It runs
		// alone, outside a transaction; an EXPLAIN on one node takes the same path when it can.
		if let Some((nodes, sql)) = gathers.first() {
			if gathers.len() > 1 || statements > 1 || !sessions.is_empty() || !tx_verbs.is_empty() {
				return Ok(Plan::Refuse(route::Refusal {
					code: route::NOT_ACROSS_NODES,
					message: "a query that reads several nodes must be sent on its own".into(),
					hint: "Send it as a query of its own, not in one string or batch with other statements.".into(),
				}));
			}
			if let Some(r) = self.gather_refusal(batch) {
				return Ok(Plan::Refuse(r));
			}
			return Ok(Plan::Gather {
				nodes: nodes.clone(),
				sql: sql.clone(),
				on: Vec::new(),
			});
		}
		if let [(n, sql)] = explains.as_slice()
			&& statements == 1
			&& sessions.is_empty()
			&& tx_verbs.is_empty()
			&& self.gather_refusal(batch).is_none()
		{
			return Ok(Plan::Gather {
				nodes: vec![*n],
				sql: sql.clone(),
				on: Vec::new(),
			});
		}
		targets.sort();
		targets.dedup();
		let node = match targets.as_slice() {
			[] => None,
			[n] => Some(*n),
			_ => {
				return Ok(Plan::Refuse(route::Refusal {
					code: route::NOT_ACROSS_NODES,
					message:
						"these statements belong to different nodes and cannot run together yet"
							.into(),
					hint: "Send the statements for each distribution key value in a batch of their own."
						.into(),
				}));
			}
		};
		// A transaction on several nodes ends through Lepis (two-phase commit), alone in its batch.
		let ends = tx_verbs
			.iter()
			.find(|v| matches!(v, TxVerb::Commit | TxVerb::Rollback))
			.copied();
		let multi = self.participants.len() > 1;
		// Another server than the transaction's: an end sent there with something else would end it there alone,
		// and what it wrote before would be lost though the client is told COMMIT.
		let elsewhere = matches!((self.pinned, node), (Some(p), Some(n)) if p != n);
		// Something is sent with the end, also what names no table or runs a portal.
		let more = node.is_some() || statements > 0 || !sessions.is_empty() || tx_verbs.len() > 1;
		// Nothing to run in a transaction that failed (a Sync of its own, a statement closed, an empty
		// string): that is no error, and Lepis answers, for one of its nodes may not have failed. An empty
		// statement that is bound is one, in Postgres.
		let nothing = statements == 0
			&& !data && tx_verbs.is_empty()
			&& sessions.is_empty()
			&& node.is_none();
		if self.tx_status == b'E'
			&& ((batch.iter()).all(|m| matches!(m.tag, b'C' | b'S' | b'H'))
				|| nothing && (batch.iter()).all(|m| m.tag == b'Q') && self.begun(batch).is_some())
		{
			return Ok(Plan::Local);
		}
		// A transaction that failed on its only server: Postgres knows what still runs in it. Its end alone
		// goes on below, and after one in the same batch only what that server has may follow.
		if self.tx_status == b'E'
			&& !multi && let Some(p) = self.pinned
			&& match ends {
				None => true,
				Some(_) => {
					node.is_none_or(|n| n == p)
						&& (more || (self.batch_runs(batch).iter()).any(|sql| analyze::chains(sql)))
				}
			} {
			return Ok(Plan::Node {
				node: p,
				sessions,
				tx_verbs,
				begin: None,
				join: false,
			});
		}
		if tx_verbs.contains(&TxVerb::Other)
			&& (multi
				|| elsewhere
					&& self
						.batch_runs(batch)
						.iter()
						.any(|sql| analyze::prepares(sql)))
		{
			return Ok(Plan::Refuse(route::Refusal {
				code: route::NOT_ACROSS_NODES,
				message: "savepoints and PREPARE TRANSACTION in a transaction across several nodes are not supported".into(),
				hint: "Keep a transaction with savepoints to the distribution key values of one node.".into(),
			}));
		}
		if (multi || elsewhere || self.tx_status == b'E')
			&& let Some(v) = ends
		{
			if more {
				return Ok(Plan::Refuse(route::Refusal {
					code: route::NOT_ACROSS_NODES,
					message: "COMMIT or ROLLBACK of a transaction across several nodes must be sent on its own".into(),
					hint: "Send COMMIT (or ROLLBACK) as a statement of its own.".into(),
				}));
			}
			if (self.batch_runs(batch).iter()).any(|sql| analyze::chains(sql)) {
				return Ok(Plan::Refuse(route::Refusal {
					code: route::NOT_ACROSS_NODES,
					message:
						"COMMIT AND CHAIN of a transaction across several nodes is not supported"
							.into(),
					hint: "COMMIT, then BEGIN again.".into(),
				}));
			}
			return Ok(Plan::EndTx {
				commit: v == TxVerb::Commit,
			});
		}
		// In a transaction across nodes that failed, everything but its end fails as Postgres
		// fails it.
		if self.tx_status == b'E' && (multi || !tx_verbs.contains(&TxVerb::Other)) {
			return Ok(Plan::Refuse(route::Refusal {
				code: "25P02",
				message: "this transaction has already failed on one of its nodes; nothing more runs in it".into(),
				hint: "End it with ROLLBACK.".into(),
			}));
		}
		let mut join = false;
		if let (Some(p), Some(n)) = (self.pinned, node)
			&& p != n && !self.participants.contains(&n)
			&& !self.moved_in_tx
			&& self.tx_status == b'T'
		{
			if let Some(r) = self.join_refusal() {
				return Ok(Plan::Refuse(r));
			}
			join = true;
		}
		// After the catalog moved, a statement for any node but the last one is refused: the
		// transaction's other nodes hold snapshots taken under the old ownership.
		if let (Some(p), Some(n)) = (self.pinned, node)
			&& p != n && !join
			&& (self.moved_in_tx || !self.participants.contains(&n))
		{
			if self.moved_in_tx {
				return Ok(Plan::Refuse(route::Refusal {
					code: "40001",
					message: "the rows this statement needs moved to another node while the transaction ran".into(),
					hint: "Retry the transaction.".into(),
				}));
			}
			return Ok(Plan::Refuse(route::Refusal {
				code: route::NOT_ACROSS_NODES,
				message: "this transaction already uses another node".into(),
				hint: "Keep a transaction to the distribution key values of one node, or run the other statements outside it.".into(),
			}));
		}

		match (node, self.pinned) {
			(Some(n), _) => Ok(Plan::Node {
				node: n,
				sessions,
				tx_verbs,
				begin: self.unbound_begin.clone(),
				join,
			}),
			(None, Some(p)) => Ok(Plan::Node {
				node: p,
				sessions,
				tx_verbs,
				begin: None,
				join: false,
			}),
			(None, None)
				if statements == 0
					&& !data && !tx_verbs.is_empty()
					&& sessions.is_empty()
					&& self.begun(batch).is_some() =>
			{
				// Only transaction control, with no node yet: Lepis answers. Not a statement that
				// names no table, in the batch with its BEGIN (pgJDBC's way): that has rows to return.
				Ok(Plan::Local)
			}
			(None, None) => {
				let home = self.home();
				Ok(Plan::Node {
					node: home,
					sessions,
					tx_verbs,
					begin: self.unbound_begin.clone(),
					join: false,
				})
			}
		}
	}

	async fn execute(&mut self, plan: Plan, batch: Vec<Message>) -> Result<(), WireError> {
		match plan {
			Plan::Refuse(r) => self.refuse(r, &batch).await,
			Plan::Gather { nodes, sql, on } => self.gather(nodes, sql, on, batch).await,
			Plan::Join { sql, why } => self.answer_join(sql, batch, why).await,
			Plan::EndTx { commit } => self.end_tx(commit, &batch).await,
			Plan::Fanout(f) => {
				let ddl = f.ddl;
				let r = self.fanout(f, batch).await;
				if ddl {
					self.app.schema_changed.notify_one();
				}
				r
			}
			Plan::Job(sql) => self.job(sql, batch).await,
			Plan::Copy { nodes, sql } => self.copy_start(nodes, sql, batch).await,
			Plan::NeedIndexOwners(_) => unreachable!("plan() answers it"),
			Plan::Later => unreachable!("it was put back"),
			Plan::Local => {
				self.note_begun(&batch);
				let status = self.tx_status_now();
				self.local(&batch, status)
			}
			Plan::Node {
				node,
				sessions,
				tx_verbs,
				begin,
				join,
			} => {
				if join {
					if let Some(r) = self.join(node).await? {
						return self.refuse(r, &batch).await;
					}
				} else {
					self.ensure_conn(node).await?;
					self.catch_up_sets(node).await?;
					self.catch_up_tx(node).await?;
				}
				if let Some(b) = begin {
					self.unbound_begin = None;
					self.tx_begin = Some(b.clone());
					self.internal(node, &b).await?;
				}
				// A query's text may be long, and is not read again.
				let runs = if tx_verbs.is_empty() && sessions.is_empty() {
					Vec::new()
				} else {
					self.batch_runs(&batch)
				};
				// What stands of it is noted when it was answered; nothing else is under way (`depends_on_tx`).
				let before = (self.settled_later(&batch, &tx_verbs, &sessions))
					.map(|steps| (steps, (self.pending_sets.clone(), self.saves.clone())));
				let opens_tx = runs.iter().any(|sql| {
					(pieces::known(&self.analyze(sql)).iter()).any(|s| s.tx == Some(TxVerb::Begin))
				});
				let in_tx = self.pinned.is_some() || self.tx_status != b'I' || opens_tx;
				// What the transaction needs replayed on a node it joins later: its BEGIN, its
				// SETs; and whether it used a savepoint (which no join could follow).
				let noted_from = self.sets.len();
				let mut set = sessions.iter();
				for sql in &runs {
					let a = self.analyze(sql);
					for s in pieces::known(&a) {
						match s.tx {
							Some(TxVerb::Begin) if self.tx_begin.is_none() => {
								self.tx_begin = Some(s.sql.clone());
							}
							Some(TxVerb::Other) if in_tx => {
								self.tx_savepoint = true;
								self.note_savepoint(&s.sql);
							}
							Some(TxVerb::Commit) => self.committing = true,
							_ => {}
						}
						if s.session.is_some()
							&& let Some((verb, sql)) = set.next()
						{
							self.note_set(node, verb, sql, in_tx);
						}
					}
				}
				self.noted = self.noted_since(noted_from);
				if let Some((steps, before)) = before {
					self.note_batch(node, steps, before, noted_from);
				}
				let next = self.next_block(&runs);
				let rolls_back = tx_verbs.contains(&TxVerb::Rollback);
				self.forward(node, batch, rolls_back, next).await?;
				self.copy_roles().await
			}
		}
	}

	/// Sends a client batch to its node, re-parsing statements the node does not hold.
	async fn forward(
		&mut self,
		node: NodeId,
		batch: Vec<Message>,
		rolls_back: bool,
		mut next: Option<Block>,
	) -> Result<(), WireError> {
		self.retarget_cancel(node);
		let mut out: Vec<Message> = Vec::with_capacity(batch.len());
		let mut swallow = VecDeque::new();
		let mut syncs = 0usize;
		let owed: Vec<String> =
			std::mem::take(&mut self.conns.get_mut(&node).expect("ensured").closes_owed);
		for name in owed {
			out.push(Body::new().byte(b'S').cstr(&name).message(b'C'));
			swallow.push_back(true);
		}
		let binds = std::mem::take(&mut self.bind_rewrites);
		for (mi, m) in batch.into_iter().enumerate() {
			match m.tag {
				b'B' if binds.contains_key(&mi) => {
					// A statement on a chunked table bound to one chunk: its per-chunk copy, parsed
					// on this node once per generation, under a name of Lepis's own.
					let (portal, stmt) = bind_names(&m.body)?;
					let Some(p) = self.statements.get(&stmt) else {
						out.push(m);
						continue;
					};
					let sql = &binds[&mi];
					let name = derived_name(p.generation, sql);
					let conn = self.conns.get_mut(&node).expect("ensured");
					if conn.prepared.get(&name) != Some(&p.generation) {
						out.push(parse_message_named(&name, sql, &p.types));
						swallow.push_back(true);
						conn.prepared.insert(name.clone(), p.generation);
						let list = self.derived.entry(stmt.clone()).or_default();
						if !list.contains(&name) {
							list.push(name.clone());
						}
					}
					self.portals.insert(portal, node);
					out.push(Message::new(b'B', rename_bind(&m.body, &name)));
				}
				b'P' => {
					let (name, sql) = parse_parse(&m.body)?;
					self.forget_derived(&name);
					self.generation += 1;
					self.statements.insert(
						name.clone(),
						Prepared {
							generation: self.generation,
							types: parse_param_types(&m.body).unwrap_or_default(),
							body: m.body.clone(),
							sql,
						},
					);
					let g = self.generation;
					self.conns
						.get_mut(&node)
						.expect("ensured")
						.prepared
						.insert(name, g);
					swallow.push_back(false);
					out.push(m);
				}
				b'B' | b'D' => {
					let (portal, stmt) = if m.tag == b'B' {
						let (portal, stmt) = bind_names(&m.body)?;
						(Some(portal), Some(stmt))
					} else if m.body.first() == Some(&b'S') {
						(None, Some(cstr(&m.body[1..])))
					} else {
						(None, None)
					};
					if let Some(stmt) = stmt
						&& let Some(p) = self.statements.get(&stmt)
					{
						let conn = self.conns.get_mut(&node).expect("ensured");
						if conn.prepared.get(&stmt) != Some(&p.generation) {
							out.push(Message::new(b'P', p.body.clone()));
							swallow.push_back(true);
							conn.prepared.insert(stmt, p.generation);
						}
					}
					if let Some(portal) = portal {
						self.portals.insert(portal, node);
					}
					out.push(m);
				}
				b'C' => {
					if m.body.first() == Some(&b'S') {
						self.close_statement(&cstr(&m.body[1..]), Some(node));
					}
					swallow.push_back(false);
					out.push(m);
				}
				b'S' | b'Q' | b'F' => {
					if m.tag == b'Q' {
						// A simple query replaces the node's unnamed statement.
						self.conns
							.get_mut(&node)
							.expect("ensured")
							.prepared
							.remove("");
					}
					syncs += 1;
					out.push(m);
				}
				_ => out.push(m),
			}
		}
		self.send(node, &out).await?;
		let mut noted = self.noted.take();
		let mut set_and_ended = self.in_one_batch.take();
		// One InFlight per Sync / Query; the swallow list belongs to the first.
		for i in 0..syncs {
			self.inflight.push_back(InFlight {
				node,
				owner: Owner::Client,
				swallow: if i == 0 {
					std::mem::take(&mut swallow)
				} else {
					VecDeque::new()
				},
				rolls_back,
				next: next.take(),
				noted: noted.take(),
				failed: false,
				completed: 0,
				set_and_ended: set_and_ended.take(),
				retry: None,
				replan: None,
				sent: std::time::Instant::now(),
			});
		}
		Ok(())
	}

	/// A refusal a move caused, as the 40001 the client is told (`fence_refusal_as_retry`,
	/// `shell_refusal_as_retry`), and whether it was one: such a statement in a transaction of
	/// its own runs again where its rows are now (`Replan`) instead.
	/// A cancel is one only when the switch did it (`ended_by`): what its client, the owner or a timeout ended has ended.
	fn moved_refusal(&self, m: Message, by: EndedBy) -> (Message, bool) {
		if m.tag != b'E' {
			return (m, false);
		}
		let was = ended::code_of(&m);
		let m = self.shell_refusal_as_retry(fence_refusal_as_retry(m), by);
		// The server couldn't be asked: told as a retry, and nothing runs again by itself.
		let moved = by != EndedBy::Unknown
			&& was.as_deref() != Some("40001")
			&& ended::code_of(&m).as_deref() == Some("40001");
		(m, moved)
	}

	/// An INSERT a shell refused (`lepis_shell_insert`) that this session sent under an older
	/// catalog than the router has now: the table became chunked while it was on its way (the
	/// cutover's in-flight case), so it is a 40001 the client retries, as a moved range's write is.
	/// Under a current catalog it stays what it is: node-local SQL writing the shell.
	fn shell_refusal_as_retry(&self, m: Message, by: EndedBy) -> Message {
		if m.tag != b'E' {
			return m;
		}
		let fields = wire::parse_error_fields(&m.body);
		let get = |k: u8| {
			fields
				.iter()
				.find(|(x, _)| *x == k)
				.map(|(_, v)| v.as_str())
		};
		// The shell's refusal; a chunk table renamed away by a cutover (`42P01` naming `_cNNN`);
		// a statement the cutover cancelled because it waited on the pause.
		let shell = get(b'C') == Some("23514") && get(b'n') == Some(chunk::SHELL_CONSTRAINT);
		let renamed = get(b'C') == Some("42P01")
			&& get(b'M').is_some_and(|m| names_chunk_of(m, &self.catalog.chunked));
		let cancelled = get(b'C') == Some("57014") && by != EndedBy::Other;
		if !(shell || renamed || cancelled) {
			return m;
		}
		let newer = self
			.app
			.catalog()
			.is_some_and(|c| c.epoch > self.catalog.epoch);
		// A chunk gone from where this catalog has it moved, whether or not the newer catalog has
		// reached this router: a write that met the rename first was told the table does not exist.
		// And a switch cancels a write that the newer catalog planned as well (`ended_by`).
		if !(newer || renamed || cancelled) {
			return m;
		}
		ErrorFields::error(
			"40001",
			"the table's chunks moved while this transaction ran; retry the transaction",
		)
		.message()
	}

	/// A Parse that Lepis answers itself: known to Lepis, held by no node yet. A later Bind parses it where it
	/// goes.
	fn remember(&mut self, parse: &Message) -> Result<(), WireError> {
		let (name, sql) = parse_parse(&parse.body)?;
		self.forget_derived(&name);
		self.generation += 1;
		for c in self.conns.values_mut() {
			c.prepared.remove(&name);
		}
		self.statements.insert(
			name,
			Prepared {
				generation: self.generation,
				types: parse_param_types(&parse.body).unwrap_or_default(),
				body: parse.body.clone(),
				sql,
			},
		);
		Ok(())
	}

	/// The client closed a statement. `told`, if any, is sent the Close itself; every other node that
	/// holds the statement owes one.
	fn close_statement(&mut self, name: &str, told: Option<NodeId>) {
		self.forget_derived(name);
		self.statements.remove(name);
		for (id, c) in self.conns.iter_mut() {
			if c.prepared.remove(name).is_some() && Some(*id) != told {
				c.closes_owed.push(name.to_string());
			}
		}
	}

	/// Closes, on every node that holds them, the per-chunk statements made from `stmt`.
	fn forget_derived(&mut self, stmt: &str) {
		let Some(names) = self.derived.remove(stmt) else {
			return;
		};
		for c in self.conns.values_mut() {
			for n in &names {
				if c.prepared.remove(n).is_some() {
					c.closes_owed.push(n.clone());
				}
			}
		}
	}

	/// Lepis's own statement on a node, its answers dropped. Waits for it.
	async fn internal(&mut self, node: NodeId, sql: &str) -> Result<(), WireError> {
		self.internal_ok(node, sql).await.map(|_| ())
	}

	/// `internal`, and whether the node ran it without an error.
	async fn internal_ok(&mut self, node: NodeId, sql: &str) -> Result<bool, WireError> {
		self.wait_idle().await?;
		self.send(node, &[wire::query(sql)]).await?;
		let conn = self.conns.get_mut(&node).expect("ensured");
		conn.prepared.remove("");
		let mut ok = true;
		loop {
			let m = conn.reader.next().await?;
			match m.tag {
				b'E' => ok = false,
				b'Z' => {
					let status = m.body.first().copied().unwrap_or(b'I');
					if status != b'I' {
						self.pinned = Some(node);
						self.tx_status = status;
					}
					return Ok(ok);
				}
				// A ParameterStatus is the client's to see (SET TimeZone replayed on a node).
				b'S' => put_message(&mut self.out, &m),
				_ => {}
			}
		}
	}

	/// Waits until every in-flight batch has been answered, relaying as usual.
	async fn wait_idle(&mut self) -> Result<(), WireError> {
		while let Some(f) = self.inflight.front() {
			let n = f.node;
			let m = self
				.conns
				.get_mut(&n)
				.expect("in flight")
				.reader
				.next()
				.await?;
			Box::pin(self.on_node(n, m)).await?;
		}
		Ok(())
	}

	async fn ensure_conn(&mut self, node: NodeId) -> Result<(), WireError> {
		if self.conns.contains_key(&node) {
			return Ok(());
		}
		if let Some(i) = self.parked.iter().position(|(n, _)| *n == node) {
			let (_, c) = self.parked.swap_remove(i);
			self.conns.insert(node, c);
			return Ok(());
		}
		let slot = match self.slot_for(node).await? {
			Turn::Taken => return Ok(()),
			Turn::Open(slot) => slot,
		};
		let n = self.node_of(node);
		let Some(n) = n else {
			return Err(WireError::Protocol(format!("{node} is not in the catalog")));
		};
		// A session kept through a planned switch of the home: its next transaction waits for the
		// new primary, as a login does.
		if n.home {
			crate::follow::hold(&self.app).await;
		}
		// Planning refused a statement for a node a copy's router was not given (`unreachable`);
		// this keeps it from ever being dialled.
		let address = self
			.app
			.config
			.address_of(&n)
			.map_err(WireError::Protocol)?;
		let tls = crate::tls::client_config(&address).map_err(WireError::Protocol)?;
		let mut params: Vec<(String, String)> = self
			.startup
			.iter()
			.filter(|(k, _)| k != "database")
			.cloned()
			.collect();
		params.push(("database".into(), n.dbname.clone()));
		let credential = ClientCredential::Key(self.secret.clone());
		let b = crate::left::Watch::node(&self.app, &n)
			.session(backend::connect(
				&address,
				tls.as_ref(),
				&params,
				credential,
			))
			.await
			.map_err(|e| WireError::Protocol(format!("{node}: {e}")))?;
		self.conns.insert(
			node,
			Conn {
				reader: FrameReader::of_server(b.stream),
				pid: b.pid,
				key: b.key,
				prepared: HashMap::new(),
				sets_applied: 0,
				sets_list: self.sets_list,
				closes_owed: Vec::new(),
				tx_applied: 0,
				slot,
				since: tokio::time::Instant::now(),
			},
		);
		Ok(())
	}

	/// A cancel from the client reaches the node this batch runs on.
	fn retarget_cancel(&mut self, node: NodeId) {
		if node == self.cancel_node {
			return;
		}
		let (Some(conn), Some(n)) = (self.conns.get(&node), self.node_of(node)) else {
			return;
		};
		let Ok(address) = self.app.config.address_of(&n) else {
			return;
		};
		let tls = self.tls_of(&address);
		self.app.cancels.retarget(
			self.cancel_pid,
			crate::cancel::Target {
				node: address,
				tls,
				pid: conn.pid,
				key: conn.key.clone(),
			},
		);
		self.cancel_node = node;
	}

	async fn send(&mut self, node: NodeId, msgs: &[Message]) -> Result<(), WireError> {
		let mut bytes = Vec::with_capacity(msgs.iter().map(|m| m.body.len() + 5).sum());
		for m in msgs {
			put_message(&mut bytes, m);
		}
		if !self.conns.contains_key(&node) {
			// A session given back to the pool between transactions: take one again.
			Box::pin(self.ensure_conn(node)).await?;
			Box::pin(self.catch_up_sets(node)).await?;
		}
		let c = self.conns.get_mut(&node).expect("ensured");
		c.reader.get_mut().write_all(&bytes).await?;
		c.reader.get_mut().flush().await?;
		Ok(())
	}

	// -----------------------------------------------------------------------------------------
	// Answers Lepis gives itself.

	/// Answers a batch of transaction control as Postgres would have.
	fn local(&mut self, batch: &[Message], status: u8) -> Result<(), WireError> {
		let failed = self.failed_here;
		let command_tag = |v: Option<TxVerb>, sql: &str| match v {
			Some(TxVerb::Commit) if failed => "ROLLBACK",
			v => command_tag(v, sql),
		};
		// Of the statement parsed last: a batch whose statements are run later never comes here.
		let mut tag = None;
		for m in batch {
			match m.tag {
				b'Q' => {
					let sql = cstr(&m.body);
					if let Ok(stmts) = &*self.analyze(&sql) {
						if stmts.is_empty() {
							let empty = Message::new(b'I', vec![]);
							self.out.extend_from_slice(&empty.encode());
						}
						for s in stmts {
							let tag = command_tag(s.tx, &s.sql);
							self.out
								.extend_from_slice(&Body::new().cstr(tag).message(b'C').encode());
						}
					}
					self.out
						.extend_from_slice(&Body::new().byte(status).message(b'Z').encode());
				}
				b'P' => {
					let (_, sql) = parse_parse(&m.body)?;
					tag = match &*self.analyze(&sql) {
						Ok(stmts) => stmts.first().map(|s| command_tag(s.tx, &s.sql)),
						Err(_) => None,
					};
					self.out
						.extend_from_slice(&Message::new(b'1', vec![]).encode());
				}
				b'B' => self
					.out
					.extend_from_slice(&Message::new(b'2', vec![]).encode()),
				b'D' => {
					if m.body.first() == Some(&b'S') {
						self.out.extend_from_slice(
							&Body::new()
								.bytes(&0u16.to_be_bytes())
								.message(b't')
								.encode(),
						);
					}
					self.out
						.extend_from_slice(&Message::new(b'n', vec![]).encode());
				}
				b'E' => {
					let done = match tag {
						Some(t) => Body::new().cstr(t).message(b'C'),
						None => Message::new(b'I', vec![]),
					};
					self.out.extend_from_slice(&done.encode());
				}
				b'C' => {
					if m.body.first() == Some(&b'S') {
						self.close_statement(&cstr(&m.body[1..]), None);
					}
					self.out
						.extend_from_slice(&Message::new(b'3', vec![]).encode());
				}
				b'S' => self
					.out
					.extend_from_slice(&Body::new().byte(status).message(b'Z').encode()),
				_ => {}
			}
		}
		if batch.is_empty() {
			self.out
				.extend_from_slice(&Body::new().byte(status).message(b'Z').encode());
		}
		Ok(())
	}

	async fn refuse(&mut self, r: route::Refusal, batch: &[Message]) -> Result<(), WireError> {
		let ends_with_sync = batch.last().is_some_and(|m| matches!(m.tag, b'S' | b'Q'));
		if let Some(node) = self.pinned {
			// The transaction's node raises it, so its transaction is aborted as the client
			// is told.
			let sql = format!(
				"do $lepis$ begin raise exception using errcode = {}, message = {}, hint = {}; end $lepis$",
				crate::catalog::quote_literal(r.code),
				crate::catalog::quote_literal(&r.message),
				crate::catalog::quote_literal(&r.hint),
			);
			let msgs = if batch.first().map(|m| m.tag) == Some(b'Q') {
				vec![wire::query(&sql)]
			} else {
				let mut v = vec![
					Body::new()
						.cstr("")
						.cstr(&sql)
						.bytes(&0u16.to_be_bytes())
						.message(b'P'),
					Body::new()
						.cstr("")
						.cstr("")
						.bytes(&0u16.to_be_bytes())
						.bytes(&0u16.to_be_bytes())
						.bytes(&0u16.to_be_bytes())
						.message(b'B'),
					Body::new().cstr("").i32(0).message(b'E'),
				];
				if ends_with_sync {
					v.push(Message::new(b'S', vec![]));
				} else {
					v.push(Message::new(b'H', vec![]));
				}
				v
			};
			self.send(node, &msgs).await?;
			self.conns
				.get_mut(&node)
				.expect("pinned")
				.prepared
				.remove("");
			if ends_with_sync {
				self.inflight.push_back(InFlight {
					node,
					owner: Owner::ErrorOnly,
					swallow: VecDeque::new(),
					rolls_back: false,
					next: None,
					noted: None,
					failed: false,
					completed: 0,
					set_and_ended: None,
					retry: None,
					replan: None,
					sent: std::time::Instant::now(),
				});
			}
			return Ok(());
		}
		let e = ErrorFields::error(r.code, r.message);
		let e = if r.hint.is_empty() {
			e
		} else {
			e.with_hint(r.hint)
		};
		self.out.extend_from_slice(&e.message().encode());
		self.fails_here(batch);
		if ends_with_sync {
			let status = self.tx_status_now();
			let status = if status == b'T' { b'E' } else { status };
			self.out
				.extend_from_slice(&Body::new().byte(status).message(b'Z').encode());
		} else {
			self.skip_until_sync = true;
		}
		Ok(())
	}

	// -----------------------------------------------------------------------------------------
	// Statements.

	/// A node address's TLS client configuration (none when it is not built: a cancel then goes
	/// in the clear, as it would have failed).
	fn tls_of(&self, address: &NodeAddress) -> Option<Arc<rustls::ClientConfig>> {
		let key = format!("{address}/{:?}", address.sslmode);
		if let Some(t) = self.tls.borrow().get(&key) {
			return t.clone();
		}
		let t = crate::tls::client_config(address).ok().flatten();
		self.tls.borrow_mut().insert(key, t.clone());
		t
	}

	/// The analysis of `sql` under the session's catalog and search_path, from the cache when it
	/// was made under the same ones.
	fn analyze(&self, sql: &str) -> Arc<Analysed> {
		let q = known::Asked::new(self.catalog.reading, &self.search_path, sql);
		if let Some(a) = self.known.borrow().get(q) {
			return a;
		}
		// What only reads has to be told apart where it may go to a replica.
		let reads = self.settings.read_replicas.is_empty();
		let unread = pieces::unread(sql, &self.catalog, &self.search_path, reads);
		let a = Arc::new(unread.map_or_else(
			|| analyze::analyze(sql, &self.catalog, &self.search_path),
			Ok,
		));
		self.known.borrow_mut().put(q, &a);
		a
	}

	/// Once nothing of the client's runs or waits, a long statement is remembered no more.
	fn at_rest(&mut self) {
		if self.inflight.is_empty() && self.queued.is_empty() {
			self.known.get_mut().at_rest();
		}
	}

	/// For SQL Lepis's parser rejected: asks the home node. Its error, if it has one, is the
	/// statement's error (forwarded as a refusal with the node's own code); if it accepts the
	/// statement, Lepis refuses, since it cannot tell where it belongs.
	async fn unreadable(&mut self, sql: &str) -> Result<Option<route::Refusal>, WireError> {
		self.wait_idle().await?;
		let home = self.home();
		let name = "lepis_syntax_check";
		let msgs = [
			Body::new()
				.cstr(name)
				.cstr(sql)
				.bytes(&0u16.to_be_bytes())
				.message(b'P'),
			Body::new().byte(b'S').cstr(name).message(b'C'),
			Message::new(b'S', vec![]),
		];
		self.send(home, &msgs).await?;
		let mut error: Option<Vec<(u8, String)>> = None;
		let conn = self.conns.get_mut(&home).expect("home");
		loop {
			let m = conn.reader.next().await?;
			match m.tag {
				b'E' => error = Some(wire::parse_error_fields(&m.body)),
				b'Z' => break,
				_ => {}
			}
		}
		Ok(Some(match error {
			Some(fields) => {
				let get = |k: u8| fields.iter().find(|(f, _)| *f == k).map(|(_, v)| v.clone()).unwrap_or_default();
				route::Refusal {
					code: Box::leak(get(b'C').into_boxed_str()),
					message: get(b'M'),
					hint: get(b'H'),
				}
			}
			None if crate::parse::parse(sql).is_err_and(|e| crate::parse::too_deep(&e)) => route::Refusal {
				code: crate::parse::TOO_DEEP_CODE,
				message: "This statement chains too many operations for Lepis to read, so it can't tell which server its \
				          tables are on."
					.into(),
				hint: "Split it into smaller statements.".into(),
			},
			None => route::Refusal {
				code: route::NOT_ACROSS_NODES,
				message: "Lepis cannot read this statement, so it cannot tell which node it belongs to".into(),
				hint: "Lepis's SQL parser is older than the node's; rewrite the statement without the newest syntax.".into(),
			},
		}))
	}

	/// Whether the path is asked for before `batch`. The question is a SELECT: in an open transaction it takes the
	/// snapshot, and what has to come before one (the transaction's level) is refused behind it. So it waits while
	/// nothing names a table, and a transaction that failed answers none. On one server all goes there whatever the path
	/// is; on several it is asked, and what comes too late then is refused.
	fn may_ask_path(&self, batch: &[Message]) -> bool {
		match self.tx_status {
			b'I' => return true,
			b'E' => return false,
			_ => {}
		}
		let mut parsed: HashMap<String, String> = HashMap::new();
		let mut quiet = Vec::new();
		for m in batch {
			let known = |name: &str| self.statements.get(name).map(|p| p.sql.clone());
			let sql = match m.tag {
				b'Q' => Some(cstr(&m.body)),
				b'P' => parse_parse(&m.body).ok().map(|(name, sql)| {
					parsed.insert(name, sql.clone());
					sql
				}),
				b'B' => (bind_names(&m.body).ok())
					.and_then(|(_, name)| parsed.get(&name).cloned().or_else(|| known(&name))),
				b'D' if m.body.first() == Some(&b'S') => {
					let name = cstr(&m.body[1..]);
					parsed.get(&name).cloned().or_else(|| known(&name))
				}
				// A portal was looked at when it was bound.
				b'D' | b'E' | b'C' | b'S' | b'H' => continue,
				_ => None,
			};
			match sql {
				Some(sql) => quiet.extend(takes_no_snapshot(&self.analyze(&sql))),
				None => quiet.push(false),
			}
		}
		match quiet.iter().position(|q| !q) {
			None => false,
			Some(0) => true,
			Some(_) => !self.catalog.one_server(),
		}
	}

	async fn refresh_search_path(&mut self) -> Result<(), WireError> {
		self.search_path_dirty = false;
		let node = self.pinned.unwrap_or(self.home());
		let msgs = [wire::query(
			"select array_to_string(current_schemas(false), ',')",
		)];
		self.send(node, &msgs).await?;
		let conn = self.conns.get_mut(&node).expect("ensured");
		conn.prepared.remove("");
		let mut value = None;
		loop {
			let m = conn.reader.next().await?;
			match m.tag {
				b'D' => {
					value = wire::parse_data_row(&m.body)?
						.into_iter()
						.next()
						.flatten()
						.map(|b| String::from_utf8_lossy(&b).into_owned());
				}
				b'Z' => break,
				_ => {}
			}
		}
		if let Some(v) = value {
			self.search_path = v
				.split(',')
				.filter(|s| !s.is_empty())
				.map(str::to_string)
				.collect();
		} else {
			// In a transaction that failed nobody is told: after it, then.
			self.search_path_dirty = true;
		}
		Ok(())
	}
}

// ---------------------------------------------------------------------------------------------
// Reads across nodes (Phase 2): one statement, every node it needs, one answer.
//
// The statement runs synchronously, with nothing else in flight: Lepis describes it on the home
// node (the client's columns, its parameters' types, and which of its functions are aggregates),
// plans the worker query (scatter.rs), sends the worker to every node at once and reads their
// answers, asks the home node to rank the values only it can order, and combines (merge.rs).
// Nothing reaches the client until the answer is whole, so an error is never preceded by part
// of an answer.

impl Router {
	/// Why a read across nodes cannot run in this batch, if it cannot: it must be alone (a simple
	/// Query, or one Bind and its Execute ending in Sync) and outside a transaction.
	fn gather_refusal(&self, batch: &[Message]) -> Option<route::Refusal> {
		if self.tx_status == b'E' {
			return Some(route::Refusal {
				code: "25P02",
				message: "this transaction has already failed on one of its nodes; nothing more runs in it".into(),
				hint: "End it with ROLLBACK.".into(),
			});
		}
		if self.pinned.is_some() && self.moved_in_tx {
			return Some(route::Refusal {
				code: "40001",
				message:
					"the rows this statement needs moved to another node while the transaction ran"
						.into(),
				hint: "Retry the transaction.".into(),
			});
		}
		if self.pinned.is_some()
			&& let Some(r) = self.join_refusal()
		{
			return Some(r);
		}
		self.shape_refusal(batch)
	}

	/// Why this batch is not one statement up to its Sync (a simple Query, or one Bind and its
	/// Execute), which is what Lepis answers itself from several nodes.
	fn shape_refusal(&self, batch: &[Message]) -> Option<route::Refusal> {
		let alone = || {
			route::Refusal {
			code: route::NOT_ACROSS_NODES,
			message: "a statement for several nodes must be the only one up to its Sync".into(),
			hint: "Send its Parse, Bind, Describe and Execute followed by Sync, with nothing else in between.".into(),
		}
		};
		match batch {
			[m] if m.tag == b'Q' => return None,
			[.., last] if last.tag == b'S' => {}
			_ => return Some(alone()),
		}
		let count = |t: u8| batch.iter().filter(|m| m.tag == t).count();
		if count(b'B') != 1
			|| count(b'E') != 1
			|| count(b'P') > 1
			|| count(b'S') != 1
			|| batch
				.iter()
				.any(|m| !matches!(m.tag, b'P' | b'B' | b'D' | b'E' | b'S'))
		{
			return Some(alone());
		}
		let execute = batch.iter().find(|m| m.tag == b'E')?;
		let (_, rest) = take_cstr(&execute.body).ok()?;
		if rest.get(..4).is_some_and(|b| b != [0, 0, 0, 0]) {
			return Some(route::Refusal {
				code: route::NOT_ACROSS_NODES,
				message:
					"fetching a read across several nodes a few rows at a time is not supported yet"
						.into(),
				hint: "Execute it without a row limit, or pin it to one distribution key value."
					.into(),
			});
		}
		None
	}

	async fn gather(
		&mut self,
		nodes: Vec<NodeId>,
		sql: String,
		on: Vec<NodeId>,
		batch: Vec<Message>,
	) -> Result<(), WireError> {
		let home = self.home();
		let simple = batch.first().map(|m| m.tag) == Some(b'Q');
		let parse = batch.iter().find(|m| m.tag == b'P').cloned();
		let bind = match batch.iter().find(|m| m.tag == b'B') {
			Some(m) => Some(BindMsg::parse(&m.body)?),
			None => None,
		};
		// The parameter types the client declared: on its Parse, here or earlier.
		let declared = match (&parse, &bind) {
			(Some(p), _) => parse_param_types(&p.body)?,
			(None, Some(b)) => match self.statements.get(&b.stmt) {
				Some(p) => parse_param_types(&p.body)?,
				None => Vec::new(),
			},
			_ => Vec::new(),
		};
		if let Some(p) = &parse {
			// Known to Lepis, held by no node yet: a later Bind parses it where it goes.
			let (name, sql) = parse_parse(&p.body)?;
			self.generation += 1;
			self.statements.insert(
				name.clone(),
				Prepared {
					generation: self.generation,
					types: parse_param_types(&p.body).unwrap_or_default(),
					body: p.body.clone(),
					sql,
				},
			);
			for c in self.conns.values_mut() {
				c.prepared.remove(&name);
			}
		}
		let params = bind.as_ref().map(BindMsg::values).unwrap_or_default();
		let result_formats = bind
			.as_ref()
			.map(|b| b.result_formats.clone())
			.unwrap_or_default();

		let mut all = nodes.clone();
		if !all.contains(&home) {
			all.push(home);
		}
		all.extend(on.iter().filter(|n| !nodes.contains(n)).copied());
		for n in &all {
			self.ensure_conn(*n).await?;
			self.catch_up_sets(*n).await?;
		}
		// Inside a transaction block the read runs in it, on every node it reads.
		if self.in_tx()
			&& let Some(r) = self.enter_tx(&nodes).await?
		{
			let o = Outcome::Failed {
				at_parse: false,
				error: refusal_message(r.code, &r.message, &r.hint),
			};
			self.answer(&batch, simple, None, o);
			return Ok(());
		}

		// 1. What the statement returns, from the home node.
		let explained = scatter::explained(&sql);
		let functions = if nodes.len() > 1 {
			scatter::functions(&sql)
		} else {
			Vec::new()
		};
		let shown = explained.as_deref().unwrap_or(&sql).to_string();
		let d = match self.describe(home, &shown, &declared, &functions).await? {
			Ok(d) => d,
			Err(e) => {
				self.answer(
					&batch,
					simple,
					None,
					Outcome::Failed {
						at_parse: true,
						error: e,
					},
				);
				return Ok(());
			}
		};
		let described = scatter::Described {
			names: d.fields.iter().map(|f| f.name.clone()).collect(),
			types: d.fields.iter().map(|f| f.oid).collect(),
		};
		let explain = explained.is_some();
		let shown_fields = if explain {
			vec![Field::text("QUERY PLAN")]
		} else {
			d.fields.clone()
		};

		// 2. The worker, on every node. Unchanged on one: EXPLAIN, whose rows are Lepis's own text, or a join
		// whose rows were all brought there, answered as the client asked for it.
		let (worker, formats, planned) = if nodes.len() == 1 {
			let formats = if explain {
				vec![0i16]
			} else {
				result_formats.clone()
			};
			(sql.clone(), formats, None)
		} else {
			// Planned once; if a compared column's type is unknown, the worker is described and
			// planned again, so a collation is asked for only where the type has one.
			let mut col_types: Option<Vec<u32>> = None;
			let mut pass = 0;
			let planned = loop {
				pass += 1;
				let ctx = scatter::Context {
					catalog: &self.catalog,
					search_path: &self.search_path,
					described: Some(&described),
					aggregates: &d.aggregates,
					params: &params,
					param_types: &d.params,
					result_formats: &result_formats,
					col_types: col_types.as_deref(),
					collatable: &self.collatable,
				};
				let p = scatter::plan(&sql, &ctx);
				match p {
					Ok(p) if p.needs_types && pass > 2 => {
						break Err(route::Refusal {
							code: route::NOT_ACROSS_NODES,
							message: "Lepis could not learn the types of the values it would compare across nodes".into(),
							hint: "Pin the query to one distribution key value.".into(),
						});
					}
					Ok(p) if p.needs_types => {
						if col_types.is_none() {
							match self.describe(home, &p.worker_sql, &d.params, &[]).await? {
								Ok(w) => col_types = Some(w.fields.iter().map(|f| f.oid).collect()),
								Err(e) => {
									self.answer(
										&batch,
										simple,
										Some((&d, &shown_fields)),
										Outcome::Failed {
											at_parse: false,
											error: e,
										},
									);
									return Ok(());
								}
							}
						}
						let unknown: Vec<u32> = col_types
							.iter()
							.flatten()
							.copied()
							.filter(|t| *t >= 16384 && !self.collatable.contains_key(t))
							.collect();
						if !unknown.is_empty() {
							self.learn_collatable(home, &unknown).await?;
						}
					}
					other => break other,
				}
			};
			// Every node it reads must have its own worker (scatter::per_node_workers), planned from
			// the same catalog as `nodes`; one without would read rows it does not own.
			let planned = planned.and_then(|p| {
				if !p.explain && nodes.iter().any(|n| p.worker_sql_for(*n).is_none()) {
					Err(route::Refusal {
						code: route::NOT_ACROSS_NODES,
						message:
							"Lepis could not limit each node to the rows it owns for this read"
								.into(),
						hint: "Pin the query to one distribution key value.".into(),
					})
				} else {
					Ok(p)
				}
			});
			match planned {
				Ok(p) => {
					let formats = if p.explain {
						vec![0]
					} else {
						p.formats.clone()
					};
					(p.worker_sql.clone(), formats, Some(p))
				}
				Err(r) => {
					if !explain && !self.in_join && !self.in_tx() && crate::join::answerable(&r) {
						return self.answer_join(sql, batch, r).await;
					}
					let e = refusal_message(r.code, &r.message, &r.hint);
					self.answer(
						&batch,
						simple,
						Some((&d, &shown_fields)),
						Outcome::Failed {
							at_parse: false,
							error: e,
						},
					);
					return Ok(());
				}
			}
		};
		if let Some(p) = &planned
			&& !explain
		{
			if !on.is_empty() {
				match self
					.gather_stream(
						&nodes,
						&on,
						p,
						&d,
						&shown_fields,
						bind.as_ref(),
						&result_formats,
						&batch,
						simple,
					)
					.await?
				{
					Streamed::Answered => return Ok(()),
					// A replica refused its worker as a write: the read runs again on the nodes.
					Streamed::Refused => self.wrote = true,
					// A replica broke: the same, and the session may read from replicas again.
					Streamed::Lost => {}
				}
			}
			self.gather_stream(
				&nodes,
				&nodes,
				p,
				&d,
				&shown_fields,
				bind.as_ref(),
				&result_formats,
				&batch,
				simple,
			)
			.await?;
			return Ok(());
		}
		let answers = match self
			.run_worker(&nodes, &worker, &d.params, bind.as_ref(), &formats)
			.await?
		{
			Ok(a) => a,
			Err(e) => {
				self.answer(
					&batch,
					simple,
					Some((&d, &shown_fields)),
					Outcome::Failed {
						at_parse: false,
						error: e,
					},
				);
				return Ok(());
			}
		};

		// 3. One answer.
		let rows = match &planned {
			_ if explain => Ok(self.explain_rows(&nodes, planned.as_ref(), &answers)),
			Some(p) => self.combine(home, p, &d, &result_formats, &answers).await?,
			None => Ok(answers.into_iter().flat_map(|a| a.rows).collect()),
		};
		let outcome = match rows {
			Ok(rows) => Outcome::Rows(rows, None),
			Err(e) => Outcome::Failed {
				at_parse: false,
				error: refusal_message(e.code, &e.message, e.hint.as_deref().unwrap_or("")),
			},
		};
		self.answer(&batch, simple, Some((&d, &shown_fields)), outcome);
		Ok(())
	}

	/// Whether each of these types (user types, domains) has collations, from the home node.
	async fn learn_collatable(&mut self, home: NodeId, types: &[u32]) -> Result<(), WireError> {
		let list: Vec<String> = types.iter().map(|o| o.to_string()).collect();
		let list = format!("{{{}}}", list.join(","));
		let msgs = [
			parse_message(
				"select oid::int8, (typcollation <> 0)::text from pg_catalog.pg_type where oid = any($1::oid[])",
				&[],
			),
			bind_message(&[0], &[Some(list.into_bytes())], &[]),
			execute_message(),
			Message::new(b'S', vec![]),
		];
		self.send(home, &msgs).await?;
		let conn = self.conns.get_mut(&home).expect("connected");
		conn.prepared.remove("");
		loop {
			let m = conn.reader.next().await?;
			match m.tag {
				b'D' => {
					let r = wire::parse_data_row(&m.body)?;
					let text = |i: usize| {
						r.get(i)
							.cloned()
							.flatten()
							.map(|b| String::from_utf8_lossy(&b).into_owned())
					};
					if let (Some(t), Some(c)) =
						(text(0).and_then(|t| t.parse::<u32>().ok()), text(1))
					{
						self.collatable.insert(t, c == "true");
					}
				}
				b'Z' => return Ok(()),
				_ => {}
			}
		}
	}

	/// Parse + Describe on a node, and (with `functions`) which of them are aggregates.
	async fn describe(
		&mut self,
		node: NodeId,
		sql: &str,
		declared: &[u32],
		functions: &[String],
	) -> Result<Result<DescribeResult, Message>, WireError> {
		let mut msgs = vec![
			parse_message(sql, declared),
			Body::new().byte(b'S').cstr("").message(b'D'),
			Message::new(b'S', vec![]),
		];
		if !functions.is_empty() {
			msgs.push(parse_message(
				"select coalesce(string_agg(distinct proname::text, ','), '') from pg_catalog.pg_proc \
				where prokind = 'a' and proname = any($1::text[])",
				&[],
			));
			msgs.push(bind_message(
				&[0],
				&[Some(text_array(functions.iter().map(|f| f.as_bytes())))],
				&[],
			));
			msgs.push(execute_message());
			msgs.push(Message::new(b'S', vec![]));
		}
		let syncs = msgs.iter().filter(|m| m.tag == b'S').count();
		self.send(node, &msgs).await?;
		let conn = self.conns.get_mut(&node).expect("connected");
		conn.prepared.remove("");
		let mut out = DescribeResult::default();
		let mut error = None;
		let mut seen = 0;
		while seen < syncs {
			let m = conn.reader.next().await?;
			match m.tag {
				b't' => out.params = parse_parameter_description(&m.body)?,
				b'T' => out.fields = Field::parse_all(&m.body)?,
				b'D' => {
					if let Some(Some(v)) = wire::parse_data_row(&m.body)?.into_iter().next() {
						out.aggregates = String::from_utf8_lossy(&v)
							.split(',')
							.filter(|s| !s.is_empty())
							.map(str::to_string)
							.collect();
					}
				}
				b'E' if seen == 0 => error = Some(m),
				b'E' => {
					// The aggregate check failing leaves Lepis unsure what the statement calls.
					error = Some(refusal_message(
						route::NOT_ACROSS_NODES,
						"Lepis could not check which functions of this query are aggregates",
						"Pin the query to one distribution key value.",
					));
				}
				b'Z' => seen += 1,
				_ => {}
			}
		}
		Ok(match error {
			Some(e) => Err(e),
			None => Ok(out),
		})
	}

	/// Sends the worker to every node, then reads each answer.
	async fn run_worker(
		&mut self,
		nodes: &[NodeId],
		sql: &str,
		param_types: &[u32],
		bind: Option<&BindMsg>,
		formats: &[i16],
	) -> Result<Result<Vec<Answer>, Message>, WireError> {
		let sqls = vec![sql.to_string(); nodes.len()];
		self.run_each(nodes, &sqls, param_types, bind, formats)
			.await
	}

	/// `run_worker` with each node's own statement.
	async fn run_each(
		&mut self,
		nodes: &[NodeId],
		sqls: &[String],
		param_types: &[u32],
		bind: Option<&BindMsg>,
		formats: &[i16],
	) -> Result<Result<Vec<Answer>, Message>, WireError> {
		let (pformats, values) = match bind {
			Some(b) => (b.param_formats.clone(), b.values.clone()),
			None => (Vec::new(), Vec::new()),
		};
		self.spread_cancel(nodes);
		for (n, sql) in nodes.iter().zip(sqls) {
			let msgs = vec![
				parse_message(sql, param_types),
				bind_message(&pformats, &values, formats),
				Body::new().byte(b'P').cstr("").message(b'D'),
				execute_message(),
				Message::new(b'S', vec![]),
			];
			self.send(*n, &msgs).await?;
			self.conns
				.get_mut(n)
				.expect("connected")
				.prepared
				.remove("");
		}
		// Every node is already working; reading them one after another costs nothing more.
		let mut answers = Vec::with_capacity(nodes.len());
		let mut error = None;
		for n in nodes {
			let conn = self.conns.get_mut(n).expect("connected");
			let mut a = Answer::default();
			loop {
				let m = conn.reader.next().await?;
				match m.tag {
					b'T' => a.fields = Field::parse_all(&m.body)?,
					b'D' => a.rows.push(wire::parse_data_row(&m.body)?),
					b'C' => a.tag = cstr(&m.body),
					b'E' => {
						if error.is_none() {
							error = Some(m);
						}
					}
					b'N' | b'A' | b'S' => put_message(&mut self.out, &m),
					b'Z' => break,
					_ => {}
				}
			}
			answers.push(a);
		}
		self.unspread_cancel();
		Ok(match error {
			Some(e) => Err(e),
			None => Ok(answers),
		})
	}

	/// Each node's several statements as one simple query (a chunked table's DDL and its
	/// chunks' sync); each answer's tag is its `tag_at`th statement's.
	async fn run_simple(
		&mut self,
		nodes: &[NodeId],
		sqls: &[String],
		tag_at: usize,
	) -> Result<Result<Vec<Answer>, Message>, WireError> {
		self.spread_cancel(nodes);
		for (n, sql) in nodes.iter().zip(sqls) {
			self.send(*n, &[wire::query(sql)]).await?;
			self.conns
				.get_mut(n)
				.expect("connected")
				.prepared
				.remove("");
		}
		let mut answers = Vec::with_capacity(nodes.len());
		let mut error = None;
		for n in nodes {
			let conn = self.conns.get_mut(n).expect("connected");
			let mut a = Answer::default();
			let mut tags = 0usize;
			loop {
				let m = conn.reader.next().await?;
				match m.tag {
					b'C' => {
						if tags == tag_at {
							a.tag = cstr(&m.body);
						}
						tags += 1;
					}
					b'E' => {
						if error.is_none() {
							error = Some(m);
						}
					}
					b'N' | b'A' | b'S' => put_message(&mut self.out, &m),
					b'Z' => break,
					_ => {}
				}
			}
			answers.push(a);
		}
		self.unspread_cancel();
		Ok(match error {
			Some(e) => Err(e),
			None => Ok(answers),
		})
	}

	/// The client's rows from every node's, ranking on the home node what only it can order.
	async fn combine(
		&mut self,
		home: NodeId,
		planned: &scatter::Planned,
		d: &DescribeResult,
		result_formats: &[i16],
		answers: &[Answer],
	) -> Result<Result<Vec<Row>, MergeError>, WireError> {
		let types: Vec<u32> = answers
			.first()
			.map(|a| a.fields.iter().map(|f| f.oid).collect())
			.unwrap_or_default();
		if answers.iter().any(|a| a.fields.len() != types.len()) {
			return Ok(Err(MergeError {
				code: "XX000",
				message: "the nodes answered with different columns (is the schema the same on every node?)".into(),
				hint: None,
			}));
		}
		let nodes: Vec<Vec<Row>> = answers.iter().map(|a| a.rows.clone()).collect();
		let g = Gathered {
			types: &types,
			formats: &planned.formats,
			nodes: &nodes,
		};
		let requests = match planned.merge.needs_ranks(&g) {
			Ok(r) => r,
			Err(e) => return Ok(Err(e)),
		};
		let ranks = if requests.is_empty() {
			Ranks::new()
		} else {
			match self.rank(home, &requests, true).await? {
				Ok(r) => r,
				Err(e) => return Ok(Err(e)),
			}
		};
		let fmt = |i: usize| match result_formats {
			[] => 0,
			[f] => *f,
			fs => fs.get(i).copied().unwrap_or(0),
		};
		let out: Vec<(u32, i16)> = d
			.fields
			.iter()
			.enumerate()
			.map(|(i, f)| (f.oid, fmt(i)))
			.collect();
		Ok(planned.merge.combine(&g, &ranks, &out))
	}

	/// The home node's `dense_rank()` of each column's values, under the column's collation.
	/// With `sync` false the requests end in Flush, not Sync, so a portal open on the home
	/// session (a streaming read) survives them.
	async fn rank(
		&mut self,
		home: NodeId,
		requests: &[RankRequest],
		sync: bool,
	) -> Result<Result<Ranks, MergeError>, WireError> {
		let end = || Message::new(if sync { b'S' } else { b'H' }, vec![]);
		let unknown: Vec<u32> = requests
			.iter()
			.map(|r| r.oid)
			.filter(|o| array_type(*o).is_none() && !self.array_types.contains_key(o))
			.collect();
		if !unknown.is_empty() {
			let list: Vec<String> = unknown.iter().map(|o| o.to_string()).collect();
			let list = format!("{{{}}}", list.join(","));
			let msgs = [
				parse_message(
					"select oid::int8, typarray::int8 from pg_catalog.pg_type where oid = any($1::oid[])",
					&[],
				),
				bind_message(&[0], &[Some(list.into_bytes())], &[]),
				execute_message(),
				end(),
			];
			self.send(home, &msgs).await?;
			let conn = self.conns.get_mut(&home).expect("connected");
			conn.prepared.remove("");
			loop {
				let m = conn.reader.next().await?;
				match m.tag {
					b'D' => {
						let r = wire::parse_data_row(&m.body)?;
						let num = |i: usize| {
							r.get(i)
								.cloned()
								.flatten()
								.and_then(|b| String::from_utf8_lossy(&b).parse::<u32>().ok())
						};
						if let (Some(t), Some(a)) = (num(0), num(1)) {
							self.array_types.insert(t, a);
						}
					}
					b'C' | b'E' if !sync => break,
					b'Z' => break,
					_ => {}
				}
			}
		}
		let mut msgs = Vec::new();
		for r in requests {
			let Some(array) = array_type(r.oid)
				.or_else(|| self.array_types.get(&r.oid).copied())
				.filter(|a| *a != 0)
			else {
				return Ok(Err(MergeError {
					code: route::NOT_ACROSS_NODES,
					message: format!("Lepis cannot order values of type {} across nodes", r.oid),
					hint: Some("Pin the query to one distribution key value.".into()),
				}));
			};
			let collate = r
				.collation
				.as_ref()
				.map(|c| format!(" collate {c}"))
				.unwrap_or_default();
			msgs.push(parse_message(
				&format!(
					"select o, dense_rank() over (order by v{collate}) from unnest($1) with ordinality as t(v, o)"
				),
				&[array],
			));
			let value = if r.format == 1 {
				binary_array(r.oid, &r.values)
			} else {
				text_array(r.values.iter().map(Vec::as_slice))
			};
			msgs.push(bind_message(&[r.format], &[Some(value)], &[]));
			msgs.push(execute_message());
		}
		msgs.push(end());
		self.send(home, &msgs).await?;
		let conn = self.conns.get_mut(&home).expect("connected");
		conn.prepared.remove("");
		let mut ranks = Ranks::new();
		let mut at = 0usize;
		let mut error = None;
		loop {
			let m = conn.reader.next().await?;
			match m.tag {
				b'D' => {
					let r = wire::parse_data_row(&m.body)?;
					let num = |i: usize| {
						r.get(i)
							.cloned()
							.flatten()
							.and_then(|b| String::from_utf8_lossy(&b).parse::<i64>().ok())
					};
					if let (Some(req), Some(o), Some(rank)) = (requests.get(at), num(0), num(1))
						&& let Some(v) = req.values.get((o - 1) as usize)
					{
						ranks.entry(req.col).or_default().insert(v.clone(), rank);
					}
				}
				b'C' => {
					at += 1;
					if !sync && at == requests.len() {
						break;
					}
				}
				b'E' => {
					let fields = wire::parse_error_fields(&m.body);
					let text = fields
						.iter()
						.find(|(k, _)| *k == b'M')
						.map(|(_, v)| v.clone())
						.unwrap_or_default();
					error = Some(MergeError {
						code: route::NOT_ACROSS_NODES,
						message: format!(
							"the home node could not order the values Lepis merges: {text}"
						),
						hint: Some("Pin the query to one distribution key value.".into()),
					});
					if !sync {
						break;
					}
				}
				b'Z' => break,
				_ => {}
			}
		}
		Ok(match error {
			Some(e) => Err(e),
			None => Ok(ranks),
		})
	}

	/// EXPLAIN's answer: Lepis's routing line, then each node's plan under its name.
	fn explain_rows(
		&self,
		nodes: &[NodeId],
		planned: Option<&scatter::Planned>,
		answers: &[Answer],
	) -> Vec<Row> {
		let name = |n: &NodeId| {
			self.catalog
				.nodes
				.get(n)
				.map(|x| x.name.clone())
				.unwrap_or_else(|| n.to_string())
		};
		let mut lines = vec![match planned {
			None => format!(
				"Lepis: one node, {} (the distribution key picks it); the statement runs there unchanged",
				nodes.first().map(name).unwrap_or_default()
			),
			Some(p) => format!(
				"Lepis: {} nodes ({}); {}",
				nodes.len(),
				nodes.iter().map(name).collect::<Vec<_>>().join(", "),
				p.summary
			),
		}];
		if let Some(p) = planned {
			lines.push(format!("Lepis: each node runs: {}", p.worker_select));
		}
		for (n, a) in nodes.iter().zip(answers) {
			lines.push(format!("Node {}:", name(n)));
			for r in &a.rows {
				if let Some(Some(b)) = r.first() {
					lines.push(format!("  {}", String::from_utf8_lossy(b)));
				}
			}
		}
		lines
			.into_iter()
			.map(|l| vec![Some(l.into_bytes())])
			.collect()
	}

	/// Answers the batch as Postgres would have, message by message.
	fn answer(
		&mut self,
		batch: &[Message],
		simple: bool,
		described: Option<(&DescribeResult, &[Field])>,
		outcome: Outcome,
	) {
		if matches!(outcome, Outcome::Failed { .. }) {
			// The client's transaction is aborted, as one Postgres would abort it.
			self.fails_here(batch);
		}
		let ready = Body::new().byte(self.tx_status_now()).message(b'Z');
		if simple {
			match outcome {
				Outcome::Failed { error, .. } => self.out.extend_from_slice(&error.encode()),
				Outcome::Rows(rows, tag) => {
					if let Some((_, fields)) = described
						&& !fields.is_empty()
					{
						self.out
							.extend_from_slice(&Field::message(fields, |_| 0).encode());
					}
					self.rows_out(&rows, tag.as_deref());
				}
			}
			self.out.extend_from_slice(&ready.encode());
			return;
		}
		let formats = batch
			.iter()
			.find(|m| m.tag == b'B')
			.and_then(|m| BindMsg::parse(&m.body).ok())
			.map(|b| b.result_formats)
			.unwrap_or_default();
		let (failed_at_parse, error, rows) = match outcome {
			Outcome::Failed { at_parse, error } => (at_parse, Some(error), None),
			Outcome::Rows(r, tag) => (false, None, Some((r, tag))),
		};
		let mut failed = false;
		for m in batch {
			if failed && m.tag != b'S' {
				continue;
			}
			match m.tag {
				b'P' | b'B' if failed_at_parse => {
					if let Some(e) = &error {
						self.out.extend_from_slice(&e.encode());
					}
					failed = true;
				}
				b'P' => self
					.out
					.extend_from_slice(&Message::new(b'1', vec![]).encode()),
				b'B' => self
					.out
					.extend_from_slice(&Message::new(b'2', vec![]).encode()),
				b'D' => {
					let Some((d, fields)) = described else {
						continue;
					};
					if m.body.first() == Some(&b'S') {
						self.out
							.extend_from_slice(&parameter_description(&d.params).encode());
					}
					if fields.is_empty() {
						self.out
							.extend_from_slice(&Message::new(b'n', vec![]).encode());
					} else if m.body.first() == Some(&b'S') {
						self.out
							.extend_from_slice(&Field::message(fields, |_| 0).encode());
					} else {
						let fmt = |i: usize| match formats.as_slice() {
							[] => 0,
							[f] => *f,
							fs => fs.get(i).copied().unwrap_or(0),
						};
						self.out
							.extend_from_slice(&Field::message(fields, fmt).encode());
					}
				}
				b'E' => match (&error, &rows) {
					(Some(e), _) => {
						self.out.extend_from_slice(&e.encode());
						failed = true;
					}
					(None, Some((r, tag))) => {
						let (r, tag) = (r.clone(), tag.clone());
						self.rows_out(&r, tag.as_deref());
					}
					_ => {}
				},
				b'S' => self.out.extend_from_slice(&ready.encode()),
				_ => {}
			}
		}
	}

	/// The rows and their CommandComplete (`SELECT n` unless `tag` says otherwise).
	fn rows_out(&mut self, rows: &[Row], tag: Option<&str>) {
		for r in rows {
			self.out.extend_from_slice(&data_row(r).encode());
		}
		let tag = match tag {
			Some(t) => t.to_string(),
			None => format!("SELECT {}", rows.len()),
		};
		self.out
			.extend_from_slice(&Body::new().cstr(&tag).message(b'C').encode());
	}
}

/// What the home node said about a statement.
#[derive(Default)]
struct DescribeResult {
	params: Vec<u32>,
	fields: Vec<Field>,
	aggregates: Vec<String>,
}

/// One node's answer to the worker.
#[derive(Default)]
struct Answer {
	fields: Vec<Field>,
	rows: Vec<Row>,
	/// Its CommandComplete.
	tag: String,
}

enum Outcome {
	/// The rows, and the command tag when it is not `SELECT n`.
	Rows(Vec<Row>, Option<String>),
	/// An ErrorResponse to give; `at_parse` when the statement itself is invalid.
	Failed { at_parse: bool, error: Message },
}

/// A server's error to a question of Lepis's own, as the answer to the statement it was asked for.
fn as_refusal(e: &Message) -> route::Refusal {
	let fields = wire::parse_error_fields(&e.body);
	let get = |k: u8| (fields.iter().find(|(x, _)| *x == k)).map_or("", |(_, v)| v.as_str());
	route::Refusal {
		code: match get(b'C') {
			"57014" => "57014",
			"55P03" => "55P03",
			"25P02" => "25P02",
			"40P01" => "40P01",
			"42501" => "42501",
			_ => "XX000",
		},
		message: get(b'M').to_string(),
		hint: get(b'H').to_string(),
	}
}

fn refusal_message(code: &'static str, message: &str, hint: &str) -> Message {
	let mut e = ErrorFields::error(code, message);
	if !hint.is_empty() {
		e = e.with_hint(hint);
	}
	e.message()
}

/// One column of a RowDescription.
#[derive(Clone, Debug)]
struct Field {
	name: String,
	table: i32,
	attnum: i16,
	oid: u32,
	typlen: i16,
	typmod: i32,
}

impl Field {
	fn text(name: &str) -> Field {
		Field {
			name: name.into(),
			table: 0,
			attnum: 0,
			oid: merge::TEXT,
			typlen: -1,
			typmod: -1,
		}
	}

	fn parse_all(body: &[u8]) -> Result<Vec<Field>, WireError> {
		let bad = || WireError::Protocol("malformed RowDescription".into());
		let n = body
			.get(..2)
			.map(|b| u16::from_be_bytes([b[0], b[1]]))
			.ok_or_else(bad)? as usize;
		let mut r = &body[2..];
		let mut out = Vec::with_capacity(n);
		for _ in 0..n {
			let (name, rest) = take_cstr(r)?;
			let f = rest.get(..18).ok_or_else(bad)?;
			out.push(Field {
				name,
				table: i32::from_be_bytes([f[0], f[1], f[2], f[3]]),
				attnum: i16::from_be_bytes([f[4], f[5]]),
				oid: u32::from_be_bytes([f[6], f[7], f[8], f[9]]),
				typlen: i16::from_be_bytes([f[10], f[11]]),
				typmod: i32::from_be_bytes([f[12], f[13], f[14], f[15]]),
			});
			r = &rest[18..];
		}
		Ok(out)
	}

	fn message(fields: &[Field], format: impl Fn(usize) -> i16) -> Message {
		let mut b = Body::new().bytes(&(fields.len() as u16).to_be_bytes());
		for (i, f) in fields.iter().enumerate() {
			b = b
				.cstr(&f.name)
				.i32(f.table)
				.bytes(&f.attnum.to_be_bytes())
				.u32(f.oid)
				.bytes(&f.typlen.to_be_bytes())
				.i32(f.typmod)
				.bytes(&format(i).to_be_bytes());
		}
		b.message(b'T')
	}
}

/// A Bind as the client sent it.
#[derive(Clone)]
struct BindMsg {
	stmt: String,
	param_formats: Vec<i16>,
	values: Vec<Option<Vec<u8>>>,
	result_formats: Vec<i16>,
}

impl BindMsg {
	fn parse(body: &[u8]) -> Result<BindMsg, WireError> {
		let bad = || WireError::Protocol("malformed Bind".into());
		let (_, r) = take_cstr(body)?;
		let (stmt, mut r) = take_cstr(r)?;
		let i16s = |r: &mut &[u8]| -> Result<Vec<i16>, WireError> {
			let n = r
				.get(..2)
				.map(|b| u16::from_be_bytes([b[0], b[1]]))
				.ok_or_else(bad)? as usize;
			let mut v = Vec::with_capacity(n);
			for i in 0..n {
				let b = r.get(2 + i * 2..4 + i * 2).ok_or_else(bad)?;
				v.push(i16::from_be_bytes([b[0], b[1]]));
			}
			*r = &r[2 + n * 2..];
			Ok(v)
		};
		let param_formats = i16s(&mut r)?;
		let n = r
			.get(..2)
			.map(|b| u16::from_be_bytes([b[0], b[1]]))
			.ok_or_else(bad)? as usize;
		r = &r[2..];
		let mut values = Vec::with_capacity(n);
		for _ in 0..n {
			let len = r
				.get(..4)
				.map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
				.ok_or_else(bad)?;
			r = &r[4..];
			if len < 0 {
				values.push(None);
			} else {
				values.push(Some(r.get(..len as usize).ok_or_else(bad)?.to_vec()));
				r = &r[len as usize..];
			}
		}
		let result_formats = i16s(&mut r)?;
		Ok(BindMsg {
			stmt,
			param_formats,
			values,
			result_formats,
		})
	}

	fn values(&self) -> Vec<ParamValue> {
		self.values
			.iter()
			.enumerate()
			.map(|(i, v)| {
				let format = match self.param_formats.as_slice() {
					[] => 0,
					[f] => *f,
					fs => fs.get(i).copied().unwrap_or(0),
				};
				match v {
					None => ParamValue::Null,
					Some(b) if format == 1 => ParamValue::Binary(b.clone()),
					Some(b) => ParamValue::Text(String::from_utf8_lossy(b).into_owned()),
				}
			})
			.collect()
	}
}

/// The parameter types a Parse declares.
fn parse_param_types(body: &[u8]) -> Result<Vec<u32>, WireError> {
	let (_, r) = take_cstr(body)?;
	let (_, r) = take_cstr(r)?;
	let Some(n) = r
		.get(..2)
		.map(|b| u16::from_be_bytes([b[0], b[1]]) as usize)
	else {
		return Ok(Vec::new());
	};
	(0..n)
		.map(|i| {
			r.get(2 + i * 4..6 + i * 4)
				.map(|b| u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
				.ok_or_else(|| WireError::Protocol("malformed Parse".into()))
		})
		.collect()
}

fn parse_parameter_description(body: &[u8]) -> Result<Vec<u32>, WireError> {
	let bad = || WireError::Protocol("malformed ParameterDescription".into());
	let n = body
		.get(..2)
		.map(|b| u16::from_be_bytes([b[0], b[1]]))
		.ok_or_else(bad)? as usize;
	(0..n)
		.map(|i| {
			body.get(2 + i * 4..6 + i * 4)
				.map(|b| u32::from_be_bytes([b[0], b[1], b[2], b[3]]))
				.ok_or_else(bad)
		})
		.collect()
}

fn parameter_description(types: &[u32]) -> Message {
	let mut b = Body::new().bytes(&(types.len() as u16).to_be_bytes());
	for t in types {
		b = b.u32(*t);
	}
	b.message(b't')
}

/// The name of a statement's per-chunk copy: Lepis's own prefix, the generation of the client's
/// Parse and the copy's text, so a new Parse of the name never meets an old copy.
fn derived_name(generation: u64, sql: &str) -> String {
	use std::hash::{Hash, Hasher};
	let mut h = std::collections::hash_map::DefaultHasher::new();
	sql.hash(&mut h);
	format!("lepis_chunk_{generation}_{:016x}", h.finish())
}

/// A Parse of `sql` as statement `name`.
fn parse_message_named(name: &str, sql: &str, types: &[u32]) -> Message {
	let mut b = Body::new()
		.cstr(name)
		.cstr(sql)
		.bytes(&(types.len() as u16).to_be_bytes());
	for t in types {
		b = b.u32(*t);
	}
	b.message(b'P')
}

/// A Bind's body with its statement name replaced.
fn rename_bind(body: &[u8], stmt: &str) -> Vec<u8> {
	let portal_end = body.iter().position(|b| *b == 0).unwrap_or(body.len());
	let rest = &body[portal_end + 1..];
	let stmt_end = rest.iter().position(|b| *b == 0).unwrap_or(rest.len());
	let mut out = Vec::with_capacity(body.len() + stmt.len());
	out.extend_from_slice(&body[..=portal_end]);
	out.extend_from_slice(stmt.as_bytes());
	out.push(0);
	out.extend_from_slice(&rest[(stmt_end + 1).min(rest.len())..]);
	out
}

fn parse_message(sql: &str, types: &[u32]) -> Message {
	let mut b = Body::new()
		.cstr("")
		.cstr(sql)
		.bytes(&(types.len() as u16).to_be_bytes());
	for t in types {
		b = b.u32(*t);
	}
	b.message(b'P')
}

fn bind_message(
	param_formats: &[i16],
	values: &[Option<Vec<u8>>],
	result_formats: &[i16],
) -> Message {
	let mut b = Body::new()
		.cstr("")
		.cstr("")
		.bytes(&(param_formats.len() as u16).to_be_bytes());
	for f in param_formats {
		b = b.bytes(&f.to_be_bytes());
	}
	b = b.bytes(&(values.len() as u16).to_be_bytes());
	for v in values {
		b = match v {
			None => b.i32(-1),
			Some(v) => b.i32(v.len() as i32).bytes(v),
		};
	}
	b = b.bytes(&(result_formats.len() as u16).to_be_bytes());
	for f in result_formats {
		b = b.bytes(&f.to_be_bytes());
	}
	b.message(b'B')
}

fn execute_message() -> Message {
	Body::new().cstr("").i32(0).message(b'E')
}

fn data_row(cells: &[Option<Vec<u8>>]) -> Message {
	let mut b = Body::new().bytes(&(cells.len() as u16).to_be_bytes());
	for c in cells {
		b = match c {
			None => b.i32(-1),
			Some(v) => b.i32(v.len() as i32).bytes(v),
		};
	}
	b.message(b'D')
}

/// An array's text form, every element quoted.
fn text_array<'a>(values: impl Iterator<Item = &'a [u8]>) -> Vec<u8> {
	let mut out = vec![b'{'];
	for (i, v) in values.enumerate() {
		if i > 0 {
			out.push(b',');
		}
		out.push(b'"');
		for &c in v {
			if c == b'"' || c == b'\\' {
				out.push(b'\\');
			}
			out.push(c);
		}
		out.push(b'"');
	}
	out.push(b'}');
	out
}

/// A one-dimensional array's binary form, of values already in their binary form.
fn binary_array(element: u32, values: &[Vec<u8>]) -> Vec<u8> {
	let mut b = Body::new()
		.i32(1)
		.i32(0)
		.u32(element)
		.i32(values.len() as i32)
		.i32(1);
	for v in values {
		b = b.i32(v.len() as i32).bytes(v);
	}
	b.finish()
}

/// The array types of the built-in types Lepis ranks most (fixed OIDs since Postgres 8).
fn array_type(oid: u32) -> Option<u32> {
	Some(match oid {
		16 => 1000,
		17 => 1001,
		18 => 1002,
		19 => 1003,
		20 => 1016,
		21 => 1005,
		23 => 1007,
		25 => 1009,
		26 => 1028,
		700 => 1021,
		701 => 1022,
		790 => 791,
		869 => 1041,
		1042 => 1014,
		1043 => 1015,
		1082 => 1182,
		1083 => 1183,
		1114 => 1115,
		1184 => 1185,
		1186 => 1187,
		1266 => 1270,
		1700 => 1231,
		2950 => 2951,
		3802 => 3807,
		_ => return None,
	})
}

// ---------------------------------------------------------------------------------------------
// Transactions across nodes (Phase 3).
//
// A transaction starts on the node of its first statement, as in Phase 1. A later statement for
// another node JOINS that node: the transaction's BEGIN (with its isolation level and modes) and
// its SET LOCALs are replayed there first, and the node becomes a participant. COMMIT of a
// transaction with several participants is two-phase (twopc.rs): every participant prepares, the
// decision is logged on the home node, then each commits; ROLLBACK rolls back each. What cannot
// be made correct is refused before anything is sent: a SERIALIZABLE transaction across nodes
// (each node would check only its own part), savepoints across nodes (ROLLBACK TO would undo one
// node's part only), and COMMIT AND CHAIN.

/// One participant: a node's session of this client, as twopc.rs drives it.
struct Part<'a> {
	node: NodeId,
	conn: &'a mut Conn,
}

impl twopc::Participant for Part<'_> {
	fn node(&self) -> NodeId {
		self.node
	}

	async fn execute(&mut self, sql: &str) -> Result<String, BackendError> {
		self.conn
			.reader
			.get_mut()
			.write_all(&wire::query(sql).encode())
			.await
			.map_err(|e| BackendError::Unreachable(e.to_string()))?;
		self.conn
			.reader
			.get_mut()
			.flush()
			.await
			.map_err(|e| BackendError::Unreachable(e.to_string()))?;
		self.conn.prepared.remove("");
		let mut tag = String::new();
		let mut error = None;
		let mut unconfirmed = false;
		loop {
			let m = match self.conn.reader.next().await {
				Ok(m) => m,
				// Its wait was ended with its session: nothing follows.
				Err(_) if unconfirmed => break,
				Err(e) => return Err(BackendError::Unreachable(e.to_string())),
			};
			match m.tag {
				b'C' => tag = cstr(&m.body),
				b'E' => error = Some(m),
				b'N' if wire::unconfirmed_commit(&m) => unconfirmed = true,
				b'Z' => break,
				_ => {}
			}
		}
		match error {
			Some(e) => Err(BackendError::Refused(e)),
			None if unconfirmed => Err(twopc::unconfirmed_by_standby()),
			None => Ok(tag),
		}
	}
}

impl Router {
	/// This session's two-phase coordinator (its log connections live as long as the session).
	fn coordinator(&mut self) -> Arc<twopc::Coordinator> {
		let app = self.app.clone();
		self.coordinator
			.get_or_insert_with(|| {
				Arc::new(twopc::Coordinator::new(&app, twopc::Settings::default()))
			})
			.clone()
	}

	/// Brings every one of `nodes` into the client's open transaction (or the one its BEGIN
	/// opened and no node has seen yet).
	async fn enter_tx(&mut self, nodes: &[NodeId]) -> Result<Option<route::Refusal>, WireError> {
		if let Some(b) = self.unbound_begin.take() {
			self.tx_begin = Some(b);
		}
		for n in nodes {
			if self.participants.contains(n) {
				self.catch_up_tx(*n).await?;
			} else if let Some(r) = self.join(*n).await? {
				return Ok(Some(r));
			}
		}
		if self.pinned.is_none() {
			self.pinned = nodes.first().copied();
			self.tx_status = b'T';
		}
		Ok(None)
	}

	/// Whether the client is in a transaction block (one a node has seen or not).
	fn in_tx(&self) -> bool {
		self.pinned.is_some() || self.unbound_begin.is_some() || self.tx_status != b'I'
	}

	/// Why the open transaction may not take in another node, if it may not.
	fn join_refusal(&self) -> Option<route::Refusal> {
		if self.tx_savepoint {
			return Some(route::Refusal {
				code: route::NOT_ACROSS_NODES,
				message: "a transaction with savepoints cannot take in another node".into(),
				hint: "Use savepoints only in a transaction that stays on one node, or keep the transaction to one distribution key value.".into(),
			});
		}
		None
	}

	/// Opens the transaction on another node: its BEGIN and SET LOCALs, then checks that the
	/// isolation level is one a transaction across nodes keeps.
	async fn join(&mut self, node: NodeId) -> Result<Option<route::Refusal>, WireError> {
		self.ensure_conn(node).await?;
		self.catch_up_sets(node).await?;
		let begin = self.tx_begin.clone().unwrap_or_else(|| "BEGIN".into());
		let mut sql = begin;
		for s in &self.tx_replay {
			sql.push_str(";\n");
			sql.push_str(s);
		}
		sql.push_str(";\nselect current_setting('transaction_isolation')");
		self.send(node, &[wire::query(&sql)]).await?;
		let conn = self.conns.get_mut(&node).expect("ensured");
		conn.prepared.remove("");
		let mut isolation = None;
		let mut error = None;
		let status;
		loop {
			let m = conn.reader.next().await?;
			match m.tag {
				b'D' => {
					isolation = wire::parse_data_row(&m.body)?
						.into_iter()
						.next()
						.flatten()
						.map(|b| String::from_utf8_lossy(&b).into_owned());
				}
				b'E' => error = Some(wire::parse_error_fields(&m.body)),
				b'Z' => {
					status = m.body.first().copied().unwrap_or(b'I');
					break;
				}
				_ => {}
			}
		}
		let refusal = if let Some(f) = error {
			let get = |k: u8| {
				f.iter()
					.find(|(x, _)| *x == k)
					.map(|(_, v)| v.clone())
					.unwrap_or_default()
			};
			Some(route::Refusal {
				code: route::NOT_ACROSS_NODES,
				message: format!(
					"the transaction could not be opened on another node: {}",
					get(b'M')
				),
				hint: "Keep the transaction to the distribution key values of one node.".into(),
			})
		} else if isolation.as_deref() == Some("serializable") {
			Some(route::Refusal {
				code: route::NOT_ACROSS_NODES,
				message: "a SERIALIZABLE transaction cannot span several nodes: each node would check only its own part".into(),
				hint: "Use REPEATABLE READ or READ COMMITTED for a transaction across nodes, or keep it to the distribution key values of one node.".into(),
			})
		} else {
			None
		};
		if refusal.is_some() {
			if status != b'I' {
				let _ = Part {
					node,
					conn: self.conns.get_mut(&node).expect("ensured"),
				}
				.execute_rollback()
				.await;
			}
			return Ok(refusal);
		}
		let n = self.tx_replay.len();
		self.conns.get_mut(&node).expect("ensured").tx_applied = n;
		if !self.participants.contains(&node) {
			self.participants.push(node);
		}
		Ok(None)
	}

	/// Replays the transaction's SETs a participant has not run yet.
	async fn catch_up_tx(&mut self, node: NodeId) -> Result<(), WireError> {
		let applied = self.conns.get(&node).map_or(0, |c| c.tx_applied);
		if self.participants.len() < 2 || applied >= self.tx_replay.len() {
			return Ok(());
		}
		let sql = self.tx_replay[applied..].join(";\n");
		self.internal(node, &sql).await?;
		let n = self.tx_replay.len();
		self.conns.get_mut(&node).expect("ensured").tx_applied = n;
		Ok(())
	}

	/// COMMIT or ROLLBACK of a transaction on several nodes, answered by Lepis.
	async fn end_tx(&mut self, commit: bool, batch: &[Message]) -> Result<(), WireError> {
		let failed = self.tx_status == b'E';
		let participants = self.participants.clone();
		let coordinator = self.coordinator();
		let mut parts: Vec<Part> = self
			.conns
			.iter_mut()
			.filter(|(id, _)| participants.contains(id))
			.map(|(id, conn)| Part { node: *id, conn })
			.collect();
		let (tag, error) = if commit && !failed {
			match coordinator.commit(&mut parts).await {
				Ok(_) => ("COMMIT", None),
				Err(e) => ("ROLLBACK", Some(e.to_message())),
			}
		} else {
			for p in parts.iter_mut() {
				let _ = p.execute_rollback().await;
			}
			("ROLLBACK", None)
		};
		let committed = tag == "COMMIT";
		// The transaction is over everywhere: its SETs stand if it committed (each node is
		// brought up to date before it runs anything else).
		if committed {
			self.keep_pending(None);
		} else {
			self.pending_sets.clear();
		}
		self.end_tx_state();
		self.tx_status = b'I';
		self.copy_roles().await?;
		// The answer, as Postgres gives it to a COMMIT or ROLLBACK.
		let ready = Body::new().byte(b'I').message(b'Z');
		let complete = Body::new().cstr(tag).message(b'C');
		let mut over = false;
		for m in batch {
			match m.tag {
				_ if over && m.tag != b'S' => {}
				b'Q' => {
					match &error {
						Some(e) => self.out.extend_from_slice(&e.encode()),
						None => self.out.extend_from_slice(&complete.encode()),
					}
					self.out.extend_from_slice(&ready.encode());
				}
				b'P' => {
					self.remember(m)?;
					self.out
						.extend_from_slice(&Message::new(b'1', vec![]).encode());
				}
				b'B' => self
					.out
					.extend_from_slice(&Message::new(b'2', vec![]).encode()),
				b'D' => {
					if m.body.first() == Some(&b'S') {
						let none = Body::new().bytes(&0u16.to_be_bytes());
						self.out.extend_from_slice(&none.message(b't').encode());
					}
					self.out
						.extend_from_slice(&Message::new(b'n', vec![]).encode());
				}
				b'E' => match &error {
					// Nothing after an error is carried out, or answered, before the Sync.
					Some(e) => {
						self.out.extend_from_slice(&e.encode());
						over = true;
					}
					None => self.out.extend_from_slice(&complete.encode()),
				},
				b'C' => {
					if m.body.first() == Some(&b'S') {
						self.close_statement(&cstr(&m.body[1..]), None);
					}
					self.out
						.extend_from_slice(&Message::new(b'3', vec![]).encode());
				}
				b'S' => self.out.extend_from_slice(&ready.encode()),
				_ => {}
			}
		}
		Ok(())
	}

	/// Forgets everything that belonged to the transaction that just ended.
	fn end_tx_state(&mut self) {
		if self.claim.as_ref().is_some_and(|c| c.local) {
			self.claim = None;
		}
		self.participants.clear();
		self.tx_begin = None;
		self.tx_replay.clear();
		self.saves.clear();
		self.tx_savepoint = false;
		self.pinned = None;
		self.unbound_begin = None;
		self.failed_here = false;
		self.moved_in_tx = false;
		self.portals.clear();
		for c in self.conns.values_mut() {
			c.tx_applied = 0;
		}
	}
}

impl Part<'_> {
	async fn execute_rollback(&mut self) -> Result<String, BackendError> {
		use crate::twopc::Participant;
		self.execute("rollback").await
	}
}

// ---------------------------------------------------------------------------------------------
// Writes several nodes run (Phase 3): an UPDATE or DELETE of a sharded table, each node on its
// own rows, and a write to a reference table, the same on every copy. Inside the client's
// transaction each node joins it; outside one, each node runs it in a transaction of its own and
// the nodes commit through two-phase commit, so the write happens on every node or on none.

impl Router {
	async fn fanout(&mut self, f: Fanout, batch: Vec<Message>) -> Result<(), WireError> {
		let home = self.home();
		let simple = batch.first().map(|m| m.tag) == Some(b'Q');
		let parse = batch.iter().find(|m| m.tag == b'P').cloned();
		let bind = match batch.iter().find(|m| m.tag == b'B') {
			Some(m) => Some(BindMsg::parse(&m.body)?),
			None => None,
		};
		let declared = match (&parse, &bind) {
			(Some(p), _) => parse_param_types(&p.body)?,
			(None, Some(b)) => match self.statements.get(&b.stmt) {
				Some(p) => parse_param_types(&p.body)?,
				None => Vec::new(),
			},
			_ => Vec::new(),
		};
		if let Some(p) = &parse {
			let (name, sql) = parse_parse(&p.body)?;
			self.generation += 1;
			self.statements.insert(
				name.clone(),
				Prepared {
					generation: self.generation,
					types: parse_param_types(&p.body).unwrap_or_default(),
					body: p.body.clone(),
					sql,
				},
			);
			for c in self.conns.values_mut() {
				c.prepared.remove(&name);
			}
		}
		let result_formats = bind
			.as_ref()
			.map(|b| b.result_formats.clone())
			.unwrap_or_default();
		let mut all = f.nodes.clone();
		if !all.contains(&home) {
			all.push(home);
		}
		for n in &all {
			self.ensure_conn(*n).await?;
			self.catch_up_sets(*n).await?;
		}
		let refuse = |r: route::Refusal| Outcome::Failed {
			at_parse: false,
			error: refusal_message(r.code, &r.message, &r.hint),
		};
		let (sent, heard) = (std::time::Instant::now(), self.out.len());
		if !f.ddl
			&& let Some(r) = self.sequence_refusal(&f.sql).await?
		{
			self.answer(&batch, simple, None, refuse(r));
			return Ok(());
		}
		// Once it runs again, the questions have a transaction too, for what is left of its time.
		let within = self.runs_again() && self.pinned.is_none();
		if within {
			let error = match self.begin_sql().await? {
				Ok(begin) => {
					let conn = self.conns.get_mut(&home).expect("connected");
					let r = Part { node: home, conn }.execute_sql(&begin).await;
					r.err().map(|e| match e {
						BackendError::Refused(m) => m,
						e => refusal_message("08006", &e.to_string(), ""),
					})
				}
				Err(e) => Some(e),
			};
			if let Some(error) = error {
				self.rollback_nodes(&[home]).await;
				let o = Outcome::Failed {
					at_parse: false,
					error,
				};
				self.answer(&batch, simple, None, o);
				return Ok(());
			}
		}
		// Both ask for the table's lock, and so they are where a write waits at a switch.
		let asked = if f.same_count {
			(self.copies_refusal(&f).await?).map_err(|e| (false, e))
		} else {
			Ok(())
		};
		let asked = match asked {
			Ok(()) => (self.describe(home, &f.sql, &declared, &[]).await?).map_err(|e| (true, e)),
			Err(e) => Err(e),
		};
		let undone = !within || self.rollback_nodes(&[home]).await;
		let d = match asked {
			Ok(d) => d,
			Err((at_parse, e)) => {
				let by = Box::pin(self.ended_by(&e, home, sent)).await;
				if undone
					&& by == EndedBy::Switch
					&& self.pinned.is_none()
					&& self.turn_back(&batch, sent, heard)
				{
					return Ok(());
				}
				let (error, _) = self.moved_refusal(e, by);
				self.answer(&batch, simple, None, Outcome::Failed { at_parse, error });
				return Ok(());
			}
		};
		let fields = d.fields.clone();

		// Every node in a transaction: the client's, or one of the write's own.
		let implicit = self.pinned.is_none() && self.unbound_begin.is_none();
		// Another question may have waited there too, and gone on. A server that serves since then
		// is not among `f.nodes`.
		let moved = || route::Refusal {
			code: "40001",
			message: "the rows this statement needs moved to another node while it was on its way"
				.into(),
			hint: "Retry the transaction.".into(),
		};
		if self.planned_by_old() {
			if !self.turn_back(&batch, sent, heard) {
				self.answer(&batch, simple, Some((&d, &fields)), refuse(moved()));
			}
			return Ok(());
		}
		if implicit {
			let begin = match self.begin_sql().await? {
				Ok(begin) => begin,
				Err(error) => {
					let o = Outcome::Failed {
						at_parse: false,
						error,
					};
					self.answer(&batch, simple, Some((&d, &fields)), o);
					return Ok(());
				}
			};
			for n in &f.nodes {
				let conn = self.conns.get_mut(n).expect("connected");
				let r = Part { node: *n, conn }.execute_sql(&begin).await;
				if let Err(e) = r {
					self.rollback_nodes(&f.nodes).await;
					let error = match e {
						BackendError::Refused(m) => m,
						e => refusal_message("08006", &format!("{n}: {e}"), ""),
					};
					self.answer(
						&batch,
						simple,
						Some((&d, &fields)),
						Outcome::Failed {
							at_parse: false,
							error,
						},
					);
					return Ok(());
				}
			}
		} else if let Some(r) = self.enter_tx(&f.nodes).await? {
			self.answer(&batch, simple, Some((&d, &fields)), refuse(r));
			return Ok(());
		}
		// Once more, as late as nothing has run: each BEGIN was a way there and back.
		if implicit && self.planned_by_old() {
			if !(self.rollback_nodes(&f.nodes).await && self.turn_back(&batch, sent, heard)) {
				self.answer(&batch, simple, Some((&d, &fields)), refuse(moved()));
			}
			return Ok(());
		}

		let sqls = f
			.per_node
			.clone()
			.unwrap_or_else(|| vec![f.sql.clone(); f.nodes.len()]);
		let looked = match &f.before {
			Some(before) => self.run_simple(&f.nodes, before, 0).await?.err(),
			None => None,
		};
		let answers = if let Some(e) = looked {
			Err(e)
		} else if f.simple {
			self.run_simple(&f.nodes, &sqls, f.tag_at).await?
		} else {
			self.run_each(&f.nodes, &sqls, &d.params, bind.as_ref(), &result_formats)
				.await?
		};
		let fail = |this: &mut Self, error: Message| Outcome::Failed {
			at_parse: false,
			error: {
				if !implicit {
					// The client's transaction is aborted, as one Postgres would abort it.
					this.fails_here(&[]);
				}
				error
			},
		};
		let answers = match answers {
			Ok(a) => a,
			Err(e) => {
				let undone = implicit && self.rollback_nodes(&f.nodes).await;
				// One of its parts waited at a move's switch, or met the fence of a server the rows
				// have left: a retry, not an error of the statement's own.
				let mut by = EndedBy::Other;
				for n in &f.nodes {
					by = Box::pin(self.ended_by(&e, *n, sent)).await;
					if by != EndedBy::Other {
						break;
					}
				}
				if undone && by == EndedBy::Switch && self.turn_back(&batch, sent, heard) {
					tracing::debug!("it was running, and is rolled back on every server");
					return Ok(());
				}
				let (e, _) = self.moved_refusal(e, by);
				let o = fail(self, e);
				self.answer(&batch, simple, Some((&d, &fields)), o);
				return Ok(());
			}
		};
		if f.same_count && answers.windows(2).any(|w| w[0].tag != w[1].tag) {
			if implicit {
				self.rollback_nodes(&f.nodes).await;
			}
			let tags: Vec<String> = f
				.nodes
				.iter()
				.zip(&answers)
				.map(|(n, a)| format!("{n} answered {}", a.tag))
				.collect();
			let e = refusal_message(
				"XX001",
				&format!(
					"the copies of a reference table differ, so the write was not made: {}",
					tags.join(", ")
				),
				"Bring the copies back in line (they must hold the same rows), then write again.",
			);
			let o = fail(self, e);
			self.answer(&batch, simple, Some((&d, &fields)), o);
			return Ok(());
		}
		let tag = if f.same_count {
			answers.first().map(|a| a.tag.clone()).unwrap_or_default()
		} else {
			sum_tags(answers.iter().map(|a| a.tag.as_str()))
		};
		// A split INSERT's RETURNING rows go back to the order of its VALUES: node by node, a
		// node's rows are its row numbers in order. A node that returned another number of rows
		// (a trigger skipped one) leaves no order to restore, and the insert is undone.
		let reordered = match (&f.rows, fields.is_empty()) {
			(Some(order), false) => {
				let fits = answers
					.iter()
					.zip(order)
					.all(|(a, o)| a.rows.len() == o.len());
				if !fits {
					if implicit {
						self.rollback_nodes(&f.nodes).await;
					}
					let e = refusal_message(
						route::NOT_ACROSS_NODES,
						"an INSERT across nodes returned a different number of rows than it inserted, so RETURNING cannot be put in order",
						"Insert the rows of each distribution key value in a statement of their own.",
					);
					let o = fail(self, e);
					self.answer(&batch, simple, Some((&d, &fields)), o);
					return Ok(());
				}
				let mut slots: Vec<(usize, Row)> = Vec::new();
				for (a, o) in answers.iter().zip(order) {
					slots.extend(o.iter().copied().zip(a.rows.iter().cloned()));
				}
				slots.sort_by_key(|(i, _)| *i);
				Some(slots.into_iter().map(|(_, r)| r).collect::<Vec<Row>>())
			}
			_ => None,
		};
		let rows: Vec<Row> = if let Some(r) = reordered {
			r
		} else if f.same_count {
			answers
				.into_iter()
				.next()
				.map(|a| a.rows)
				.unwrap_or_default()
		} else {
			answers.into_iter().flat_map(|a| a.rows).collect()
		};
		if implicit {
			let coordinator = self.coordinator();
			let nodes = f.nodes.clone();
			let mut parts: Vec<Part> = self
				.conns
				.iter_mut()
				.filter(|(id, _)| nodes.contains(id))
				.map(|(id, conn)| Part { node: *id, conn })
				.collect();
			if let Err(e) = coordinator.commit(&mut parts).await {
				self.answer(
					&batch,
					simple,
					Some((&d, &fields)),
					Outcome::Failed {
						at_parse: false,
						error: e.to_message(),
					},
				);
				return Ok(());
			}
		}
		self.answer(
			&batch,
			simple,
			Some((&d, &fields)),
			Outcome::Rows(rows, Some(tag)),
		);
		Ok(())
	}

	/// L15 for a statement routed off the home node: `nextval` of a sequence that is not
	/// striped by node would hand out values another node hands out too.
	async fn sequence_refusal(&mut self, sql: &str) -> Result<Option<route::Refusal>, WireError> {
		if crate::ddl::sequence_calls(sql).is_empty() {
			return Ok(None);
		}
		let striped: Vec<(String, String)> = match twopc::home_service(&self.app, "sequences").await
		{
			Ok(mut b) => {
				let rows = b
					.query(crate::ddl::LOAD_STRIPED_SQL, &[])
					.await
					.unwrap_or_default();
				b.close().await;
				rows.into_iter()
					.filter_map(|r| Some((r.first().cloned()??, r.get(1).cloned()??)))
					.collect()
			}
			Err(_) => Vec::new(),
		};
		let path = self.search_path.clone();
		Ok(crate::ddl::sequence_refusal(sql, |name| {
			let name = name.trim_matches('"');
			match name.split_once('.') {
				Some((s, n)) => striped.iter().any(|(a, b)| a == s && b == n),
				None => striped
					.iter()
					.any(|(a, b)| b == name && path.iter().any(|p| p == a)),
			}
		}))
	}

	/// A reference table's copies are written separately, so the write must compute the same
	/// values on every one: no function that is not immutable (now(), random(), nextval), no
	/// CURRENT_TIMESTAMP and friends, and for an INSERT no column default that calls one.
	async fn copies_refusal(&mut self, f: &Fanout) -> Result<Result<(), Message>, WireError> {
		let differ = |what: String| {
			refusal_message(
				route::NOT_ACROSS_NODES,
				&format!(
					"{what} would be computed separately on each copy of the reference table, and the copies would differ"
				),
				"Compute the value first and write it as a literal or a parameter.",
			)
		};
		if scatter::calls_the_clock(&f.sql) {
			return Ok(Err(differ("the current time".into())));
		}
		let functions = scatter::functions(&f.sql);
		if !functions.is_empty() {
			let names =
				String::from_utf8_lossy(&text_array(functions.iter().map(|s| s.as_bytes())))
					.into_owned();
			let rows = self
				.home_query(
					"select coalesce(string_agg(distinct proname::text, ', '), '') from pg_catalog.pg_proc \
					where proname = any($1::text[]) and provolatile <> 'i'",
					&[&names],
				)
				.await?;
			let rows = match rows {
				Ok(rows) => rows,
				Err(e) => return Ok(Err(e)),
			};
			if let Some(v) = rows.first().and_then(|r| r.first().cloned().flatten())
				&& !v.is_empty()
			{
				return Ok(Err(differ(format!("{v}()"))));
			}
		}
		if f.insert {
			for t in &f.written {
				let name = format!(
					"{}.{}",
					crate::catalog::quote_ident(&t.schema),
					crate::catalog::quote_ident(&t.table)
				);
				let rows = self
					.home_query(
						"select (select count(*) from pg_catalog.pg_attrdef d \
							where d.adrelid = $1::regclass and pg_catalog.pg_get_expr(d.adbin, d.adrelid) ~ '\\(') \
						+ (select count(*) from pg_catalog.pg_attribute a \
							where a.attrelid = $1::regclass and a.attidentity <> '')",
						&[&name],
					)
					.await?;
				let rows = match rows {
					Ok(rows) => rows,
					Err(e) => return Ok(Err(e)),
				};
				if rows
					.first()
					.and_then(|r| r.first().cloned().flatten())
					.is_some_and(|v| v != "0")
				{
					return Ok(Err(differ(format!("a column default of {t}"))));
				}
			}
		}
		Ok(Ok(()))
	}

	/// A query of Lepis's own on the client's home session: its rows as text, or the server's error.
	/// What waits there is the client's statement: its time limit, or its own cancel, ends it here.
	async fn home_query(
		&mut self,
		sql: &str,
		params: &[&str],
	) -> Result<Result<Vec<Vec<Option<String>>>, Message>, WireError> {
		let home = self.home();
		let values: Vec<Option<Vec<u8>>> =
			params.iter().map(|p| Some(p.as_bytes().to_vec())).collect();
		let msgs = [
			parse_message(sql, &[]),
			bind_message(&[0], &values, &[]),
			execute_message(),
			Message::new(b'S', vec![]),
		];
		self.send(home, &msgs).await?;
		let conn = self.conns.get_mut(&home).expect("connected");
		conn.prepared.remove("");
		let mut rows = Vec::new();
		let mut error = None;
		loop {
			let m = conn.reader.next().await?;
			match m.tag {
				b'D' => rows.push(
					wire::parse_data_row(&m.body)?
						.into_iter()
						.map(|c| c.map(|b| String::from_utf8_lossy(&b).into_owned()))
						.collect(),
				),
				b'E' => error = Some(m),
				b'Z' => return Ok(error.map_or(Ok(rows), Err)),
				_ => {}
			}
		}
	}
}

impl Part<'_> {
	async fn execute_sql(&mut self, sql: &str) -> Result<String, BackendError> {
		use crate::twopc::Participant;
		self.execute(sql).await
	}
}

/// The command tags of several nodes' parts as one: `UPDATE 3` and `UPDATE 4` are `UPDATE 7`.
fn sum_tags<'a>(tags: impl Iterator<Item = &'a str>) -> String {
	let tags: Vec<&str> = tags.collect();
	// `CREATE TABLE`, `ALTER TABLE`: no count to add up.
	if tags.iter().any(|t| {
		t.rsplit(' ')
			.next()
			.is_none_or(|w| w.parse::<u64>().is_err())
	}) {
		return tags.first().map(|t| t.to_string()).unwrap_or_default();
	}
	let tags = tags.into_iter();
	let mut verb: Option<Vec<String>> = None;
	let mut total: u64 = 0;
	for t in tags {
		let mut words: Vec<String> = t.split(' ').map(str::to_string).collect();
		let n = words.pop().and_then(|w| w.parse::<u64>().ok()).unwrap_or(0);
		total += n;
		verb.get_or_insert(words);
	}
	let mut words = verb.unwrap_or_default();
	words.push(total.to_string());
	words.join(" ")
}

// ---------------------------------------------------------------------------------------------
// Schema changes that cannot be atomic, and role changes (Phase 3).

/// A participant that keeps what each statement answered, for a job's reply. (In a mutex
/// only so that it is Sync, as ddl.rs's job runner needs; it is never locked.)
struct Recording<'a> {
	part: tokio::sync::Mutex<Part<'a>>,
	node: NodeId,
	tag: Option<String>,
	error: Option<Message>,
}

impl twopc::Participant for Recording<'_> {
	fn node(&self) -> NodeId {
		self.node
	}

	async fn execute(&mut self, sql: &str) -> Result<String, BackendError> {
		let r = self.part.get_mut().execute_sql(sql).await;
		match &r {
			Ok(t) => self.tag = Some(t.clone()),
			Err(BackendError::Refused(m)) => self.error = Some(m.clone()),
			Err(_) => {}
		}
		r
	}
}

impl Router {
	/// A statement no transaction block may hold (CREATE INDEX CONCURRENTLY, VACUUM, …) on a
	/// distributed table: each node runs it on its own, and `lepis.ddl_job_node` records where
	/// it ran. It cannot be all or nothing; a node that failed is named, with the nodes it did
	/// run on.
	async fn job(&mut self, sql: String, batch: Vec<Message>) -> Result<(), WireError> {
		let simple = batch.first().map(|m| m.tag) == Some(b'Q');
		let nodes: Vec<NodeId> = ddl::nodes(ddl::Target::Everywhere, &self.catalog);
		for n in &nodes {
			self.ensure_conn(*n).await?;
			self.catch_up_sets(*n).await?;
		}
		let unrecorded = |e: String| Outcome::Failed {
			at_parse: false,
			error: refusal_message(
				"08006",
				&format!("the job could not be recorded on the home node: {e}"),
				"Try again once the home node answers.",
			),
		};
		let mut log = match twopc::home_service(&self.app, "ddl job").await {
			Ok(b) => b,
			Err(e) => {
				self.answer(&batch, simple, None, unrecorded(e.to_string()));
				return Ok(());
			}
		};
		let job = match ddl::start_job(&mut log, &sql, &nodes).await {
			Ok(j) => j,
			Err(e) => {
				log.close().await;
				self.answer(&batch, simple, None, unrecorded(e.to_string()));
				return Ok(());
			}
		};
		// The chunked tables it changes (synced after it, below).
		let names: Vec<crate::catalog::RelationName> = match &*self.analyze(&sql) {
			Ok(stmts) => stmts
				.iter()
				.flat_map(|s| s.facts.tables.iter().map(|t| t.name.clone()))
				.collect(),
			Err(_) => Vec::new(),
		};
		let chunked = self.chunked_ddl(&names).unwrap_or_default();
		self.spread_cancel(&nodes);
		let mut parts: Vec<Recording> = self
			.conns
			.iter_mut()
			.filter(|(id, _)| nodes.contains(id))
			.map(|(id, conn)| Recording {
				part: tokio::sync::Mutex::new(Part { node: *id, conn }),
				node: *id,
				tag: None,
				error: None,
			})
			.collect();
		let states = ddl::run_job(&mut log, job, &sql, &mut parts).await;
		spread::clear(self.cancel_pid);
		// A chunked table's: its chunk tables made to match the shell, node by node.
		if !chunked.is_empty() && parts.iter().all(|p| p.tag.is_some()) {
			let sync: Vec<String> = chunked.iter().map(chunk::sync_sql).collect();
			for p in parts.iter_mut() {
				let mut part = p.part.lock().await;
				for q in &sync {
					if let Err(e) = part.execute_sql(q).await {
						p.tag = None;
						p.error = match e {
							BackendError::Refused(m) => Some(m),
							_ => None,
						};
						break;
					}
				}
			}
		}
		let tag = parts.iter().find_map(|p| p.tag.clone());
		let failed: Vec<(NodeId, Option<Message>)> = parts
			.iter()
			.filter(|p| p.tag.is_none())
			.map(|p| (p.node, p.error.clone()))
			.collect();
		drop(parts);
		log.close().await;
		let outcome = match (states, failed.first()) {
			(Ok(_), None) => Outcome::Rows(Vec::new(), Some(tag.unwrap_or_default())),
			(Err(e), None) => Outcome::Failed {
				at_parse: false,
				error: refusal_message(
					"08006",
					&format!(
						"every node ran the statement, but the job's record could not be updated: {e}"
					),
					"Nothing needs running again.",
				),
			},
			(_, Some((node, error))) => {
				let done: Vec<String> = nodes
					.iter()
					.filter(|n| !failed.iter().any(|(f, _)| f == *n))
					.map(|n| n.to_string())
					.collect();
				let (code, message) = match error {
					Some(m) => {
						let f = wire::parse_error_fields(&m.body);
						let get = |k: u8| {
							f.iter()
								.find(|(x, _)| *x == k)
								.map(|(_, v)| v.clone())
								.unwrap_or_default()
						};
						(get(b'C'), get(b'M'))
					}
					None => (
						"08006".to_string(),
						"the node could not be reached".to_string(),
					),
				};
				let hint = if done.is_empty() {
					"It ran on no node; fix the cause and run it again.".to_string()
				} else {
					format!(
						"It ran on {} and cannot be undone there; fix the cause and run it again where it failed (lepis.ddl_job_node lists each node).",
						done.join(", ")
					)
				};
				Outcome::Failed {
					at_parse: false,
					error: owned_error(&code, &format!("{message} (on {node}; job {job})"), &hint),
				}
			}
		};
		self.answer(&batch, simple, None, outcome);
		Ok(())
	}

	/// Copies the role statements home has run to every other node, once no transaction holds
	/// them. A statement that failed or was rolled back changed nothing on home, and copying
	/// home's roles again changes nothing either.
	async fn copy_roles(&mut self) -> Result<(), WireError> {
		if self.roles_owed.is_empty() {
			return Ok(());
		}
		self.wait_idle().await?;
		if self.in_tx() {
			return Ok(());
		}
		let changes = std::mem::take(&mut self.roles_owed);
		let mut missed: Vec<String> = Vec::new();
		for c in &changes {
			// The client's statement stands either way (home has it); a node that missed it is
			// named in a WARNING, and the role reconcile brings it in line.
			match roles::replicate(&self.app, &self.catalog, c).await {
				Ok(results) => {
					for (node, r) in results {
						if let Err(e) = r {
							missed.push(format!("{node}: {e}"));
						}
					}
				}
				Err(e) => missed.push(e),
			}
		}
		if !missed.is_empty() {
			let notice = Body::new()
				.byte(b'S')
				.cstr("WARNING")
				.byte(b'V')
				.cstr("WARNING")
				.byte(b'C')
				.cstr("01000")
				.byte(b'M')
				.cstr(&format!(
					"the role change was made on the home node but not copied to every node ({})",
					missed.join("; ")
				))
				.byte(b'H')
				.cstr("Lepis's role reconcile copies it once the node can take it; until then, logging in through that node may fail.")
				.byte(0)
				.message(b'N');
			// Before the ReadyForQuery that ends the statement, when it has not been sent yet.
			let at = last_ready(&self.out).unwrap_or(self.out.len());
			let bytes = notice.encode();
			self.out.splice(at..at, bytes);
		}
		Ok(())
	}

	/// Asks the home node which tables these indexes are on. Some: its error.
	async fn learn_index_owners(
		&mut self,
		names: Vec<crate::catalog::RelationName>,
	) -> Result<Option<Message>, WireError> {
		self.wait_idle().await?;
		let home = self.home();
		self.ensure_conn(home).await?;
		self.catch_up_sets(home).await?;
		let refs: Vec<String> = names.iter().map(ddl::index_ref).collect();
		let refs =
			String::from_utf8_lossy(&text_array(refs.iter().map(|s| s.as_bytes()))).into_owned();
		let rows = match self.home_query(ddl::INDEX_OWNERS_SQL, &[&refs]).await? {
			Ok(rows) => rows,
			Err(e) => return Ok(Some(e)),
		};
		for r in rows {
			let get = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
			self.index_owners.insert(
				crate::catalog::RelationName {
					schema: get(0),
					table: get(1),
				},
				crate::catalog::RelationName {
					schema: get(2),
					table: get(3),
				},
			);
		}
		Ok(None)
	}
}

/// Where the last ReadyForQuery in `out` starts, if there is one.
fn last_ready(out: &[u8]) -> Option<usize> {
	let mut i = 0;
	let mut last = None;
	while i + 5 <= out.len() {
		if out[i] == b'Z' {
			last = Some(i);
		}
		let len = u32::from_be_bytes([out[i + 1], out[i + 2], out[i + 3], out[i + 4]]) as usize;
		i += 1 + len;
	}
	last
}

/// An ErrorResponse with a SQLSTATE known only at run time (a node's own).
fn owned_error(code: &str, message: &str, hint: &str) -> Message {
	let mut b = Body::new()
		.byte(b'S')
		.cstr("ERROR")
		.byte(b'V')
		.cstr("ERROR")
		.byte(b'C')
		.cstr(code)
		.byte(b'M')
		.cstr(message);
	if !hint.is_empty() {
		b = b.byte(b'H').cstr(hint);
	}
	b.byte(0).message(b'E')
}

// ---------------------------------------------------------------------------------------------
// Streaming a read across nodes.
//
// Each node runs the worker as a named portal and hands it over a window at a time (Execute with
// a row count, then Flush): the merge pulls a node's next window only when that node's buffered
// rows are used up, so memory holds a window per node whatever the result's size, and a LIMIT
// that is reached closes every portal without reading the rest. Values only the home node can
// order are ranked again on each refill, on the home session itself (Flush, never Sync, so the
// portal survives).

/// Rows a node hands over per Execute.
const WINDOW: i32 = 1000;
/// The worker's portal on every node.
const PORTAL: &str = "lepis_w";
/// Rows are sent to the client whenever this much is waiting.
const FLUSH_AT: usize = 64 * 1024;
/// The room for answers that a client keeps while nothing runs for it.
const OUT_KEPT: usize = 4 * FLUSH_AT;
/// How long a client in transaction pooling keeps its node sessions to itself after a
/// transaction, before they go to the pool for any client.
const PARK: std::time::Duration = std::time::Duration::from_millis(50);

/// While others wait, a client that comes right back keeps its node sessions for a turn of this length: each
/// change of hands costs the round trips that clean the session.
const TURN: std::time::Duration = std::time::Duration::from_millis(10);

/// How soon "right back" is.
const RIGHT_BACK: std::time::Duration = std::time::Duration::from_millis(1);

/// What one window brought.
enum Pulled {
	/// The portal has more rows.
	More,
	Finished,
	Failed(Message),
	/// A replica's connection broke (only a replica's: a node's ends the session).
	Lost(WireError),
}

/// How a read across nodes ended (`gather_stream`).
enum Streamed {
	Answered,
	/// A replica refused its worker as a write (25006) before the client had anything.
	Refused,
	/// A replica's connection broke before the client had anything.
	Lost,
}

/// The cancel keys of the node sessions a statement runs on, beyond the one the cancel registry
/// points at, so that a client's cancel stops every node working for it.
pub(crate) mod spread {
	use std::collections::HashMap;
	use std::sync::{Mutex, OnceLock};

	use crate::cancel::Target;

	type Map = HashMap<i32, (Vec<u8>, Vec<Target>)>;

	fn map() -> &'static Mutex<Map> {
		static MAP: OnceLock<Mutex<Map>> = OnceLock::new();
		MAP.get_or_init(Default::default)
	}

	pub fn set(pid: i32, key: &[u8], targets: Vec<Target>) {
		map()
			.lock()
			.expect("cancel spread")
			.insert(pid, (key.to_vec(), targets));
	}

	pub fn clear(pid: i32) {
		map().lock().expect("cancel spread").remove(&pid);
	}

	/// Forwards a client's cancel to every node session of the statement it is running.
	pub async fn cancel(pid: i32, key: &[u8]) {
		let targets = {
			let m = map().lock().expect("cancel spread");
			match m.get(&pid) {
				Some((k, t)) if crate::scram::constant_time_eq(k, key) => t.clone(),
				_ => return,
			}
		};
		crate::twopc::join_all(
			targets
				.into_iter()
				.map(|t| async move {
					match crate::backend::open(&t.node, t.tls.as_ref()).await {
						Ok(mut s) => {
							let _ = crate::wire::write_all(
								&mut s,
								&crate::wire::cancel_request(t.pid, &t.key),
							)
							.await;
						}
						Err(e) => tracing::warn!(node = %t.node, "cancel not delivered: {e}"),
					}
				})
				.collect(),
		)
		.await;
	}
}

impl Router {
	/// Where a cancel for this session's connection to `node` goes.
	fn cancel_target(&self, node: NodeId) -> Option<crate::cancel::Target> {
		let (conn, n) = (self.conns.get(&node)?, self.node_of(node)?);
		let address = self.app.config.address_of(&n).ok()?;
		let tls = self.tls_of(&address);
		Some(crate::cancel::Target {
			node: address,
			tls,
			pid: conn.pid,
			key: conn.key.clone(),
		})
	}

	/// A cancel from the client now reaches every one of `nodes`.
	fn spread_cancel(&self, nodes: &[NodeId]) {
		let targets: Vec<_> = nodes
			.iter()
			.filter(|n| **n != self.cancel_node)
			.filter_map(|n| self.cancel_target(*n))
			.collect();
		if !targets.is_empty() {
			spread::set(self.cancel_pid, &self.cancel_key, targets);
		}
	}

	fn unspread_cancel(&self) {
		spread::clear(self.cancel_pid);
	}

	/// Reads one window of a node's portal into `buf`; `fields` gets its RowDescription.
	async fn pull(
		&mut self,
		node: NodeId,
		first: bool,
		buf: &mut VecDeque<Row>,
		fields: &mut Vec<Field>,
	) -> Result<Pulled, WireError> {
		match self.pull_window(node, first, buf, fields).await {
			Err(e) if replica::primary_of(node).is_some() => Ok(Pulled::Lost(e)),
			other => other,
		}
	}

	async fn pull_window(
		&mut self,
		node: NodeId,
		first: bool,
		buf: &mut VecDeque<Row>,
		fields: &mut Vec<Field>,
	) -> Result<Pulled, WireError> {
		if !first {
			self.send(
				node,
				&[
					Body::new().cstr(PORTAL).i32(WINDOW).message(b'E'),
					Message::new(b'H', vec![]),
				],
			)
			.await?;
		}
		let conn = self.conns.get_mut(&node).expect("connected");
		loop {
			let m = conn.reader.next().await?;
			match m.tag {
				b'T' => *fields = Field::parse_all(&m.body)?,
				b'D' => buf.push_back(wire::parse_data_row(&m.body)?),
				b's' => return Ok(Pulled::More),
				b'C' => return Ok(Pulled::Finished),
				b'E' => return Ok(Pulled::Failed(m)),
				b'N' | b'A' | b'S' => put_message(&mut self.out, &m),
				_ => {}
			}
		}
	}

	/// Closes every node's portal and ends its extended-protocol run; returns whether a node's
	/// transaction is now failed.
	async fn end_portals(&mut self, nodes: &[NodeId]) -> Result<bool, WireError> {
		let close = [
			Body::new().byte(b'P').cstr(PORTAL).message(b'C'),
			Message::new(b'S', vec![]),
		];
		let mut lost = Vec::new();
		for n in nodes {
			if let Err(e) = self.send(*n, &close).await {
				if replica::primary_of(*n).is_none() {
					return Err(e);
				}
				lost.push(*n);
			}
		}
		let mut failed = false;
		for n in nodes {
			if lost.contains(n) {
				continue;
			}
			let conn = self.conns.get_mut(n).expect("connected");
			loop {
				let m = match conn.reader.next().await {
					Ok(m) => m,
					// A replica that breaks here has given every row it was asked for.
					Err(_) if replica::primary_of(*n).is_some() => {
						lost.push(*n);
						break;
					}
					Err(e) => return Err(e),
				};
				match m.tag {
					b'N' | b'A' | b'S' => put_message(&mut self.out, &m),
					b'Z' => {
						failed |= m.body.first() == Some(&b'E');
						break;
					}
					_ => {}
				}
			}
		}
		for n in lost {
			self.replica_down(n);
		}
		Ok(failed)
	}

	/// A read across nodes, merged as the rows arrive (see the section's header). Node `i`'s
	/// worker runs on `on[i]`: the node, or its replica. A replica that refuses its worker as a
	/// write, or whose connection breaks, before anything reached the client leaves the read
	/// unanswered (`Refused`, `Lost`), and `gather` runs it again on the nodes; once the client
	/// has rows, a broken replica ends the session.
	#[allow(clippy::too_many_arguments)]
	async fn gather_stream(
		&mut self,
		nodes: &[NodeId],
		on: &[NodeId],
		p: &scatter::Planned,
		d: &DescribeResult,
		shown_fields: &[Field],
		bind: Option<&BindMsg>,
		result_formats: &[i16],
		batch: &[Message],
		simple: bool,
	) -> Result<Streamed, WireError> {
		let home = self.home();
		let (pformats, values) = match bind {
			Some(b) => (b.param_formats.clone(), b.values.clone()),
			None => (Vec::new(), Vec::new()),
		};
		crate::turns::over();
		let replicas = on != nodes;
		// A replica whose connection broke, and how.
		let mut lost: Option<(NodeId, WireError)> = None;
		self.spread_cancel(on);
		for (n, at) in nodes.iter().zip(on) {
			// Each node reads only the rows it owns (scatter::per_node_workers); checked above that
			// every node has its worker.
			let open = [
				parse_message(p.worker_sql_for(*n).unwrap_or_default(), &d.params),
				bind_portal(PORTAL, &pformats, &values, &p.formats),
				Body::new().byte(b'P').cstr(PORTAL).message(b'D'),
				Body::new().cstr(PORTAL).i32(WINDOW).message(b'E'),
				Message::new(b'H', vec![]),
			];
			if let Err(e) = self.send(*at, &open).await {
				if replica::primary_of(*at).is_none() || lost.is_some() {
					return Err(e);
				}
				lost = Some((*at, e));
				continue;
			}
			self.conns
				.get_mut(at)
				.expect("connected")
				.prepared
				.remove("");
		}
		let k = nodes.len();
		let mut bufs: Vec<VecDeque<Row>> = vec![VecDeque::new(); k];
		let mut finished = vec![false; k];
		let mut types: Vec<u32> = Vec::new();
		let mut error: Option<Message> = None;
		for i in 0..k {
			if lost.as_ref().is_some_and(|(at, _)| *at == on[i]) {
				finished[i] = true;
				continue;
			}
			let mut fields = Vec::new();
			let mut buf = std::mem::take(&mut bufs[i]);
			match self.pull(on[i], true, &mut buf, &mut fields).await? {
				Pulled::More => {}
				Pulled::Finished => finished[i] = true,
				Pulled::Failed(e) => {
					finished[i] = true;
					error.get_or_insert(e);
				}
				Pulled::Lost(e) => {
					finished[i] = true;
					if lost.is_some() {
						return Err(e);
					}
					lost = Some((on[i], e));
				}
			}
			bufs[i] = buf;
			// A user type's oid is each node's own: the types are the home node's (it ranks
			// them), and the nodes need only agree on the shape.
			let t: Vec<u32> = fields.iter().map(|f| f.oid).collect();
			if i == 0 || nodes[i] == home {
				if i > 0 && t.len() != types.len() && error.is_none() {
					error = Some(refusal_message(
						"XX000",
						"the nodes answered with different columns (is the schema the same on every node?)",
						"",
					));
				}
				types = t;
			} else if error.is_none() && t.len() != types.len() {
				error = Some(refusal_message(
					"XX000",
					"the nodes answered with different columns (is the schema the same on every node?)",
					"",
				));
			}
		}
		let ranks_sync = !on.contains(&home);

		let mut emitted: u64 = 0;
		let mut head = false;
		let result: Result<(), Message> = 'run: {
			if lost.is_some() {
				break 'run Err(refusal_message(
					"08006",
					"a read replica's connection broke",
					"",
				));
			}
			if let Some(e) = error.take() {
				break 'run Err(e);
			}
			if !p.merge.streams(&types) {
				// Groups (one row per group and node) or a DISTINCT Lepis cannot order itself:
				// every window, then the buffered merge.
				for i in 0..k {
					while !finished[i] {
						let mut buf = std::mem::take(&mut bufs[i]);
						let mut f = Vec::new();
						match self.pull(on[i], false, &mut buf, &mut f).await? {
							Pulled::More => {}
							Pulled::Finished => finished[i] = true,
							Pulled::Failed(e) => break 'run Err(e),
							Pulled::Lost(e) => {
								lost = Some((on[i], e));
								break 'run Err(refusal_message(
									"08006",
									"a read replica's connection broke",
									"",
								));
							}
						}
						bufs[i] = buf;
					}
				}
				let failed = self.end_portals(on).await?;
				self.unspread_cancel();
				let all: Vec<Vec<Row>> = bufs.into_iter().map(Vec::from).collect();
				let answers: Vec<Answer> = all
					.into_iter()
					.map(|rows| Answer {
						fields: types
							.iter()
							.map(|t| Field {
								oid: *t,
								..Field::text("")
							})
							.collect(),
						rows,
						tag: String::new(),
					})
					.collect();
				if failed && self.in_tx() {
					self.fails_here(&[]);
				}
				let rows = self.combine(home, p, d, result_formats, &answers).await?;
				let outcome = match rows {
					Ok(rows) => Outcome::Rows(rows, None),
					Err(e) => Outcome::Failed {
						at_parse: false,
						error: refusal_message(e.code, &e.message, e.hint.as_deref().unwrap_or("")),
					},
				};
				self.answer(batch, simple, Some((d, shown_fields)), outcome);
				return Ok(Streamed::Answered);
			}
			let mut merge = match p.merge.row_merge(k, &types, &p.formats) {
				Ok(m) => m,
				Err(e) => break 'run Err(merge_error(&e)),
			};
			// Ranked again after every refill: a rank is good for the window it was asked for.
			loop {
				let requests = match merge.needs_ranks(&bufs) {
					Ok(r) => r,
					Err(e) => break 'run Err(merge_error(&e)),
				};
				let ranks = if requests.is_empty() {
					Ranks::new()
				} else {
					match self.rank(home, &requests, ranks_sync).await? {
						Ok(r) => r,
						Err(e) => break 'run Err(merge_error(&e)),
					}
				};
				let mut rows = Vec::new();
				let step = merge.step(&mut bufs, &finished, &ranks, &mut rows);
				if !rows.is_empty() {
					if !head {
						self.stream_head(batch, simple, d, shown_fields);
						head = true;
					}
					for r in &rows {
						self.out.extend_from_slice(&data_row(r).encode());
					}
					emitted += rows.len() as u64;
					if self.out.len() >= FLUSH_AT {
						self.flush_client().await?;
					}
				}
				match step {
					Err(e) => break 'run Err(merge_error(&e)),
					Ok(merge::Step::Done) => break 'run Ok(()),
					Ok(merge::Step::Need(i)) => {
						let mut buf = std::mem::take(&mut bufs[i]);
						let mut f = Vec::new();
						match self.pull(on[i], false, &mut buf, &mut f).await? {
							Pulled::More => {}
							Pulled::Finished => finished[i] = true,
							Pulled::Failed(e) => break 'run Err(e),
							Pulled::Lost(e) => {
								lost = Some((on[i], e));
								break 'run Err(refusal_message(
									"08006",
									"a read replica's connection broke",
									"",
								));
							}
						}
						bufs[i] = buf;
					}
				}
			}
		};
		let alive: Vec<NodeId> = on
			.iter()
			.copied()
			.filter(|n| lost.as_ref().is_none_or(|(at, _)| at != n))
			.collect();
		let failed = self.end_portals(&alive).await?;
		self.unspread_cancel();
		if let Some((at, e)) = lost {
			self.replica_down(at);
			if head {
				return Err(e);
			}
			tracing::warn!(node = ?replica::primary_of(at), "a read replica's connection broke mid-read ({e}); the read runs on the nodes");
			return Ok(Streamed::Lost);
		}
		if (failed || result.is_err()) && self.in_tx() {
			self.fails_here(&[]);
		}
		if replicas
			&& !head && let Err(e) = &result
			&& wire::parse_error_fields(&e.body)
				.into_iter()
				.any(|(k, v)| k == b'C' && v == replica::READ_ONLY)
		{
			return Ok(Streamed::Refused);
		}
		match result {
			Err(e) if !head => {
				self.answer(
					batch,
					simple,
					Some((d, shown_fields)),
					Outcome::Failed {
						at_parse: false,
						error: e,
					},
				);
			}
			result => {
				if !head {
					self.stream_head(batch, simple, d, shown_fields);
				}
				self.stream_tail(batch, simple, result.map(|_| emitted));
			}
		}
		Ok(Streamed::Answered)
	}

	/// What the client is sent before the rows: as `answer` sends it.
	fn stream_head(
		&mut self,
		batch: &[Message],
		simple: bool,
		d: &DescribeResult,
		fields: &[Field],
	) {
		if simple {
			if !fields.is_empty() {
				self.out
					.extend_from_slice(&Field::message(fields, |_| 0).encode());
			}
			return;
		}
		let formats = batch
			.iter()
			.find(|m| m.tag == b'B')
			.and_then(|m| BindMsg::parse(&m.body).ok())
			.map(|b| b.result_formats)
			.unwrap_or_default();
		for m in batch {
			match m.tag {
				b'P' => self
					.out
					.extend_from_slice(&Message::new(b'1', vec![]).encode()),
				b'B' => self
					.out
					.extend_from_slice(&Message::new(b'2', vec![]).encode()),
				b'D' => {
					if m.body.first() == Some(&b'S') {
						self.out
							.extend_from_slice(&parameter_description(&d.params).encode());
					}
					if fields.is_empty() {
						self.out
							.extend_from_slice(&Message::new(b'n', vec![]).encode());
					} else if m.body.first() == Some(&b'S') {
						self.out
							.extend_from_slice(&Field::message(fields, |_| 0).encode());
					} else {
						let fmt = |i: usize| match formats.as_slice() {
							[] => 0,
							[f] => *f,
							fs => fs.get(i).copied().unwrap_or(0),
						};
						self.out
							.extend_from_slice(&Field::message(fields, fmt).encode());
					}
				}
				b'E' => return,
				_ => {}
			}
		}
	}

	/// What the client is sent after the rows: the count, or the error that stopped them.
	fn stream_tail(&mut self, batch: &[Message], simple: bool, result: Result<u64, Message>) {
		let ready = Body::new().byte(self.tx_status_now()).message(b'Z');
		let end = match &result {
			Ok(n) => Body::new().cstr(&format!("SELECT {n}")).message(b'C'),
			Err(e) => e.clone(),
		};
		if simple {
			self.out.extend_from_slice(&end.encode());
			self.out.extend_from_slice(&ready.encode());
			return;
		}
		for m in batch {
			match m.tag {
				b'E' => self.out.extend_from_slice(&end.encode()),
				b'S' => self.out.extend_from_slice(&ready.encode()),
				_ => {}
			}
		}
	}
}

/// An ErrorResponse for a merge that could not be made.
fn merge_error(e: &MergeError) -> Message {
	refusal_message(e.code, &e.message, e.hint.as_deref().unwrap_or(""))
}

fn bind_portal(
	portal: &str,
	param_formats: &[i16],
	values: &[Option<Vec<u8>>],
	result_formats: &[i16],
) -> Message {
	let mut b = Body::new()
		.cstr(portal)
		.cstr("")
		.bytes(&(param_formats.len() as u16).to_be_bytes());
	for f in param_formats {
		b = b.bytes(&f.to_be_bytes());
	}
	b = b.bytes(&(values.len() as u16).to_be_bytes());
	for v in values {
		b = match v {
			None => b.i32(-1),
			Some(v) => b.i32(v.len() as i32).bytes(v),
		};
	}
	b = b.bytes(&(result_formats.len() as u16).to_be_bytes());
	for f in result_formats {
		b = b.bytes(&f.to_be_bytes());
	}
	b.message(b'B')
}

// ---------------------------------------------------------------------------------------------
// Transaction pooling, and the cluster's settings.
//
// In transaction mode (the default) a client holds node
// sessions only while a transaction (or an unfinished batch) needs them: whenever it is idle
// they go back to a pool per (node, role), and the next statement takes one from there (the
// one this client left, when it is still there), or connects. A backend another session left is
// reset first (DISCARD ALL). What made the session the client's is put back on whatever
// backend it lands on: its startup parameters, its SETs (the same replay a new node gets) and its
// prepared statements (parsed again where they are missing, as on any node). What cannot be put
// back (LISTEN, a temporary table, a cursor WITH HOLD, SQL PREPARE, a session advisory lock,
// LOAD) is refused in transaction mode, with the setting named. With the cluster setting
// `pool_mode` = `session`, a client keeps its node sessions for as long as it is connected, as with
// one Postgres, and each client holds a backend on every node it has touched.

/// The cluster's settings the router reads (`lepis.cluster.settings`, a JSON object).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settings {
	/// `pool_mode` is not `session`.
	pub transaction_pool: bool,
	/// `route_claim`: the JWT claim (in `request.jwt.claims`) that holds a transaction's shard key.
	pub route_claim: Option<String>,
	/// `route_claim_keyspace`: the keyspace that claim is a value of (optional with one keyspace).
	pub route_claim_keyspace: Option<String>,
	/// `read_replicas`: each node's read replica, by node name (replica.rs).
	pub read_replicas: std::collections::BTreeMap<String, replica::Replica>,
	/// The cluster's `join_*` caps (join.rs), as they were set.
	pub join: serde_json::Value,
	/// `ack_timeout_ms`: how long a switch waits for the routers (`ended.rs`).
	pub ack_timeout: std::time::Duration,
}

impl Default for Settings {
	fn default() -> Settings {
		Settings {
			transaction_pool: true,
			route_claim: None,
			route_claim_keyspace: None,
			read_replicas: Default::default(),
			join: serde_json::Value::Null,
			ack_timeout: crate::ops::Settings::default().ack_timeout,
		}
	}
}

impl Settings {
	pub fn from_json(text: &str) -> Settings {
		let v: serde_json::Value = serde_json::from_str(text).unwrap_or_default();
		let s = |k: &str| {
			v.get(k)
				.and_then(|x| x.as_str())
				.filter(|x| !x.is_empty())
				.map(str::to_string)
		};
		Settings {
			transaction_pool: s("pool_mode").as_deref() != Some("session"),
			route_claim: s("route_claim"),
			route_claim_keyspace: s("route_claim_keyspace"),
			read_replicas: replica::from_settings(v.get("read_replicas")),
			ack_timeout: crate::ops::Settings::from_json(&v, &serde_json::Value::Null).ack_timeout,
			join: serde_json::Value::Object(
				v.as_object()
					.map(|o| {
						o.iter()
							.filter(|(k, _)| k.starts_with("join_"))
							.map(|(k, v)| (k.clone(), v.clone()))
							.collect()
					})
					.unwrap_or_default(),
			),
		}
	}
}

pub(crate) mod settings {
	use std::collections::HashMap;
	use std::sync::{Arc, Mutex, OnceLock};
	use std::time::{Duration, Instant};

	use super::Settings;
	use crate::backend::Backend;
	use crate::server::App;

	/// How often a session looks at the cluster's settings again.
	pub const FRESH: Duration = Duration::from_secs(2);
	/// How old a reading may be before the next session to ask reads them again.
	const READ_EVERY: Duration = Duration::from_secs(1);
	/// How long a reading may take. A session waits for it before its statement is planned, and a home
	/// cut off without a word would keep it for ever: a COMMIT that has to be refused then hangs. With
	/// an earlier reading to go on by it is short; the first has none but the defaults.
	const ANSWER: Duration = Duration::from_secs(1);
	const FIRST_ANSWER: Duration = Duration::from_secs(8);

	struct Entry {
		settings: Arc<Settings>,
		read_at: Instant,
		reading: bool,
		/// The connection the last reading used, kept for the next one.
		conn: Option<Backend>,
	}

	fn cache() -> &'static Mutex<HashMap<String, Entry>> {
		static CACHE: OnceLock<Mutex<HashMap<String, Entry>>> = OnceLock::new();
		CACHE.get_or_init(Default::default)
	}

	/// One reading over `b`, or None (no column yet, the node said no, or it went away).
	async fn read(b: &mut Backend) -> Option<Settings> {
		let rows = b
			.query("select settings::text from lepis.cluster where id = 1", &[])
			.await
			.ok()?;
		Some(
			rows.first()
				.and_then(|r| r.first().cloned().flatten())
				.map(|t| Settings::from_json(&t))
				.unwrap_or_default(),
		)
	}

	/// The cluster's settings. A reading is shared by every session of the process for a
	/// second; then the first session to ask reads them again (over the connection the last
	/// reading kept) while the others go on with the reading they have. A cluster without the
	/// column has the defaults, and a home node that does not answer leaves the last reading.
	pub async fn get(app: &Arc<App>) -> Arc<Settings> {
		let key = format!("{}/{}", app.config.home(), app.config.service.database);
		let mut limit = FIRST_ANSWER;
		let conn = {
			let mut c = cache().lock().expect("settings");
			match c.get_mut(&key) {
				// A reading under way is left to itself (unless its session went away mid-read
				// and left it marked for 10 s).
				Some(e)
					if e.read_at.elapsed() < READ_EVERY
						|| (e.reading && e.read_at.elapsed() < Duration::from_secs(10)) =>
				{
					return e.settings.clone();
				}
				// The home has not been heard from for the catalog's maximum age: not asked.
				Some(e) if app.freshness.stale_at(Instant::now()).is_some() => {
					return e.settings.clone();
				}
				Some(e) => {
					e.reading = true;
					limit = ANSWER;
					e.conn.take()
				}
				None => None,
			}
		};
		let asked = async {
			let mut conn = match conn {
				Some(b) => Some(b),
				None => crate::twopc::home_service(app, "settings").await.ok(),
			};
			let mut fresh = match conn.as_mut() {
				Some(b) => read(b).await,
				None => None,
			};
			if fresh.is_none() && conn.is_some() {
				// The kept connection went away (or belonged to a runtime that ended): once more.
				conn = crate::twopc::home_service(app, "settings").await.ok();
				if let Some(b) = conn.as_mut() {
					fresh = read(b).await;
				}
			}
			(fresh, conn)
		};
		let (fresh, conn) = tokio::time::timeout(limit, asked)
			.await
			.unwrap_or((None, None));
		let conn = fresh.as_ref().and(conn);
		// A home that does not answer changes nothing: a session-mode cluster stays one through a failover.
		let mut c = cache().lock().expect("settings");
		let settings = match fresh {
			Some(s) => Arc::new(s),
			None => c.get(&key).map(|e| e.settings.clone()).unwrap_or_default(),
		};
		c.insert(
			key,
			Entry {
				settings: settings.clone(),
				read_at: Instant::now(),
				reading: false,
				conn,
			},
		);
		settings
	}

	#[cfg(test)]
	mod tests {
		use super::*;

		#[tokio::test]
		async fn a_home_that_says_nothing_leaves_the_last_reading_and_keeps_nobody() {
			// It takes connections and never answers, as a link cut without a word looks.
			let silent = tokio::net::TcpListener::bind("127.0.0.1:0")
				.await
				.expect("bind");
			let config = crate::config::Config::from_map(&HashMap::from([
				(
					"LEPIS_HOME".to_string(),
					silent.local_addr().expect("address").to_string(),
				),
				("LEPIS_HOME_SSLMODE".to_string(), "disable".to_string()),
				("LEPIS_SERVICE_USER".to_string(), "lepis".to_string()),
				("LEPIS_SERVICE_PASSWORD".to_string(), "x".to_string()),
				("LEPIS_SERVICE_DATABASE".to_string(), "app".to_string()),
			]))
			.expect("config");
			let app = App::new(config).expect("app");
			let key = format!("{}/{}", app.config.home(), app.config.service.database);
			let last = Settings::from_json(r#"{"pool_mode": "session"}"#);
			let old = Instant::now() - READ_EVERY;
			cache().lock().expect("settings").insert(
				key.clone(),
				Entry {
					settings: Arc::new(last),
					read_at: old,
					reading: false,
					conn: None,
				},
			);
			// Never heard: not asked at all.
			let from = Instant::now();
			assert!(!get(&app).await.transaction_pool, "the last reading");
			assert!(
				from.elapsed() < Duration::from_millis(500),
				"{:?}",
				from.elapsed()
			);
			// Heard a moment ago, silent now.
			app.freshness.heard(Instant::now());
			let from = Instant::now();
			assert!(!get(&app).await.transaction_pool, "the last reading");
			let took = from.elapsed();
			assert!(took >= ANSWER && took < ANSWER * 3, "{took:?}");
		}
	}
}

mod pool {
	use std::collections::HashMap;
	use std::sync::{Mutex, OnceLock};
	use std::time::{Duration, Instant};

	use super::Conn;

	/// (node address and database, role, what the client gave at its login (`given_at_login`)): a RESET
	/// brings back what the backend was opened with, so it goes only to a client that gave the same.
	pub type Key = (String, String, String);

	/// Every idle backend past its time is closed, whoever asks. Each gives back its node's slot.
	pub(super) fn close_old() {
		let mut p = pools().lock().expect("pool");
		p.retain(|_, idle| {
			idle.retain(|(at, _, _)| at.elapsed() < IDLE_FOR);
			!idle.is_empty()
		});
	}

	/// Closes the longest-idle backend of this role on this node, if there is one.
	pub(super) fn close_one(node: &str, role: &str) {
		close_oldest(&mut pools().lock().expect("pool"), |k| {
			k.0 == node && k.1 == role
		});
	}

	fn close_oldest(p: &mut Pools, of: impl Fn(&Key) -> bool) -> bool {
		let oldest = p
			.iter()
			.filter(|(key, idle)| of(key) && !idle.is_empty())
			.min_by_key(|(_, idle)| idle[0].0)
			.map(|(key, _)| key.clone());
		let Some(key) = oldest else {
			return false;
		};
		if let Some(idle) = p.get_mut(&key) {
			idle.remove(0);
			if idle.is_empty() {
				p.remove(&key);
			}
		}
		true
	}

	/// Closes the longest-idle backend on this node, of any role. False if it holds none.
	pub(super) fn evict(node: &str) -> bool {
		close_oldest(&mut pools().lock().expect("pool"), |k| k.0 == node)
	}

	/// Idle backends kept per key; more are closed.
	const MAX_IDLE: usize = 64;
	/// An idle backend older than this is closed rather than handed out.
	const IDLE_FOR: Duration = Duration::from_secs(300);

	/// (when it came back, the session that left it, the backend).
	type Pools = HashMap<Key, Vec<(Instant, i32, Conn)>>;

	fn pools() -> &'static Mutex<Pools> {
		static POOLS: OnceLock<Mutex<Pools>> = OnceLock::new();
		POOLS.get_or_init(Default::default)
	}

	/// A backend for session `me`: the one it left itself if it is still there (nothing to reset),
	/// else the most recent; the owner says which.
	pub(super) fn take(key: &Key, me: i32) -> Option<(i32, Conn)> {
		let mut p = pools().lock().expect("pool");
		let idle = p.get_mut(key)?;
		idle.retain(|(at, _, _)| at.elapsed() < IDLE_FOR);
		let i = idle
			.iter()
			.rposition(|(_, owner, _)| *owner == me)
			.or_else(|| idle.len().checked_sub(1))?;
		let (_, owner, c) = idle.remove(i);
		Some((owner, c))
	}

	pub(super) fn put(key: Key, owner: i32, conn: Conn) {
		let mut p = pools().lock().expect("pool");
		let idle = p.entry(key).or_default();
		if idle.len() < MAX_IDLE {
			idle.push((Instant::now(), owner, conn));
		}
	}

	/// How many idle backends the pool holds for a node address and role (tests).
	pub fn idle(node: &str, role: &str) -> usize {
		let p = pools().lock().expect("pool");
		(p.iter())
			.filter(|((n, r, _), _)| n == node && r == role)
			.map(|(_, idle)| idle.len())
			.sum()
	}
}

/// How often idle backends past their time are closed.
const CLOSE_OLD_IDLE_EVERY: std::time::Duration = std::time::Duration::from_secs(30);

/// Closes idle backends past their time, for as long as the router runs, so they stop counting
/// against the node when nobody is asking for one.
pub async fn close_old_idle() {
	loop {
		tokio::time::sleep(CLOSE_OLD_IDLE_EVERY).await;
		pool::close_old();
	}
}

/// What a client's turn at a node's gate came to.
enum Turn {
	/// It has a backend from the pool, in `conns`.
	Taken,
	/// It may open one, holding this slot; None when nothing limits it.
	Open(Option<crate::gate::Slot>),
}

/// A client that waited its whole turn at a gate is told so, and its connection ends.
fn pool_full_error(wait: std::time::Duration) -> crate::wire::ErrorFields {
	crate::wire::ErrorFields::fatal(
		"53300",
		format!(
			"no database connection came free within {} seconds",
			wait.as_secs()
		),
	)
	.with_hint("Connect again and retry. A long transaction keeps its connection from other clients until it ends.")
}

/// A slot of the home node for a client signing in to a pooled session: its turn in line, closing an
/// idle backend of any role if that makes room. None when nothing limits it.
///
/// A login always opens a backend, so one of its role's idle ones closes for it: a client that signs in
/// again for each statement would leave one more idle each time.
pub async fn sign_in_slot(
	app: &crate::server::App,
	node: &str,
	role: &str,
) -> Result<Option<crate::gate::Slot>, crate::wire::ErrorFields> {
	let Some(gate) = app.gates.of(node) else {
		return Ok(None);
	};
	pool::close_one(node, role);
	let deadline = tokio::time::Instant::now() + app.gates.wait;
	let ticket = gate.join();
	loop {
		if ticket.first() {
			if let Some(slot) = gate.try_slot() {
				return Ok(Some(slot));
			}
			if pool::evict(node) {
				continue;
			}
		}
		if !ticket.wait(deadline).await {
			return Err(pool_full_error(app.gates.wait));
		}
	}
}

/// Idle backends in the pool for a node address (`host:port/database`) and role, for tests.
pub fn pooled(node: &str, role: &str) -> usize {
	pool::idle(node, role)
}

impl Router {
	/// Whether this client's sessions are pooled: the cluster's setting, and not a role that keeps its own.
	fn pooled(&self) -> bool {
		self.settings.transaction_pool && !self.app.config.session_roles.contains(&self.role)
	}

	fn pool_key(&self, node: NodeId) -> Option<pool::Key> {
		let n = self.node_of(node)?;
		Some((
			format!("{}:{}/{}", n.host, n.port, n.dbname),
			self.role.clone(),
			session::given_at_login(&self.startup),
		))
	}

	/// Whether every node session can go back to the pool now: nothing in flight or waiting, no
	/// transaction, no COPY.
	fn can_release(&self) -> bool {
		self.pooled()
			&& !self.conns.is_empty()
			&& self.inflight.is_empty()
			&& self.queued.is_empty()
			&& self.batch.is_empty()
			&& self.tx_status == b'I'
			&& self.pinned.is_none()
			&& self.unbound_begin.is_none()
			&& self.participants.is_empty()
			&& self.copy_in.is_none()
			&& self.copy_split.is_none()
			&& !self.skip_until_sync
			&& self.roles_owed.is_empty()
	}

	/// Sets the node sessions aside at the end of a transaction. They go to the pool when the client
	/// stays idle for `PARK` (`publish`): a busy client takes its own back without touching the pool,
	/// and its cancel key keeps pointing at them meanwhile, since nobody else can have them. While
	/// another client waits for a backend of one of their nodes, they go as soon as this one does not
	/// come right back, and at the end of its `TURN` at the latest.
	async fn release(&mut self) -> Result<(), WireError> {
		// Before anybody else can have them.
		self.close_left_behind();
		self.parked.extend(self.conns.drain());
		let now = tokio::time::Instant::now();
		let wanted = |c: &Conn| c.slot.as_ref().is_some_and(crate::gate::Slot::wanted);
		self.in_turn = self.parked.iter().any(|(_, c)| wanted(c));
		if !self.in_turn {
			self.parked_until = Some(now + PARK);
		} else if (self.parked.iter()).any(|(_, c)| wanted(c) && now - c.since >= TURN) {
			self.publish();
		} else {
			self.parked_until = Some(now + RIGHT_BACK);
		}
		Ok(())
	}

	/// Gives the sessions set aside back to the pool as they are: one is reset only if another
	/// session takes it (`take_pooled`).
	fn publish(&mut self) {
		self.parked_until = None;
		if self.parked.is_empty() {
			return;
		}
		for (node, c) in std::mem::take(&mut self.parked) {
			if let Some(key) = self.pool_key(node) {
				let gate = self.app.gates.of(&key.0);
				pool::put(key, self.cancel_pid, c);
				if let Some(gate) = gate {
					gate.wake();
				}
			}
		}
		// A cancel now reaches no backend (pid 0 is nobody's).
		if let Some(home) = self.catalog.home()
			&& let Ok(address) = self.app.config.address_of(home)
		{
			let tls = self.tls_of(&address);
			self.app.cancels.retarget(
				self.cancel_pid,
				crate::cancel::Target {
					node: address,
					tls,
					pid: 0,
					key: vec![0; 4],
				},
			);
		}
		self.cancel_node = NodeId(i32::MIN);
	}

	/// This client's turn at the node's gate: a backend from the pool, or a slot to open one with,
	/// closing an idle backend of another role if that makes room. Waits its turn in line.
	async fn slot_for(&mut self, node: NodeId) -> Result<Turn, WireError> {
		let gate = if self.pooled() {
			self.pool_key(node)
				.and_then(|key| self.app.gates.of(&key.0).map(|gate| (gate, key.0)))
		} else {
			None
		};
		let Some((gate, address)) = gate else {
			return Ok(if self.take_pooled(node).await? {
				Turn::Taken
			} else {
				Turn::Open(None)
			});
		};
		let wait = self.app.gates.wait;
		let deadline = tokio::time::Instant::now() + wait;
		let ticket = gate.join();
		loop {
			if ticket.first() {
				if self.take_pooled(node).await? {
					return Ok(Turn::Taken);
				}
				if let Some(slot) = gate.try_slot() {
					return Ok(Turn::Open(Some(slot)));
				}
				if pool::evict(&address) {
					continue;
				}
			}
			if !ticket.wait(deadline).await {
				self.end_with = Some(pool_full_error(wait).message());
				return Err(WireError::Protocol(format!(
					"waited {} seconds for a connection to {node}",
					wait.as_secs()
				)));
			}
		}
	}

	/// A backend from the pool, set up as this client's: its startup parameters first (DISCARD
	/// ALL put the pooled backend's own back).
	async fn take_pooled(&mut self, node: NodeId) -> Result<bool, WireError> {
		if !self.pooled() {
			return Ok(false);
		}
		let Some(key) = self.pool_key(node) else {
			return Ok(false);
		};
		let Some((owner, mut c)) = pool::take(&key, self.cancel_pid) else {
			return Ok(false);
		};
		if owner == self.cancel_pid {
			// The backend this session left: still exactly as it was.
			self.conns.insert(node, c.taken());
			return Ok(true);
		}
		// Another session's: DISCARD ALL, then this client's own startup parameters.
		if !c.discard_all().await {
			return Ok(false);
		}
		c.sets_list = self.sets_list;
		let sets: Vec<String> = self
			.startup
			.iter()
			.filter(|(k, _)| {
				!matches!(k.as_str(), "user" | "database" | "replication" | "options")
					&& k.bytes()
						.all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.')
			})
			.map(|(k, v)| {
				format!(
					"select pg_catalog.set_config({}, {}, false)",
					crate::catalog::quote_literal(k),
					crate::catalog::quote_literal(v)
				)
			})
			.collect();
		if !sets.is_empty() {
			let ok = async {
				c.reader
					.get_mut()
					.write_all(&wire::query(&sets.join(";\n")).encode())
					.await?;
				c.reader.get_mut().flush().await?;
				let mut ok = true;
				loop {
					let m = c.reader.next().await?;
					match m.tag {
						b'E' => ok = false,
						b'Z' => return Ok::<bool, WireError>(ok),
						_ => {}
					}
				}
			}
			.await;
			if !matches!(ok, Ok(true)) {
				return Ok(false);
			}
		}
		self.conns.insert(node, c.taken());
		Ok(true)
	}

	/// Reads the cluster's settings again when the last reading is old.
	async fn refresh_settings(&mut self) {
		if self.settings_read.elapsed() >= settings::FRESH {
			self.settings = settings::get(&self.app).await;
			self.settings_read = std::time::Instant::now();
		}
	}
}

// ---------------------------------------------------------------------------------------------
// COPY … FROM STDIN split by row (route.rs `copy`).
//
// Lepis answers the client's COPY itself: every node of the keyspace runs the same COPY, the
// client's data is cut into rows, and each row goes to the node that owns its shard key. Outside
// a transaction block the nodes commit together (two-phase); inside one, each node joins it.

/// Bytes of rows buffered for one node before they are sent.
const COPY_CHUNK: usize = 64 * 1024;
/// How much of one chunk's rows a COPY into a chunked table holds before sending them.
const CHUNK_COPY_BUFFER: usize = 1 << 20;

/// A COPY the router is splitting.
struct CopySplit {
	nodes: Vec<NodeId>,
	splitter: route::copy::Splitter,
	keyspace: String,
	/// Per node: CopyData bytes waiting to be sent.
	pending: HashMap<NodeId, Vec<u8>>,
	/// The client used the simple protocol (ReadyForQuery follows CopyDone).
	simple: bool,
	/// Each node's COPY is in a transaction of its own (committed together at the end).
	implicit: bool,
	/// The first problem with the data; the COPY fails at its end.
	error: Option<Message>,
	/// A chunked table's COPY: its rows by (node, chunk), each COPYed into its chunk table.
	chunked: Option<ChunkedCopy>,
}

/// A COPY into a chunked table: a node can run one COPY at a time and holds
/// many chunks, so rows wait by (node, chunk) and go as a COPY into that chunk table, in the
/// node's transaction, whenever a buffer fills and at the end. No staging table: a temporary one
/// would stop the two-phase commit (PREPARE refuses a transaction that used one).
struct ChunkedCopy {
	keyspace: crate::catalog::Keyspace,
	table: crate::catalog::RelationName,
	/// The client's COPY, renamed onto each chunk table as it is sent.
	sql: String,
	/// CopyData each chunk's COPY starts with (a header line, binary's header) and ends with.
	header: Vec<u8>,
	trailer: Vec<u8>,
	buffers: HashMap<(NodeId, u32), Vec<u8>>,
	rows: u64,
}

impl Router {
	async fn copy_start(
		&mut self,
		nodes: Vec<NodeId>,
		sql: String,
		batch: Vec<Message>,
	) -> Result<(), WireError> {
		let simple = batch.first().map(|m| m.tag) == Some(b'Q');
		let home = self.home();
		let fail = |this: &mut Self, code: &'static str, message: &str, hint: &str| {
			let o = Outcome::Failed {
				at_parse: false,
				error: refusal_message(code, message, hint),
			};
			this.answer(&batch, simple, None, o);
		};
		let c = match route::copy::read(&sql) {
			Ok(c) => c,
			Err(r) => {
				fail(self, r.code, &r.message, &r.hint);
				return Ok(());
			}
		};
		// The table, its shard key and the key's place among the COPY's columns.
		let facts = match &*self.analyze(&sql) {
			Ok(v) => v.first().map(|s| s.facts.clone()),
			Err(_) => None,
		};
		let Some(table) = facts
			.and_then(|f| f.tables.into_iter().next())
			.map(|t| t.name)
		else {
			fail(
				self,
				route::NOT_ACROSS_NODES,
				"Lepis could not tell which table this COPY writes",
				"Name the table with its schema.",
			);
			return Ok(());
		};
		let Some(crate::catalog::RelationKind::Sharded {
			keyspace,
			key_column,
		}) = self.catalog.relations.get(&table).cloned()
		else {
			fail(
				self,
				route::NOT_ACROSS_NODES,
				"Lepis can split a COPY only into a distributed table",
				"COPY into the table on its node.",
			);
			return Ok(());
		};
		for n in nodes.iter().chain(std::iter::once(&home)) {
			self.ensure_conn(*n).await?;
			self.catch_up_sets(*n).await?;
		}
		let name = format!(
			"{}.{}",
			crate::catalog::quote_ident(&table.schema),
			crate::catalog::quote_ident(&table.table)
		);
		let cols = self
			.home_query(
				"select attname::text, pg_catalog.format_type(atttypid, null) from pg_catalog.pg_attribute \
				where attrelid = $1::regclass and attnum > 0 and not attisdropped and attgenerated = '' \
				order by attnum",
				&[&name],
			)
			.await?;
		let cols = match cols {
			Ok(cols) => cols,
			Err(error) => {
				let o = Outcome::Failed {
					at_parse: false,
					error,
				};
				self.answer(&batch, simple, None, o);
				return Ok(());
			}
		};
		let all: Vec<(String, String)> = cols
			.into_iter()
			.map(|r| {
				(
					r.first().cloned().flatten().unwrap_or_default(),
					r.get(1).cloned().flatten().unwrap_or_default(),
				)
			})
			.collect();
		let named: Vec<String> = match &c.columns {
			Some(v) => v.clone(),
			None => all.iter().map(|(n, _)| n.clone()).collect(),
		};
		// A second key (Phase 5): its column too, and only into chunk tables.
		let second_col = match self.catalog.second_keys.get(&table) {
			Some(s) => match named.iter().position(|n| n == s) {
				Some(i) => Some(i),
				None => {
					fail(
						self,
						route::NOT_ACROSS_NODES,
						&format!(
							"a COPY into {table} across nodes must include its second key column {s}"
						),
						"Add both distribution keys to the COPY's column list.",
					);
					return Ok(());
				}
			},
			None => None,
		};
		let Some(key_col) = named.iter().position(|n| *n == key_column) else {
			fail(
				self,
				route::NOT_ACROSS_NODES,
				&format!(
					"a COPY into {table} across nodes must include its distribution key column {key_column}"
				),
				"Add the distribution key to the COPY's column list.",
			);
			return Ok(());
		};
		let binary = c.options.format == route::copy::Format::Binary;
		if binary {
			let key_type = all
				.iter()
				.find(|(n, _)| *n == key_column)
				.map(|(_, t)| t.clone())
				.unwrap_or_default();
			let ks_type = self
				.catalog
				.keyspaces
				.get(&keyspace)
				.map(|k| k.key_type.sql_name().to_string())
				.unwrap_or_default();
			if key_type != ks_type {
				fail(
					self,
					route::NOT_ACROSS_NODES,
					&format!(
						"a binary COPY across nodes needs {key_column} to be of the keyspace's type {ks_type}, not {key_type}"
					),
					"Use COPY's text or csv format.",
				);
				return Ok(());
			}
		}

		// Every node in a transaction, then in COPY.
		let implicit = !self.in_tx();
		if implicit {
			for n in &nodes {
				let conn = self.conns.get_mut(n).expect("connected");
				if let Err(e) = (Part { node: *n, conn }).execute_sql("begin").await {
					self.rollback_nodes(&nodes).await;
					let msg = e.to_string();
					fail(self, "08006", &msg, "");
					return Ok(());
				}
			}
		} else if let Some(r) = self.enter_tx(&nodes).await? {
			fail(self, r.code, &r.message, &r.hint);
			return Ok(());
		}
		// A chunked table: no COPY starts on the nodes yet; the client is told to send its data
		// by Lepis itself, and each chunk's rows go as they gather (`flush_chunk`).
		if self.catalog.chunked.contains(&table)
			&& let Some(ks) = self.catalog.keyspaces.get(&keyspace).cloned()
		{
			let mut g = Body::new()
				.byte(u8::from(binary))
				.bytes(&(named.len() as u16).to_be_bytes());
			for _ in &named {
				g = g.bytes(&u16::from(binary).to_be_bytes());
			}
			if !simple {
				for m in &batch {
					match m.tag {
						b'P' => self
							.out
							.extend_from_slice(&Message::new(b'1', vec![]).encode()),
						b'B' => self
							.out
							.extend_from_slice(&Message::new(b'2', vec![]).encode()),
						b'D' => self
							.out
							.extend_from_slice(&Message::new(b'n', vec![]).encode()),
						_ => {}
					}
				}
			}
			self.out.extend_from_slice(&g.message(b'G').encode());
			self.spread_cancel(&nodes);
			self.copy_split = Some(CopySplit {
				nodes,
				splitter: route::copy::Splitter::new(c.options, key_col).with_second(second_col),
				keyspace,
				pending: HashMap::new(),
				simple,
				implicit,
				error: None,
				chunked: Some(ChunkedCopy {
					keyspace: ks,
					table,
					sql,
					header: Vec::new(),
					trailer: Vec::new(),
					buffers: HashMap::new(),
					rows: 0,
				}),
			});
			return Ok(());
		}
		self.spread_cancel(&nodes);
		let mut copy_in: Option<Message> = None;
		let mut error: Option<Message> = None;
		let mut copying: Vec<NodeId> = Vec::new();
		for n in &nodes {
			self.send(*n, &[wire::query(&sql)]).await?;
			let conn = self.conns.get_mut(n).expect("connected");
			conn.prepared.remove("");
			loop {
				let m = conn.reader.next().await?;
				match m.tag {
					b'G' => {
						copy_in.get_or_insert(m);
						copying.push(*n);
						break;
					}
					b'E' => {
						error.get_or_insert(m);
					}
					b'Z' => break,
					b'N' => put_message(&mut self.out, &m),
					_ => {}
				}
			}
		}
		if error.is_some() || copy_in.is_none() {
			// A node refused the COPY: end it on the others and answer with the refusal.
			self.copy_abort(&copying, "a node refused the COPY").await?;
			if implicit {
				self.rollback_nodes(&nodes).await;
			} else {
				self.fails_here(&[]);
			}
			self.unspread_cancel();
			let e = error
				.unwrap_or_else(|| refusal_message("XX000", "a node did not start the COPY", ""));
			self.answer(
				&batch,
				simple,
				None,
				Outcome::Failed {
					at_parse: true,
					error: e,
				},
			);
			return Ok(());
		}
		// The client is told to send its data.
		if !simple {
			for m in &batch {
				match m.tag {
					b'P' => self
						.out
						.extend_from_slice(&Message::new(b'1', vec![]).encode()),
					b'B' => self
						.out
						.extend_from_slice(&Message::new(b'2', vec![]).encode()),
					b'D' => self
						.out
						.extend_from_slice(&Message::new(b'n', vec![]).encode()),
					_ => {}
				}
			}
		}
		self.out
			.extend_from_slice(&copy_in.expect("checked").encode());
		self.copy_split = Some(CopySplit {
			nodes,
			splitter: route::copy::Splitter::new(c.options, key_col).with_second(second_col),
			keyspace,
			pending: HashMap::new(),
			simple,
			implicit,
			error: None,
			chunked: None,
		});
		Ok(())
	}

	/// Ends every node's COPY with CopyFail and reads each answer to its ReadyForQuery.
	async fn copy_abort(&mut self, nodes: &[NodeId], why: &str) -> Result<(), WireError> {
		for n in nodes {
			let fail = Body::new().cstr(why).message(b'f');
			self.send(*n, &[fail]).await?;
		}
		for n in nodes {
			let conn = self.conns.get_mut(n).expect("connected");
			loop {
				let m = conn.reader.next().await?;
				if m.tag == b'Z' {
					break;
				}
			}
		}
		Ok(())
	}

	/// One message from the client while a split COPY runs.
	async fn copy_message(&mut self, m: Message) -> Result<(), WireError> {
		let Some(mut cs) = self.copy_split.take() else {
			return Ok(());
		};
		match m.tag {
			b'd' => {
				if cs.error.is_none() {
					match cs.splitter.push(&m.body) {
						Ok(pieces) => self.copy_route(&mut cs, pieces),
						Err(e) => cs.error = Some(refusal_message("22P04", &e, "")),
					}
					for n in cs.nodes.clone() {
						if cs.pending.get(&n).is_some_and(|p| p.len() >= COPY_CHUNK) {
							let bytes = cs.pending.remove(&n).unwrap_or_default();
							self.send_raw(n, &bytes).await?;
						}
					}
					let full: Vec<(NodeId, u32)> = cs
						.chunked
						.as_ref()
						.map(|c| {
							c.buffers
								.iter()
								.filter(|(_, b)| b.len() >= CHUNK_COPY_BUFFER)
								.map(|(k, _)| *k)
								.collect()
						})
						.unwrap_or_default();
					for k in full {
						if cs.error.is_none() {
							self.flush_chunk(&mut cs, k).await?;
						}
					}
				}
				self.copy_split = Some(cs);
			}
			b'c' => {
				if cs.error.is_none() {
					match cs.splitter.finish() {
						Ok(pieces) => self.copy_route(&mut cs, pieces),
						Err(e) => cs.error = Some(refusal_message("22P04", &e, "")),
					}
				}
				self.copy_end(cs, None).await?;
			}
			b'f' => {
				let why = cstr(&m.body);
				self.copy_end(cs, Some(why)).await?;
			}
			// Postgres ignores these during COPY: a client may send them without noticing the
			// statement was a COPY.
			b'H' | b'S' => self.copy_split = Some(cs),
			other => {
				return Err(WireError::Protocol(format!(
					"unexpected message '{}' during COPY",
					char::from(other)
				)));
			}
		}
		Ok(())
	}

	/// Each piece to the node buffers it belongs in.
	fn copy_route(&self, cs: &mut CopySplit, pieces: Vec<route::copy::Piece>) {
		use route::copy::{Key, Piece};
		let frame = |bytes: &[u8]| {
			let mut out = Vec::with_capacity(bytes.len() + 5);
			out.push(b'd');
			out.extend_from_slice(&((bytes.len() + 4) as u32).to_be_bytes());
			out.extend_from_slice(bytes);
			out
		};
		if let Some(cc) = cs.chunked.as_mut() {
			for p in pieces {
				match p {
					Piece::Everyone(bytes) => cc.header.extend(frame(&bytes)),
					Piece::End(bytes) => cc.trailer.extend(frame(&bytes)),
					Piece::Row { key, second, bytes } => {
						let hashed = |t: crate::hash::KeyType, k: &Key, seed: u64| match k {
							Key::Null => {
								Err("a row's distribution key is NULL, so it has no chunk"
									.to_string())
							}
							Key::Text(v) => t.hash_text_value(v, seed).map_err(|e| e.to_string()),
							Key::Binary(v) => {
								t.hash_binary_value(v, seed).map_err(|e| e.to_string())
							}
						};
						let ks = &cc.keyspace;
						// A second key is hashed with the first's hash as its seed (Phase 5).
						let hash = hashed(ks.key_type, &key, ks.seed).and_then(|h| {
							match (ks.second, &second) {
								(Some(t), Some(s)) => hashed(t, s, h as u64),
								(None, _) => Ok(h),
								(Some(_), None) => {
									Err("the COPY does not name the second key".to_string())
								}
							}
						});
						let at = hash.and_then(|h| {
							let c = cc
								.keyspace
								.chunk_of_hash(h)
								.ok_or_else(|| "the keyspace has no chunks".to_string())?;
							Ok((cc.keyspace.owner_of_hash(h), c.number))
						});
						match at {
							Ok((n, c)) if cs.nodes.contains(&n) => {
								cc.buffers.entry((n, c)).or_default().extend(frame(&bytes));
							}
							Ok((n, _)) => {
								cs.error = Some(refusal_message(
									route::NOT_ACROSS_NODES,
									&format!(
										"a row belongs to {n}, which this COPY does not write"
									),
									"Try again: the cluster changed while the COPY ran.",
								));
								return;
							}
							Err(e) => {
								cs.error = Some(refusal_message(
									route::NOT_ACROSS_NODES,
									&format!("COPY across nodes: {e}"),
									"Give every row its distribution key.",
								));
								return;
							}
						}
					}
				}
			}
			return;
		}
		for p in pieces {
			match p {
				Piece::Everyone(bytes) | Piece::End(bytes) => {
					for n in &cs.nodes {
						cs.pending.entry(*n).or_default().extend(frame(&bytes));
					}
				}
				Piece::Row { key, bytes, .. } => {
					let owner = match &key {
						Key::Null => {
							Err("a row's distribution key is NULL, so it has no node".to_string())
						}
						Key::Text(v) => self
							.catalog
							.owner(&cs.keyspace, v)
							.map_err(|e| e.to_string()),
						Key::Binary(v) => self
							.catalog
							.owner_binary(&cs.keyspace, v)
							.map_err(|e| e.to_string()),
					};
					match owner {
						Ok(n) if cs.nodes.contains(&n) => {
							cs.pending.entry(n).or_default().extend(frame(&bytes));
						}
						Ok(n) => {
							cs.error = Some(refusal_message(
								route::NOT_ACROSS_NODES,
								&format!("a row belongs to {n}, which this COPY does not write"),
								"Try again: the cluster changed while the COPY ran.",
							));
							return;
						}
						Err(e) => {
							cs.error = Some(refusal_message(
								route::NOT_ACROSS_NODES,
								&format!("COPY across nodes: {e}"),
								"Give every row its distribution key.",
							));
							return;
						}
					}
				}
			}
		}
	}

	/// One chunk's buffered rows as a COPY into its chunk table, in its node's transaction.
	async fn flush_chunk(&mut self, cs: &mut CopySplit, k: (NodeId, u32)) -> Result<(), WireError> {
		let Some(cc) = cs.chunked.as_mut() else {
			return Ok(());
		};
		let Some(rows) = cc.buffers.remove(&k) else {
			return Ok(());
		};
		let (node, number) = k;
		let Some(sql) = chunk::copy_into_sql(&cc.sql, &chunk::chunk_relation(&cc.table, number))
		else {
			cs.error = Some(refusal_message(
				route::NOT_ACROSS_NODES,
				"Lepis could not read this COPY into a chunked table",
				"COPY with a plain column list and options.",
			));
			return Ok(());
		};
		let mut bytes = cc.header.clone();
		bytes.extend(rows);
		self.send(node, &[wire::query(&sql)]).await?;
		let conn = self.conns.get_mut(&node).expect("connected");
		conn.prepared.remove("");
		let mut error = None;
		let mut started = false;
		loop {
			let m = conn.reader.next().await?;
			match m.tag {
				b'G' => {
					started = true;
					break;
				}
				b'E' => error = Some(m),
				b'Z' => break,
				b'N' => put_message(&mut self.out, &m),
				_ => {}
			}
		}
		if !started {
			cs.error = error.or_else(|| {
				Some(refusal_message(
					"XX000",
					"a node did not start the COPY",
					"",
				))
			});
			return Ok(());
		}
		let trailer = cs
			.chunked
			.as_ref()
			.map(|c| c.trailer.clone())
			.unwrap_or_default();
		bytes.extend(trailer);
		bytes.extend(Message::new(b'c', vec![]).encode());
		self.send_raw(node, &bytes).await?;
		let conn = self.conns.get_mut(&node).expect("connected");
		loop {
			let m = conn.reader.next().await?;
			match m.tag {
				b'C' => {
					let n = cstr(&m.body)
						.rsplit(' ')
						.next()
						.and_then(|v| v.parse::<u64>().ok())
						.unwrap_or(0);
					if let Some(cc) = cs.chunked.as_mut() {
						cc.rows += n;
					}
				}
				b'E' => {
					cs.error.get_or_insert(m);
				}
				b'N' => put_message(&mut self.out, &m),
				b'Z' => break,
				_ => {}
			}
		}
		Ok(())
	}

	/// The end of a COPY into a chunked table: the rest of every chunk's rows, then the nodes
	/// commit together or none does, as for any COPY across nodes.
	async fn copy_end_chunked(
		&mut self,
		mut cs: CopySplit,
		fail: Option<String>,
	) -> Result<(), WireError> {
		if fail.is_none() && cs.error.is_none() {
			let mut keys: Vec<(NodeId, u32)> = cs
				.chunked
				.as_ref()
				.map(|c| c.buffers.keys().copied().collect())
				.unwrap_or_default();
			keys.sort();
			for k in keys {
				if cs.error.is_some() {
					break;
				}
				self.flush_chunk(&mut cs, k).await?;
			}
		}
		self.unspread_cancel();
		let total = cs.chunked.as_ref().map_or(0, |c| c.rows);
		let error = match (fail, cs.error.take()) {
			(Some(why), _) => Some(refusal_message(
				"57014",
				&format!("COPY from stdin failed: {why}"),
				"",
			)),
			(None, e) => e,
		};
		self.finish_copy(cs.nodes, cs.simple, cs.implicit, error, total)
			.await
	}

	/// CopyDone (`fail` None) or CopyFail from the client: each node finishes, the nodes commit
	/// together or none does, and the client gets one answer.
	async fn copy_end(&mut self, mut cs: CopySplit, fail: Option<String>) -> Result<(), WireError> {
		if cs.chunked.is_some() {
			return self.copy_end_chunked(cs, fail).await;
		}
		let failing = fail.is_some() || cs.error.is_some();
		let mut pending = std::mem::take(&mut cs.pending);
		for n in &cs.nodes {
			let mut bytes = pending.remove(n).unwrap_or_default();
			let end = if failing {
				Body::new()
					.cstr("the COPY across nodes failed")
					.message(b'f')
			} else {
				Message::new(b'c', vec![])
			};
			bytes.extend_from_slice(&end.encode());
			self.send_raw(*n, &bytes).await?;
		}
		let mut total: u64 = 0;
		let mut error: Option<Message> = None;
		for n in &cs.nodes {
			let conn = self.conns.get_mut(n).expect("connected");
			loop {
				let m = conn.reader.next().await?;
				match m.tag {
					b'C' => {
						total += cstr(&m.body)
							.rsplit(' ')
							.next()
							.and_then(|v| v.parse::<u64>().ok())
							.unwrap_or(0);
					}
					b'E' => {
						error.get_or_insert(m);
					}
					b'N' => put_message(&mut self.out, &m),
					b'Z' => break,
					_ => {}
				}
			}
		}
		self.unspread_cancel();
		let error = match (fail, cs.error) {
			(Some(why), _) => Some(refusal_message(
				"57014",
				&format!("COPY from stdin failed: {why}"),
				"",
			)),
			(None, Some(e)) => Some(e),
			(None, None) => error,
		};
		self.finish_copy(cs.nodes, cs.simple, cs.implicit, error, total)
			.await
	}

	/// A COPY across nodes' end: rolled back on an error, else committed together (two-phase),
	/// and the client answered.
	async fn finish_copy(
		&mut self,
		nodes: Vec<NodeId>,
		simple: bool,
		implicit: bool,
		error: Option<Message>,
		total: u64,
	) -> Result<(), WireError> {
		let error = match error {
			Some(e) => {
				if implicit {
					self.rollback_nodes(&nodes).await;
				} else {
					self.fails_here(&[]);
				}
				Some(e)
			}
			None if implicit => {
				let coordinator = self.coordinator();
				let nodes = nodes.clone();
				let mut parts: Vec<Part> = self
					.conns
					.iter_mut()
					.filter(|(id, _)| nodes.contains(id))
					.map(|(id, conn)| Part { node: *id, conn })
					.collect();
				coordinator
					.commit(&mut parts)
					.await
					.err()
					.map(|e| e.to_message())
			}
			None => None,
		};
		let sent_error = error.is_some();
		match error {
			Some(e) => self.out.extend_from_slice(&e.encode()),
			None => self.out.extend_from_slice(
				&Body::new()
					.cstr(&format!("COPY {total}"))
					.message(b'C')
					.encode(),
			),
		}
		if simple {
			let z = Body::new().byte(self.tx_status_now()).message(b'Z');
			self.out.extend_from_slice(&z.encode());
		} else if sent_error {
			// After an error in the extended protocol, everything up to the next Sync is
			// skipped, as Postgres skips it.
			self.skip_until_sync = true;
		}
		Ok(())
	}

	async fn send_raw(&mut self, node: NodeId, bytes: &[u8]) -> Result<(), WireError> {
		let c = self.conns.get_mut(&node).expect("connected");
		c.reader.get_mut().write_all(bytes).await?;
		c.reader.get_mut().flush().await?;
		Ok(())
	}
}

// ---------------------------------------------------------------------------------------------
// Routing by a JWT claim (the cluster settings `route_claim`, `route_claim_keyspace`).
//
// The data API opens each request's transaction with `set_config('request.jwt.claims', …, true)`
// and lets row-level security keep a tenant to its rows. With `route_claim` naming the claim
// that holds the shard key (`tenant_id`, say), the router reads it there and sends the whole
// transaction to that tenant's node: a statement on that keyspace's tables that names no key, or
// would be read across nodes, runs on the tenant's node alone, and one that names another key is
// refused. The claims are set on every node the transaction reaches.

/// The shard key a transaction's JWT claim names.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Claim {
	keyspace: String,
	value: String,
	node: NodeId,
	/// Set for the transaction (`set_config(…, true)`, SET LOCAL), not the session.
	local: bool,
	/// The claims, as set.
	json: String,
}

impl Router {
	/// The claim a statement's `request.jwt.claims` names, when the cluster routes by one.
	fn claim_from(&self, json: &str, local: bool) -> Option<Result<Claim, route::Refusal>> {
		let name = self.settings.route_claim.as_ref()?;
		let v: serde_json::Value = serde_json::from_str(json).ok()?;
		let value = match v.get(name)? {
			serde_json::Value::String(s) => s.clone(),
			serde_json::Value::Number(n) => n.to_string(),
			_ => return None,
		};
		let keyspace = match &self.settings.route_claim_keyspace {
			Some(k) => k.clone(),
			None if self.catalog.keyspaces.len() == 1 => self
				.catalog
				.keyspaces
				.keys()
				.next()
				.cloned()
				.unwrap_or_default(),
			None => {
				return Some(Err(route::Refusal {
					code: "F0000",
					message: format!(
						"the cluster routes by the JWT claim {name} but has several keyspaces"
					),
					hint: "Name the claim's keyspace in the cluster setting route_claim_keyspace."
						.into(),
				}));
			}
		};
		Some(
			self.catalog
				.owner(&keyspace, &value)
				.map(|node| Claim {
					keyspace: keyspace.clone(),
					value: value.clone(),
					node,
					local,
					json: json.to_string(),
				})
				.map_err(|e| route::Refusal {
					code: "22023",
					message: format!(
						"the JWT claim {name} = {value} is not a key of {keyspace}: {e}"
					),
					hint: "Issue the token with a valid key.".into(),
				}),
		)
	}

	/// A statement's route inside a transaction routed by a claim.
	fn claimed(
		&self,
		r: Route,
		facts: &route::Facts,
		params: &[ParamValue],
		c: &Claim,
	) -> Result<Route, route::Refusal> {
		let mut mine = false;
		let mut other = false;
		for t in &facts.tables {
			match self.catalog.relations.get(&t.name) {
				Some(crate::catalog::RelationKind::Sharded { keyspace, .. })
					if *keyspace == c.keyspace =>
				{
					mine = true;
					for v in t.key_values.iter().flatten() {
						if !self.claim_matches(v, params, c) {
							return Err(route::Refusal {
								code: "42501",
								message: format!(
									"this statement names another key of {} than the transaction's JWT claim ({})",
									c.keyspace, c.value
								),
								hint: "A transaction routed by its JWT claim may name only that claim's key."
									.into(),
							});
						}
					}
				}
				Some(crate::catalog::RelationKind::Sharded { .. }) => other = true,
				_ => {}
			}
		}
		if !mine || other {
			return Ok(r);
		}
		Ok(match r {
			Route::Node(_)
			| Route::Scatter(_)
			| Route::SplitCopy(_)
			| Route::Fanout {
				same_count: false, ..
			} => Route::Node(c.node),
			r => r,
		})
	}

	fn claim_matches(&self, v: &route::KeyValue, params: &[ParamValue], c: &Claim) -> bool {
		use crate::hash::KeyType;
		let key_type = self.catalog.keyspaces.get(&c.keyspace).map(|k| k.key_type);
		let same = |s: &str| match key_type {
			Some(KeyType::Int2 | KeyType::Int4 | KeyType::Int8) => {
				match (s.trim().parse::<i128>(), c.value.trim().parse::<i128>()) {
					(Ok(a), Ok(b)) => a == b,
					_ => false,
				}
			}
			Some(KeyType::Numeric) => match (
				merge::Dec::parse(s.trim()),
				merge::Dec::parse(c.value.trim()),
			) {
				(Some(a), Some(b)) => a.order(&b) == std::cmp::Ordering::Equal,
				_ => false,
			},
			Some(KeyType::Uuid) => {
				let n = |x: &str| {
					x.chars()
						.filter(|ch| ch.is_ascii_hexdigit())
						.collect::<String>()
						.to_ascii_lowercase()
				};
				n(s) == n(&c.value)
			}
			Some(KeyType::Bpchar) => s.trim_end_matches(' ') == c.value.trim_end_matches(' '),
			_ => s == c.value,
		};
		match v {
			route::KeyValue::Const(s) => same(s),
			route::KeyValue::Cast(inner, _) => self.claim_matches(inner, params, c),
			route::KeyValue::Param(i) => match i
				.checked_sub(1)
				.and_then(|i| params.get(i))
				.map(ParamValue::value)
			{
				Some(ParamValue::Text(t)) => same(t),
				// A binary value: its node must be the claim's (its exact value is not read here).
				Some(ParamValue::Binary(b)) => {
					self.catalog.owner_binary(&c.keyspace, b).ok() == Some(c.node)
				}
				_ => false,
			},
			route::KeyValue::Null | route::KeyValue::Pair(..) => false,
		}
	}

	/// What sets the claims on a node the transaction (or session) reaches later.
	fn claim_replay(c: &Claim) -> String {
		format!(
			"select pg_catalog.set_config('request.jwt.claims', {}, {})",
			crate::catalog::quote_literal(&c.json),
			c.local
		)
	}
}

type Analysed = Result<Vec<Statement>, AnalyzeError>;

/// For each statement of a text whether Postgres runs it without a snapshot, and it names no table: what begins, ends or
/// sets, SHOW, LISTEN and NOTIFY. LOCK takes none either, but names one.
fn takes_no_snapshot(a: &Analysed) -> Vec<bool> {
	let all = pieces::known(a);
	if a.is_err() && all.is_empty() {
		return vec![false];
	}
	(all.iter())
		.map(|s| {
			!s.unread
				&& matches!(
					s.facts.kind,
					route::Kind::Transaction | route::Kind::Session
				)
		})
		.collect()
}

fn row_too_long() -> route::Refusal {
	route::Refusal {
		code: crate::parse::TOO_DEEP_CODE,
		message: "This statement has a row of operator signs or comments that is too long for Lepis to read.".into(),
		hint: "Put spaces between them.".into(),
	}
}

#[derive(Default)]
struct Acc {
	targets: Vec<NodeId>,
	tx_verbs: Vec<TxVerb>,
	sessions: Vec<(SessionVerb, String)>,
	data: bool,
	/// Statements other than transaction control and session state.
	statements: usize,
	/// Reads across nodes: the nodes and the statement.
	gathers: Vec<(Vec<NodeId>, String)>,
	/// EXPLAINs of a read on one node.
	explains: Vec<(NodeId, String)>,
	/// Writes every one of several nodes runs.
	fanouts: Vec<Fanout>,
	/// Statements for a node other than home that call a sequence (L15).
	off_home: Vec<String>,
	/// Schema changes that cannot run in a transaction block, for every node (a job each).
	jobs: Vec<String>,
	/// Role changes, to copy to every node once home has them.
	roles: Vec<RoleChange>,
	/// Indexes whose tables decide where a statement goes (`INDEX_OWNERS_SQL`).
	index_owners: Vec<crate::catalog::RelationName>,
	/// COPY … FROM STDIN into a sharded table, for its nodes.
	copies: Vec<(Vec<NodeId>, String)>,
	/// The JWT claim this batch set (`route_claim`).
	claim: Option<Claim>,
	/// The batch message being considered.
	msg: usize,
	/// (message, statement within it, the statement naming its chunk tables).
	rewrites: Vec<(usize, usize, String)>,
}

/// What a statement on a chunked table needs (`Router::chunk_step`).
enum ChunkStep {
	/// As it is: no chunked table, or the shell answers it.
	Plain,
	/// Its text naming the chunk tables.
	Rewrite(String),
	/// An INSERT whose rows fall in several chunks: one statement per (node, chunk).
	Split(Fanout),
	/// A COPY FROM into a chunked table, split by row through the staging path.
	Copy(Vec<NodeId>),
	Refuse(route::Refusal),
}

/// A write several nodes run as it is (route.rs `Route::Fanout`).
#[derive(Clone, Debug)]
struct Fanout {
	nodes: Vec<NodeId>,
	sql: String,
	/// A reference table's copies: every node must change the same number of rows.
	same_count: bool,
	insert: bool,
	written: Vec<crate::catalog::RelationName>,
	/// Each node's own statement (an INSERT split by its rows), else `sql` everywhere.
	per_node: Option<Vec<String>>,
	/// For a split INSERT: the original row numbers each node got, to put RETURNING back in
	/// the order of the VALUES.
	rows: Option<Vec<Vec<usize>>>,
	/// A schema change (ddl.rs): every node, one transaction each, committed together.
	ddl: bool,
	/// Each node's statement is several (a chunked table's DDL with its chunks' sync): sent as a
	/// simple query, the client told the `tag_at`th's command tag.
	simple: bool,
	tag_at: usize,
	/// Each node's look before a schema change, in the same transaction (`chunk::before_change_sql`): a
	/// query of its own, so an error's position in the client's statement stays right.
	before: Option<Vec<String>>,
}

/// Ends when a client waits for one of the backends a session has set aside.
fn asked_for(parked: &[(NodeId, Conn)]) -> impl Future<Output = ()> + use<'_> {
	let mut asked: Vec<_> = (parked.iter())
		.filter_map(|(_, c)| c.slot.as_ref())
		.map(|s| Box::pin(s.asked_for()))
		.collect();
	std::future::poll_fn(
		move |cx| match asked.iter_mut().any(|a| a.as_mut().poll(cx).is_ready()) {
			true => std::task::Poll::Ready(()),
			false => std::task::Poll::Pending,
		},
	)
}

enum Event {
	Client(Message),
	/// Reading from the client failed: it is gone, and nothing more is said to it.
	ClientGone(WireError),
	Node(NodeId, Message),
	/// Reading from this node's connection failed.
	NodeLost(NodeId, WireError),
	/// The client stayed idle past `PARK`, or another waits for one: its node sessions go to the pool.
	Idle,
	/// The router is stopping.
	Shutdown,
}

impl Event {
	fn client(m: Result<Message, WireError>) -> Event {
		match m {
			Ok(m) => Event::Client(m),
			Err(e) => Event::ClientGone(e),
		}
	}
}

/// A batch with the texts its plan made for it (`rewrites_due`: a chunked table's statement names the
/// chunk): the batch to send; the one the client sent, when they differ, for a statement that waits or
/// runs again and is planned from the start; and the rewritten text of each Bind, by its place.
#[allow(clippy::type_complexity)]
fn rewritten(
	mut batch: Vec<Message>,
	due: Vec<(usize, String)>,
) -> (Vec<Message>, Option<Vec<Message>>, Vec<(usize, String)>) {
	let mut asked = None;
	let mut binds = Vec::new();
	for (i, text) in due {
		match batch.get(i).map(|m| m.tag) {
			Some(b'Q') => {
				if asked.is_none() {
					asked = Some(batch.clone());
				}
				batch[i] = wire::query(&text);
			}
			Some(b'B') => binds.push((i, text)),
			_ => {}
		}
	}
	(batch, asked, binds)
}

/// Waits, up to `REPLAN_WAIT`, until the router has a catalog newer than `epoch` (the session's):
/// the one the move that refused a statement wrote. A statement planned again before then would
/// go back where it was refused.
async fn newer_catalog(app: Arc<App>, epoch: i64) {
	let until = std::time::Instant::now() + REPLAN_WAIT;
	while std::time::Instant::now() < until && app.catalog().is_none_or(|c| c.epoch <= epoch) {
		tokio::time::sleep(std::time::Duration::from_millis(20)).await;
	}
}

/// Whether an error's text names, in quotes, a chunk table (`<t>_cNNN`) of one of the `chunked`
/// tables, with its schema or without.
fn names_chunk_of(
	text: &str,
	chunked: &std::collections::BTreeSet<crate::catalog::RelationName>,
) -> bool {
	text.split('"').any(|word| {
		word.rsplit_once("_c").is_some_and(|(base, digits)| {
			digits.len() >= 3
				&& digits.bytes().all(|b| b.is_ascii_digit())
				&& chunked.iter().any(|r| {
					base == r.table
						|| base
							.strip_prefix(r.schema.as_str())
							.and_then(|rest| rest.strip_prefix('.'))
							== Some(r.table.as_str())
				})
		})
	})
}

/// A write a node refused with its fence (`lepis_owns`, L7, a CHECK violation 23514) is a write
/// sent to the node that USED to own its row: the range moved while the transaction ran. That is
/// the cutover's in-flight case, which L10 answers with 40001 so a client retries, and it must
/// read as one: a 23514 is a data error every driver and ORM gives up on (found by the node-failure
/// drill during a live move, 2026-10-15). Anything else passes as it is.
fn fence_refusal_as_retry(m: Message) -> Message {
	if m.tag != b'E' {
		return m;
	}
	let fields = wire::parse_error_fields(&m.body);
	let get = |k: u8| {
		fields
			.iter()
			.find(|(x, _)| *x == k)
			.map(|(_, v)| v.as_str())
	};
	if get(b'C') != Some("23514") || get(b'n') != Some("lepis_owns") {
		return m;
	}
	let mut e = ErrorFields::error(
		"40001",
		"the row's range moved to another node while this transaction ran; retry the transaction",
	);
	if let Some(original) = get(b'M') {
		e = e.with_detail(format!("the node that used to own it said: {original}"));
	}
	e.message()
}

/// What a client is told when its session ends because a node's connection broke or could not be
/// opened: FATAL 08006 (connection_failure, which drivers and poolers treat as "reconnect and
/// retry"), the cause, and what it means for the work in flight.
fn node_lost_message(e: &WireError) -> Message {
	ErrorFields::fatal(
		"08006",
		format!("the cluster lost this session's connection to one of its nodes: {e}"),
	)
	.with_hint(format!(
		"Connect again and retry. A transaction open on this connection did not commit, unless its COMMIT had already been sent: that one may have committed. {SENT_ALONE}"
	))
	.message()
}

/// What a session that ended with a statement under way says of one sent without BEGIN.
pub(crate) const SENT_ALONE: &str = "A statement sent outside a transaction may already have been carried out, so check before you send it again.";

enum Plan {
	/// Not before what is under way was answered.
	Later,
	Node {
		node: NodeId,
		sessions: Vec<(SessionVerb, String)>,
		/// Of the transaction control in it.
		tx_verbs: Vec<TxVerb>,
		begin: Option<String>,
		/// The open transaction takes in this node first.
		join: bool,
	},
	/// COMMIT (two-phase) or ROLLBACK of a transaction on several nodes.
	EndTx {
		commit: bool,
	},
	/// A write several nodes run, committed together.
	Fanout(Fanout),
	/// A schema change each node runs on its own, outside a transaction (ddl.rs jobs).
	Job(String),
	/// Lepis must learn which tables these indexes are on (home node), then plan again.
	NeedIndexOwners(Vec<crate::catalog::RelationName>),
	/// COPY … FROM STDIN split by row.
	Copy {
		nodes: Vec<NodeId>,
		sql: String,
	},
	/// Transaction control before any server is in the transaction, or nothing to run: Lepis answers.
	Local,
	/// A read that needs rows from several nodes at once (join.rs): copied where they are
	/// needed, then answered; refused as `why` when it cannot be.
	Join {
		sql: String,
		why: route::Refusal,
	},
	/// A read Lepis answers from several nodes' answers (or an EXPLAIN it annotates).
	Gather {
		nodes: Vec<NodeId>,
		sql: String,
		/// Where each node's worker runs, when not on the node itself: its replica (replica.rs).
		on: Vec<NodeId>,
	},
	Refuse(route::Refusal),
}

fn command_tag(v: Option<TxVerb>, sql: &str) -> &'static str {
	match v {
		Some(TxVerb::Begin) => analyze::begins(sql).unwrap_or("BEGIN"),
		Some(TxVerb::Commit) => "COMMIT",
		Some(TxVerb::Rollback) => "ROLLBACK",
		Some(TxVerb::Other) => match analyze::savepoint(sql) {
			Some(Savepoint::Made(_)) => "SAVEPOINT",
			Some(Savepoint::BackTo(_)) => "ROLLBACK",
			_ => "RELEASE",
		},
		None => "SET",
	}
}

pub(crate) fn cstr(b: &[u8]) -> String {
	let end = b.iter().position(|&c| c == 0).unwrap_or(b.len());
	utf8(&b[..end])
}

/// Bytes as a String: as they are when they are UTF-8 (nearly always), else lossily.
fn utf8(b: &[u8]) -> String {
	match std::str::from_utf8(b) {
		Ok(s) => s.to_owned(),
		Err(_) => String::from_utf8_lossy(b).into_owned(),
	}
}

/// Appends a message to an output buffer as it goes on the wire (no copy of its own first).
fn put_message(out: &mut Vec<u8>, m: &Message) {
	out.push(m.tag);
	out.extend_from_slice(&((m.body.len() + 4) as u32).to_be_bytes());
	out.extend_from_slice(&m.body);
}

/// A Bind's portal and statement names, without reading its parameters.
fn bind_names(body: &[u8]) -> Result<(String, String), WireError> {
	let (portal, rest) = take_cstr(body)?;
	let (stmt, _) = take_cstr(rest)?;
	Ok((portal, stmt))
}

fn take_cstr(b: &[u8]) -> Result<(String, &[u8]), WireError> {
	let end = b
		.iter()
		.position(|&c| c == 0)
		.ok_or_else(|| WireError::Protocol("unterminated string".into()))?;
	Ok((utf8(&b[..end]), &b[end + 1..]))
}

/// Parse: (statement name, SQL).
pub(crate) fn parse_parse(body: &[u8]) -> Result<(String, String), WireError> {
	let (name, rest) = take_cstr(body)?;
	let (sql, _) = take_cstr(rest)?;
	Ok((name, sql))
}

/// Bind: (portal, statement, parameters as the client sent them).
fn parse_bind(body: &[u8]) -> Result<(String, String, Vec<ParamValue>), WireError> {
	let bad = || WireError::Protocol("malformed Bind".into());
	let (portal, r) = take_cstr(body)?;
	let (stmt, r) = take_cstr(r)?;
	let u16_at = |r: &[u8], i: usize| -> Result<u16, WireError> {
		r.get(i..i + 2)
			.map(|b| u16::from_be_bytes([b[0], b[1]]))
			.ok_or_else(bad)
	};
	let nformats = u16_at(r, 0)? as usize;
	let mut formats = Vec::with_capacity(nformats);
	for i in 0..nformats {
		formats.push(u16_at(r, 2 + i * 2)?);
	}
	let mut r = &r[2 + nformats * 2..];
	let nparams = u16_at(r, 0)? as usize;
	// Zero format codes, one for all, or exactly one per parameter: Postgres refuses anything else.
	if nformats > 1 && nformats != nparams {
		return Err(bad());
	}
	r = &r[2..];
	let mut params = Vec::with_capacity(nparams);
	for i in 0..nparams {
		let len = r
			.get(0..4)
			.map(|b| i32::from_be_bytes([b[0], b[1], b[2], b[3]]))
			.ok_or_else(bad)?;
		r = &r[4..];
		if len < 0 {
			params.push(ParamValue::Null);
			continue;
		}
		let len = len as usize;
		let v = r.get(..len).ok_or_else(bad)?.to_vec();
		r = &r[len..];
		let format = match formats.len() {
			0 => 0,
			1 => formats[0],
			_ => *formats.get(i).ok_or_else(bad)?,
		};
		params.push(if format == 1 {
			ParamValue::Binary(v)
		} else {
			ParamValue::Text(String::from_utf8_lossy(&v).into_owned())
		});
	}
	Ok((portal, stmt, params))
}

/// The portal an Execute, a Describe 'P' or a Close 'P' names.
fn portal_ref(m: &Message) -> Option<String> {
	match m.tag {
		b'E' => Some(cstr(&m.body)),
		b'D' | b'C' if m.body.first() == Some(&b'P') => Some(cstr(&m.body[1..])),
		_ => None,
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn a_write_refused_by_the_old_owners_fence_is_a_retry() {
		let fence = wire::Body::new()
			.byte(b'S')
			.cstr("ERROR")
			.byte(b'C')
			.cstr("23514")
			.byte(b'M')
			.cstr("new row for relation \"ledger\" violates check constraint \"lepis_owns\"")
			.byte(b'n')
			.cstr("lepis_owns")
			.byte(0)
			.message(b'E');
		let m = fence_refusal_as_retry(fence);
		let f = wire::parse_error_fields(&m.body);
		let get = |k: u8| {
			f.iter()
				.find(|(x, _)| *x == k)
				.map(|(_, v)| v.clone())
				.unwrap_or_default()
		};
		assert_eq!(get(b'C'), "40001");
		assert!(get(b'D').contains("lepis_owns"));
		// Another CHECK is the user's own, and stays as it is.
		let other = wire::Body::new()
			.byte(b'C')
			.cstr("23514")
			.byte(b'n')
			.cstr("price_positive")
			.byte(0)
			.message(b'E');
		assert_eq!(
			wire::parse_error_fields(&fence_refusal_as_retry(other).body)
				.iter()
				.find(|(k, _)| *k == b'C')
				.map(|(_, v)| v.as_str()),
			Some("23514")
		);
	}

	#[test]
	fn a_missing_chunk_of_a_chunked_table_is_a_move_and_no_other_missing_table_is() {
		let chunked = [crate::catalog::RelationName {
			schema: "shop".into(),
			table: "orders".into(),
		}]
		.into();
		let says = |t: &str| names_chunk_of(&format!("relation \"{t}\" does not exist"), &chunked);
		assert!(says("shop.orders_c035"));
		assert!(says("orders_c035"));
		assert!(says("shop.orders_c1035"));
		assert!(!says("shop.orders"));
		assert!(
			!says("shop.orders_c35"),
			"a chunk has three digits at least"
		);
		assert!(!says("shop.returns_c035"), "not a chunked table");
		assert!(!says("other.orders_c035"), "another schema's");
	}

	#[test]
	fn a_statement_that_waits_or_runs_again_is_the_clients_and_not_its_chunks() {
		let asked = "insert into shop.orders values (1)";
		let chunk = "INSERT INTO shop.orders_c039 AS orders VALUES (1)";
		let (sent, kept, binds) = rewritten(vec![wire::query(asked)], vec![(0, chunk.into())]);
		assert_eq!(cstr(&sent[0].body), chunk);
		assert_eq!(cstr(&kept.expect("the client's own")[0].body), asked);
		assert!(binds.is_empty());
		// A Bind's text is sent beside it, and its batch is the client's own already.
		let bind = Message {
			tag: b'B',
			body: b"\0\0".to_vec(),
		};
		let (sent, kept, binds) = rewritten(vec![bind], vec![(0, chunk.into())]);
		assert_eq!((sent.len(), kept.is_none()), (1, true));
		assert_eq!(binds, [(0, chunk.to_string())]);
		// Nothing rewritten: nothing kept beside it.
		let (_, kept, _) = rewritten(vec![wire::query(asked)], vec![]);
		assert!(kept.is_none());
	}

	#[test]
	fn a_lost_node_is_a_fatal_08006_that_says_what_happened() {
		let m = node_lost_message(&WireError::Protocol("node 2: early eof".into()));
		let fields = wire::parse_error_fields(&m.body);
		let get = |k: u8| {
			fields
				.iter()
				.find(|(x, _)| *x == k)
				.map(|(_, v)| v.clone())
				.unwrap_or_default()
		};
		assert_eq!(m.tag, b'E');
		assert_eq!(get(b'S'), "FATAL");
		assert_eq!(get(b'C'), "08006");
		assert!(get(b'M').contains("node 2: early eof"));
		assert!(get(b'H').contains("may have committed"));
	}

	/// An idle routed session is told FATAL 57P01 when the router stops, its node session is closed
	/// with a Terminate, and the client's connection ends.
	#[tokio::test]
	async fn an_idle_routed_session_is_told_57p01_when_the_router_stops() {
		use crate::catalog::{Node, NodeState};
		use crate::config::{Config, SslMode};
		use tokio::io::AsyncReadExt;

		let config: HashMap<String, String> = [
			("LEPIS_HOME", "127.0.0.1:1"),
			("LEPIS_HOME_SSLMODE", "disable"),
			("LEPIS_SERVICE_USER", "postgres"),
			("LEPIS_SERVICE_PASSWORD", "x"),
			// A role that keeps its node session, so the Terminate it is sent is seen here (a
			// pooled one is parked within `PARK` and may be in the pool by then).
			("LEPIS_SESSION_ROLES", "app"),
		]
		.into_iter()
		.map(|(k, v)| (k.to_string(), v.to_string()))
		.collect();
		let app = App::new(Config::from_map(&config).unwrap()).unwrap();
		let mut c = Catalog {
			epoch: 1,
			..Default::default()
		};
		c.nodes.insert(
			NodeId(1),
			Node {
				id: NodeId(1),
				name: "n1".into(),
				host: "127.0.0.1".into(),
				port: 1,
				dbname: "app".into(),
				sslmode: SslMode::Disable,
				home: true,
				state: NodeState::Active,
				server_version_num: Some(180_000),
				pod: None,
			},
		);
		let (mut client, router_side) = tokio::io::duplex(1 << 16);
		let (node_side, mut node) = tokio::io::duplex(1 << 16);
		let home = Backend {
			stream: Box::new(node_side),
			pid: 7,
			key: vec![0; 4],
			minor: 0,
			opening: Vec::new(),
			ready: Body::new().byte(b'I').message(b'Z'),
		};
		let router = Router::new(
			app.clone(),
			Arc::new(c),
			crate::scram::ClientSecret::from_password("x", b"salt", 4096),
			vec![("user".into(), "app".into())],
			Box::new(router_side),
			home,
			None,
			NodeId(1),
			1,
			vec![0; 4],
		);
		let session = tokio::spawn(router.run());
		// Idle: nothing asked. Then the stop.
		tokio::time::sleep(std::time::Duration::from_millis(50)).await;
		crate::server::drain(&app, std::time::Duration::from_secs(1)).await;
		let ended = tokio::time::timeout(std::time::Duration::from_secs(5), session)
			.await
			.expect("the session ends at once")
			.unwrap();
		assert!(ended.is_err());
		let five = std::time::Duration::from_secs(5);
		let mut told = Vec::new();
		tokio::time::timeout(five, client.read_to_end(&mut told))
			.await
			.expect("the client's connection ends")
			.unwrap();
		assert_eq!(told, wire::shutting_down_message().encode());
		let mut node_got = Vec::new();
		tokio::time::timeout(five, node.read_to_end(&mut node_got))
			.await
			.expect("the node's session ends")
			.unwrap();
		assert_eq!(node_got, wire::terminate().encode());
	}

	/// The router's own cost per transaction, without a network: a client and a node made of
	/// in-memory pipes, the node answering a Bind/Execute/Sync at once, as pgbench -S -M prepared
	/// sends it. `cargo test --release -p snout-lepis --lib -- --ignored --nocapture
	/// router_cost` prints microseconds per transaction.
	#[tokio::test(flavor = "current_thread")]
	#[ignore]
	async fn router_cost_per_transaction() {
		use crate::catalog::{Keyspace, Node, NodeState, RelationKind, RelationName, Strategy};
		use crate::config::{Config, SslMode};
		use tokio::io::AsyncWriteExt;

		let config: HashMap<String, String> = [
			("LEPIS_HOME", "127.0.0.1:1"),
			("LEPIS_HOME_SSLMODE", "disable"),
			("LEPIS_SERVICE_USER", "postgres"),
			("LEPIS_SERVICE_PASSWORD", "x"),
		]
		.into_iter()
		.map(|(k, v)| (k.to_string(), v.to_string()))
		.collect();
		let app = App::new(Config::from_map(&config).unwrap()).unwrap();
		let mut c = Catalog {
			epoch: 1,
			..Default::default()
		};
		c.nodes.insert(
			NodeId(1),
			Node {
				id: NodeId(1),
				name: "n1".into(),
				host: "127.0.0.1".into(),
				port: 1,
				dbname: "bench".into(),
				sslmode: SslMode::Disable,
				home: true,
				state: NodeState::Active,
				server_version_num: Some(180_000),
				pod: None,
			},
		);
		c.keyspaces.insert(
			"acct".into(),
			Keyspace {
				name: "acct".into(),
				strategy: Strategy::Hash,
				key_type: crate::hash::KeyType::Int4,
				seed: 0,
				ranges: Keyspace::even_ranges(1, &[NodeId(1)]),
				pins: HashMap::new(),
				chunks: Vec::new(),
				second: None,
			},
		);
		c.relations.insert(
			RelationName {
				schema: "public".into(),
				table: "pgbench_accounts".into(),
			},
			RelationKind::Sharded {
				keyspace: "acct".into(),
				key_column: "aid".into(),
			},
		);
		let catalog = Arc::new(c);
		app.set_catalog(Some((*catalog).clone()));

		let (client, router_side) = tokio::io::duplex(1 << 16);
		let (node_side, node) = tokio::io::duplex(1 << 16);
		let floor = std::env::var("LEPIS_BENCH_FLOOR").is_ok();
		let (router_side, router_side_floor) = if floor {
			(tokio::io::duplex(16).0, router_side)
		} else {
			let d = tokio::io::duplex(16).0;
			(router_side, d)
		};
		let (node_side, node_side_floor) = if floor {
			(tokio::io::duplex(16).0, node_side)
		} else {
			let d = tokio::io::duplex(16).0;
			(node_side, d)
		};
		let home = Backend {
			stream: Box::new(node_side),
			pid: 7,
			key: vec![0; 4],
			minor: 0,
			opening: Vec::new(),
			ready: Body::new().byte(b'I').message(b'Z'),
		};
		let secret = crate::scram::ClientSecret::from_password("x", b"salt", 4096);
		let router = Router::new(
			app.clone(),
			catalog,
			secret,
			vec![
				("user".into(), "bench".into()),
				("database".into(), "postgres".into()),
			],
			Box::new(router_side),
			home,
			None,
			NodeId(1),
			1,
			vec![0; 4],
		);
		// LEPIS_BENCH_FLOOR=1: the same pipes with nothing in between but a byte copy, for what
		// the harness itself costs.
		if std::env::var("LEPIS_BENCH_FLOOR").is_ok() {
			drop(router);
			let (mut a, mut b) = (router_side_floor, node_side_floor);
			tokio::spawn(async move { tokio::io::copy_bidirectional(&mut a, &mut b).await });
		} else {
			tokio::spawn(router.run());
		}
		// The node: answers each Sync with what a prepared single-row SELECT returns; the
		// search_path query with one row.
		tokio::spawn(async move {
			let mut r = FrameReader::new(node);
			let mut pending: Vec<u8> = Vec::new();
			loop {
				let Ok(m) = r.next().await else { return };
				match m.tag {
					b'P' => put_message(&mut pending, &Message::new(b'1', vec![])),
					b'B' => put_message(&mut pending, &Message::new(b'2', vec![])),
					b'D' => put_message(&mut pending, &Message::new(b'n', vec![])),
					b'E' => {
						put_message(&mut pending, &data_row(&[Some(b"42".to_vec())]));
						put_message(&mut pending, &Body::new().cstr("SELECT 1").message(b'C'));
					}
					b'Q' => {
						put_message(&mut pending, &data_row(&[Some(b"public".to_vec())]));
						put_message(&mut pending, &Body::new().cstr("SELECT 1").message(b'C'));
						put_message(&mut pending, &Body::new().byte(b'I').message(b'Z'));
					}
					b'S' => put_message(&mut pending, &Body::new().byte(b'I').message(b'Z')),
					_ => {}
				}
				if matches!(m.tag, b'S' | b'Q') {
					if r.get_mut().write_all(&pending).await.is_err() {
						return;
					}
					pending.clear();
				}
			}
		});
		let mut client = FrameReader::new(client);
		let sql = "SELECT abalance FROM pgbench_accounts WHERE aid = $1;";
		let mut prepare = Vec::new();
		put_message(&mut prepare, &parse_message(sql, &[23]));
		put_message(&mut prepare, &Message::new(b'S', vec![]));
		let mut prepare_named = Vec::new();
		put_message(
			&mut prepare_named,
			&Body::new()
				.cstr("P0_1")
				.cstr(sql)
				.bytes(&1u16.to_be_bytes())
				.u32(23)
				.message(b'P'),
		);
		put_message(&mut prepare_named, &Message::new(b'S', vec![]));
		client.get_mut().write_all(&prepare_named).await.unwrap();
		while client.next().await.unwrap().tag != b'Z' {}
		let txn = |aid: i32| {
			let mut b = Vec::new();
			put_message(
				&mut b,
				&Body::new()
					.cstr("")
					.cstr("P0_1")
					.bytes(&1u16.to_be_bytes())
					.bytes(&1u16.to_be_bytes())
					.bytes(&1u16.to_be_bytes())
					.i32(4)
					.bytes(&aid.to_be_bytes())
					.bytes(&0u16.to_be_bytes())
					.message(b'B'),
			);
			put_message(&mut b, &execute_message());
			put_message(&mut b, &Message::new(b'S', vec![]));
			b
		};
		let _ = prepare;
		for i in 0..2000 {
			client.get_mut().write_all(&txn(i)).await.unwrap();
			while client.next().await.unwrap().tag != b'Z' {}
		}
		let n = 50_000;
		let t = std::time::Instant::now();
		for i in 0..n {
			client.get_mut().write_all(&txn(i)).await.unwrap();
			while client.next().await.unwrap().tag != b'Z' {}
		}
		let per = t.elapsed().as_secs_f64() * 1e6 / f64::from(n);
		eprintln!(
			"router: {per:.2} µs per Bind/Execute/Sync (client, router and node on one thread)"
		);
	}

	#[test]
	fn bind_parameters_in_both_formats() {
		let body = Body::new()
			.cstr("p")
			.cstr("s")
			.bytes(&2u16.to_be_bytes())
			.bytes(&0u16.to_be_bytes())
			.bytes(&1u16.to_be_bytes())
			.bytes(&3u16.to_be_bytes())
			.i32(2)
			.bytes(b"42")
			.i32(8)
			.bytes(&7i64.to_be_bytes())
			.i32(-1)
			.bytes(&0u16.to_be_bytes())
			.finish();
		// Two format codes for three parameters is a client error Postgres also rejects.
		assert!(parse_bind(&body).is_err());
		let body = Body::new()
			.cstr("")
			.cstr("s")
			.bytes(&1u16.to_be_bytes())
			.bytes(&1u16.to_be_bytes())
			.bytes(&2u16.to_be_bytes())
			.i32(8)
			.bytes(&7i64.to_be_bytes())
			.i32(-1)
			.bytes(&0u16.to_be_bytes())
			.finish();
		let (portal, stmt, params) = parse_bind(&body).unwrap();
		assert_eq!((portal.as_str(), stmt.as_str()), ("", "s"));
		assert_eq!(
			params,
			vec![
				ParamValue::Binary(7i64.to_be_bytes().to_vec()),
				ParamValue::Null
			]
		);
	}
}

#[cfg(test)]
mod askers_tests;
#[cfg(test)]
mod ended_tests;
#[cfg(test)]
mod left_behind_tests;
