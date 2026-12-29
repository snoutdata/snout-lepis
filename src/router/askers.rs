//! One question for all who wait. A switch can cancel hundreds of statements in one moment, and each of their sessions
//! wants to know from the same server whether it was the switch (`ended.rs`). They stand in that server's line, and one
//! session of ours asks for all of them. Who comes while a question is out goes into the next one, so nobody waits for
//! more than two. Who stops waiting just leaves; the others are told all the same.

use super::*;
use crate::ops::steps::connect_node;
use crate::ops::{OpError, Pg};
use std::collections::HashSet;
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

/// For each server the line of those who wait for its answer.
pub type Askers = std::sync::Mutex<HashMap<NodeId, Line>>;

#[derive(Default)]
pub struct Line {
	waiting: Vec<Question>,
	/// Asks for all of them, as long as anybody waits.
	asks: Option<tokio::task::JoinHandle<()>>,
}

struct Question {
	/// The session it is about, and since when its statement is on its way. None: only the catalog's number is wanted.
	of: Option<(i32, Instant)>,
	/// Where the server is.
	catalog: Arc<Catalog>,
	tell: oneshot::Sender<Result<Answer, String>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Answer {
	/// A switch cancelled what that session ran last.
	pub by_switch: bool,
	/// From the main server: the newest catalog's number.
	pub epoch: Option<i64>,
}

/// How long one question, or the sign-in for it, may take. Nobody waits for longer than that.
const ONE_QUESTION: Duration = super::ended::ASK_FOR;

/// Which of the sessions $1 a switch cancelled in what they ran last, or in anything of the last $2 microseconds (one
/// number for each). A row explains one cancel: it is taken out. A process id is given out again, so the session's
/// beginning has to fit too.
///
/// A row is written while the statement waits, so one from before the statement is another's. The first comparison is
/// between two times of that server's; the second is for where this router has sent its ROLLBACK there meanwhile, and
/// goes by the moment the question came, not by how long it takes there.
const MINE_SQL: &str = "with asked as (select q.pid, q.age, a.backend_start, a.query_start \
	from rows from (pg_catalog.unnest($1::int4[]), pg_catalog.unnest($2::int8[])) as q (pid, age) \
	join pg_catalog.pg_stat_get_activity(null::int4) a on a.pid = q.pid), \
	mine as (delete from lepis_move.cancelled c using asked q where c.pid = q.pid and c.begun = q.backend_start \
	returning c.pid, (c.at >= q.query_start \
	or c.at >= pg_catalog.statement_timestamp() - q.age * interval '1 microsecond') as fits) \
	select pid::text, null::text from mine where fits";

/// The newest catalog's number, on the main server. Asked after the cancel, so it is the switch's or a later one: a
/// switch writes the catalog before it cancels.
const EPOCH_SQL: &str = "select null::text, (select epoch::text from lepis.cluster where id = 1)";

impl Line {
	/// Without those who have given up. A session runs one statement at a time, so of two questions about the same one
	/// the older has been given up, and no process id is in a question twice.
	fn there(&mut self) -> &mut Vec<Question> {
		self.waiting.retain(|q| !q.tell.is_closed());
		&mut self.waiting
	}
}

fn line<T>(app: &App, node: NodeId, f: impl FnOnce(&mut Line) -> T) -> T {
	let mut all = app.askers.lock().unwrap_or_else(|e| e.into_inner());
	f(all.entry(node).or_default())
}

/// What `node` says of the session and the time in `of`; `home`: it is the main server, which knows the catalog's number.
pub(super) async fn ask(
	app: &Arc<App>,
	catalog: &Arc<Catalog>,
	(node, home): (NodeId, bool),
	of: Option<(i32, Instant)>,
) -> Result<Answer, String> {
	let (tell, told) = oneshot::channel();
	line(app, node, |line| {
		line.waiting.push(Question {
			of,
			catalog: catalog.clone(),
			tell,
		});
		if line.asks.as_ref().is_none_or(|t| t.is_finished()) {
			line.asks = Some(tokio::spawn(ask_for_all(app.clone(), node, home)));
		}
	});
	(told.await).unwrap_or_else(|_| Err("the question was given up".into()))
}

/// Asks `node` until nobody waits for it any more, over one session that ends with the line.
async fn ask_for_all(app: Arc<App>, node: NodeId, home: bool) {
	let mut open: Option<Pg> = None;
	loop {
		let last = line(&app, node, |line| {
			let last = line.there().last().map(|q| q.catalog.clone());
			if last.is_none() {
				// Under the lock: who comes now starts the next one.
				line.asks = None;
			}
			last
		});
		let Some(catalog) = last else { break };
		// The sign-in first: who comes meanwhile is in this question already.
		let session = match open.take() {
			Some(pg) => Ok(pg),
			None => within(sign_in(&app, &catalog, node)).await,
		};
		let these = line(&app, node, |line| std::mem::take(line.there()));
		let answer = match session {
			Ok(pg) if these.is_empty() => {
				open = Some(pg);
				continue;
			}
			Ok(mut pg) => {
				let of: Vec<_> = these.iter().filter_map(|q| q.of).collect();
				let answer = within(question(&mut pg, home, &of)).await;
				// After an error, or half an answer, the session goes.
				open = answer.is_ok().then_some(pg);
				answer
			}
			Err(e) => Err(e),
		};
		for q in these {
			let one = match &answer {
				Ok((cancelled, epoch)) => Ok(Answer {
					by_switch: q.of.is_some_and(|(pid, _)| cancelled.contains(&pid)),
					epoch: *epoch,
				}),
				Err(e) => Err(e.to_string()),
			};
			// It may have given up by now.
			let _ = q.tell.send(one);
		}
	}
	if let Some(pg) = open {
		pg.close().await;
	}
}

async fn within<T>(f: impl Future<Output = Result<T, OpError>>) -> Result<T, OpError> {
	(tokio::time::timeout(ONE_QUESTION, f).await)
		.unwrap_or_else(|_| Err(OpError::new("no answer in time")))
}

async fn sign_in(app: &App, c: &Catalog, node: NodeId) -> Result<Pg, OpError> {
	let mut pg = connect_node(app, c, node).await?;
	// Taking a row out waits for no standby: clients wait for the answer.
	pg.simple("set synchronous_commit = local").await?;
	Ok(pg)
}

/// The sessions of `of` that a switch cancelled and, from the main server, the newest catalog's number.
async fn question(
	pg: &mut Pg,
	home: bool,
	of: &[(i32, Instant)],
) -> Result<(HashSet<i32>, Option<i64>), OpError> {
	let list = |v: Vec<String>| format!("{{{}}}", v.join(","));
	let mut rows = None;
	if !of.is_empty() {
		// On the main server both in one question.
		let sql = if home {
			format!("{MINE_SQL} union all {EPOCH_SQL}")
		} else {
			MINE_SQL.to_string()
		};
		let pids = list(of.iter().map(|(pid, _)| pid.to_string()).collect());
		// How long each is on its way is measured last: a wait for the turn or for the sign-in would make the statement
		// look younger than it is, and what the switch wrote down older.
		let ages = |(_, since): &(i32, Instant)| since.elapsed().as_micros().to_string();
		let ages = list(of.iter().map(ages).collect());
		rows = match pg.query(&sql, &[&pids, &ages]).await {
			Ok(rows) => Some(rows),
			// No switch of this version has been on that server.
			Err(e) if e.is("42P01") || e.is("3F000") => None,
			Err(e) => return Err(e),
		};
	}
	let rows = match rows {
		Some(rows) => rows,
		None if home => pg.query(EPOCH_SQL, &[]).await?,
		None => Vec::new(),
	};
	let (mut cancelled, mut epoch) = (HashSet::new(), None);
	for row in rows {
		let mut row = row.into_iter();
		match (row.next().flatten(), row.next().flatten()) {
			(Some(pid), _) => {
				let pid = pid.parse();
				cancelled.insert(pid.map_err(|_| OpError::new("not a process id"))?);
			}
			(None, number) => epoch = number.and_then(|n| n.parse().ok()),
		}
	}
	Ok((cancelled, epoch))
}
