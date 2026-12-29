//! The job runner (L13). Every router runs this loop; the one holding the cluster's advisory lock
//! on the home node is the leader and runs jobs, one after another in the order they were made,
//! except that a job that only repairs reachability (`node.readdress`, `node.failover`) goes first,
//! and a job parked on something outside it (a step held by `lepis.hold`, a removal waiting on a
//! change stream: `steps::parked`) is set aside for `PARK_POLL` while later jobs run.
//! The lock is a session lock: when the leader's process or connection dies, Postgres releases
//! it and another router takes over, resuming the job at the step it was on. Steps are
//! idempotent (`steps.rs`), so resuming is running the step again.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::Notify;

use super::Kind;
use super::spec::{Op, Step};
use super::steps::{self, StepCtx};
use super::{JOBS_SQL, OpError, Pg, Settings, Target, plan};
use crate::catalog::quote_literal;
use crate::server::App;

/// The advisory lock key of the job leader (a constant; one cluster per database).
pub const LEADER_KEY: i64 = 0x6c65_7069_735f_6f70; // "lepis_op"
const IDLE: Duration = Duration::from_secs(2);
/// A step that fails this many times in a row on errors that look passing (a node unreachable)
/// fails the job.
const MAX_ATTEMPTS: u64 = 30;
/// How long a parked job is set aside before it is tried again.
const PARK_POLL: Duration = Duration::from_secs(5);
/// The jobs that only repair how nodes are reached: run ahead of every other.
pub const FIRST_OPS: [&str; 2] = ["node.readdress", "node.failover"];

/// The next job to run: one that repairs reachability first, then the oldest, leaving out the
/// parked ones in `skip` (unless cancelling, so a cancel is seen at once).
pub fn next_job_sql(skip: &[i64]) -> String {
	let first = FIRST_OPS
		.iter()
		.map(|o| format!("'{o}'"))
		.collect::<Vec<_>>()
		.join(", ");
	let skip = if skip.is_empty() {
		String::new()
	} else {
		let ids = skip
			.iter()
			.map(i64::to_string)
			.collect::<Vec<_>>()
			.join(", ");
		let held = super::stream::HELD_KINDS
			.iter()
			.map(|k| format!("'{k}'"))
			.collect::<Vec<_>>()
			.join(", ");
		// What a step names: its keyspaces and tables. A cleanup or a dissolve names none and
		// touches every table, so it meets every step that moves rows or drops chunks.
		let names = |s: &str| {
			format!(
				"(jsonb_path_query_array({s}.args, 'strict $.**.keyspace') \
				|| jsonb_path_query_array({s}.args, 'strict $.**.table') \
				|| jsonb_path_query_array({s}.args, 'strict $.**.tables[*]'))"
			)
		};
		let (pn, jn) = (names("ps"), names("js"));
		// A parked job that has begun (a step done) keeps every other job off the keyspaces and
		// tables its unfinished steps name until it is finished, an older one too: its remaining
		// steps were planned on the layout its first ones left.
		format!(
			" and (state = 'cancelling' or id not in ({ids})) \
			and not exists (select from lepis.job p where p.id in ({ids}) and p.id <> j.id and p.state = 'running' \
				and exists (select from lepis.job_step d where d.job_id = p.id and d.state = 'done') \
				and exists (select from lepis.job_step ps, lepis.job_step js \
					where ps.job_id = p.id and ps.state not in ('done', 'skipped') \
					and js.job_id = j.id and js.state not in ('done', 'skipped') \
					and ((ps.kind in ('cleanup', 'dissolve') and js.kind in ({held})) \
						or (js.kind in ('cleanup', 'dissolve') and ps.kind in ({held})) \
						or exists (select from jsonb_array_elements({pn}) a \
							join jsonb_array_elements({jn}) b on a = b where jsonb_typeof(a) = 'string'))))"
		)
	};
	format!(
		"select id from lepis.job j where state in ('pending', 'running', 'cancelling'){skip} \
		order by (op in ({first})) desc, id limit 1"
	)
}

/// What one turn of a job came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ran {
	/// Finished, failed, or to be tried again at once (a passing error).
	Turned,
	/// Waiting on something outside it: set aside for `PARK_POLL`.
	Parked,
}

/// A name for this process among the routers: host, process id and a random suffix.
pub fn runner_id() -> String {
	let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "lepis".into());
	format!("{host}-{}-{}", std::process::id(), &super::token()[..6])
}

/// Runs jobs for as long as the router runs. `kick` wakes it when the admin API made a job.
pub async fn run(app: Arc<App>, kick: Arc<Notify>) {
	let me = runner_id();
	loop {
		if let Err(e) = lead(&app, &kick, &me).await {
			tracing::warn!("job runner: {e}");
		}
		tokio::select! {
			_ = tokio::time::sleep(IDLE) => {}
			_ = kick.notified() => {}
		}
	}
}

/// Makes the catalog's Phase 4 tables when a catalog from before them is found.
pub async fn ensure_jobs_schema(h: &mut Pg) -> Result<bool, OpError> {
	let rows = h
		.simple(
			"select to_regclass('lepis.cluster') is not null, \
			to_regclass('lepis.job') is not null and to_regclass('lepis.refusal') is not null \
			and to_regclass('lepis.hold') is not null and to_regprocedure('lepis.moving()') is not null \
				and exists (select from pg_trigger where tgname = 'hold_cap' and tgrelid = to_regclass('lepis.hold')) \
				and to_regclass('lepis.node_history') is not null \
				and to_regclass('lepis.marker') is not null and to_regclass('lepis.origin') is not null",
		)
		.await?;
	let r = rows.first().cloned().unwrap_or_default();
	if r.first().cloned().flatten().as_deref() != Some("t") {
		return Ok(false);
	}
	if r.get(1).cloned().flatten().as_deref() != Some("t") {
		h.simple(JOBS_SQL).await?;
		// The home is a node too: its stream tables and publication trigger now, not at the
		// first reconcile.
		h.simple(&super::stream::node_tables_sql()).await?;
	}
	Ok(true)
}

async fn lead(app: &Arc<App>, kick: &Arc<Notify>, me: &str) -> Result<(), OpError> {
	let mut h = Pg::connect(app, &Target::home(app)).await?;
	loop {
		if ensure_jobs_schema(&mut h).await? {
			let got = h
				.value(
					"select pg_try_advisory_lock($1::bigint)",
					&[&LEADER_KEY.to_string()],
				)
				.await?;
			if got.as_deref() == Some("t") {
				break;
			}
		}
		tokio::select! {
			_ = tokio::time::sleep(IDLE) => {}
			_ = kick.notified() => {}
		}
	}
	tracing::info!(runner = me, "this router runs the cluster's jobs");
	// The autopilot's last pass (`autopilot.rs`): it runs only while there is no job to run.
	let mut piloted: Option<std::time::Instant> = None;
	// Jobs set aside, and until when.
	let mut parked: std::collections::HashMap<i64, std::time::Instant> = Default::default();
	// Every node's chunks put in their publications (`stream::reconcile`), on its own while this
	// router leads, so a long step never holds it off; stopped when the lead ends.
	let _reconciler = AbortOnDrop(tokio::spawn(reconcile_loop(app.clone())));
	loop {
		let now = std::time::Instant::now();
		parked.retain(|_, until| *until > now);
		let skip: Vec<i64> = parked.keys().copied().collect();
		let next = h.simple(&next_job_sql(&skip)).await?;
		match next
			.first()
			.and_then(|r| r.first().cloned().flatten())
			.and_then(|v| v.parse::<i64>().ok())
		{
			Some(id) => match run_job(app, &mut h, id, me).await? {
				Ran::Parked => {
					parked.insert(id, std::time::Instant::now() + PARK_POLL);
				}
				Ran::Turned => {
					parked.remove(&id);
				}
			},
			None if !parked.is_empty() => {
				tokio::select! {
					_ = tokio::time::sleep(IDLE.min(PARK_POLL)) => {}
					_ = kick.notified() => {}
				}
			}
			None => {
				let cluster: Value = h
					.value("select settings::text from lepis.cluster where id = 1", &[])
					.await?
					.and_then(|v| serde_json::from_str(&v).ok())
					.unwrap_or(Value::Null);
				if super::autopilot::Mode::from_settings(&cluster) != super::autopilot::Mode::Off
					&& piloted.is_none_or(|t| t.elapsed() >= super::autopilot::interval(&cluster))
				{
					piloted = Some(std::time::Instant::now());
					// A pass that fails is logged; it never stops the runner.
					match super::autopilot::tick(app, &mut h, &cluster).await {
						Ok(super::autopilot::Next::Submit { .. }) => continue,
						Ok(_) => {}
						Err(e) => tracing::warn!("autopilot: {e}"),
					}
				}
				tokio::select! {
					_ = tokio::time::sleep(IDLE) => {}
					_ = kick.notified() => {}
				}
			}
		}
	}
}

/// A task stopped when its handle goes.
struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
	fn drop(&mut self) {
		self.0.abort();
	}
}

/// `stream::reconcile` every `RECONCILE_EVERY`, on its own session to the home.
async fn reconcile_loop(app: Arc<App>) {
	loop {
		match Pg::connect(&app, &Target::home(&app)).await {
			Ok(mut h) => {
				let n = super::stream::reconcile(&app, &mut h).await;
				h.close().await;
				tracing::debug!(nodes = n, "reconciled publications and stream tables");
			}
			Err(e) => tracing::warn!("reconcile: {e}"),
		}
		tokio::time::sleep(super::stream::RECONCILE_EVERY).await;
	}
}

/// Whether an error should stop the job, or is worth trying again (a node that did not answer,
/// a lock or serialization conflict).
fn passing(e: &OpError) -> bool {
	match e.code.as_deref() {
		None => true,
		Some(c) => matches!(
			c,
			"40001" | "40P01" | "55P03" | "57P01" | "57P03" | "08006" | "08001"
		),
	}
}

async fn run_job(app: &Arc<App>, h: &mut Pg, id: i64, me: &str) -> Result<Ran, OpError> {
	let job = h
		.query(
			"select state, args, (select settings from lepis.cluster where id = 1) from lepis.job where id = $1",
			&[&id.to_string()],
		)
		.await?;
	let row = job.first().cloned().unwrap_or_default();
	let state = row.first().cloned().flatten().unwrap_or_default();
	let args: Value = row
		.get(1)
		.cloned()
		.flatten()
		.and_then(|v| serde_json::from_str(&v).ok())
		.unwrap_or(Value::Null);
	let cluster: Value = row
		.get(2)
		.cloned()
		.flatten()
		.and_then(|v| serde_json::from_str(&v).ok())
		.unwrap_or(Value::Null);
	let settings = Settings::from_json(&cluster, &args);
	h.query(
		"update lepis.job set state = case when state = 'pending' then 'running' else state end, \
		runner = $2, updated_at = now() where id = $1",
		&[&id.to_string(), me],
	)
	.await?;
	let steps = h
		.query(
			"select n, kind, args::text, state, detail::text, (started_at is not null)::text \
			from lepis.job_step where job_id = $1 order by n",
			&[&id.to_string()],
		)
		.await?;
	let mut cancelling = state == "cancelling";
	for r in steps {
		let get = |i: usize| r.get(i).cloned().flatten().unwrap_or_default();
		let n: i32 = get(0).parse().unwrap_or(0);
		if matches!(get(3).as_str(), "done" | "skipped") {
			continue;
		}
		let step_args: Value = serde_json::from_str(&get(2)).unwrap_or(Value::Null);
		let step = Step::from_json(&get(1), &step_args)?;
		let detail: Value = serde_json::from_str(&get(4)).unwrap_or_else(|_| json!({}));
		let started = detail.get("phase").is_some();
		cancelling = cancelling || state_of(h, id).await? == "cancelling";
		// A cancel skips what has not started; a move already started rolls back or finishes.
		if cancelling && !(started && matches!(step, Step::Transfer(_))) {
			h.query(
				"update lepis.job_step set state = 'skipped', finished_at = now() where job_id = $1 and n = $2",
				&[&id.to_string(), &n.to_string()],
			)
			.await?;
			continue;
		}
		// A move starts only while nothing holds moves (`lepis.hold`, `stream.rs`); one already
		// started finishes. The step waits as it is, saying why, and the job is set aside.
		if super::stream::held_kind(&step)
			&& get(5) != "true"
			&& let Some(why) = super::stream::admit(h, id, n).await?
		{
			tracing::info!(job = id, step = n, "move not started: {why}");
			return Ok(Ran::Parked);
		}
		h.query(
			"update lepis.job_step set state = 'running', started_at = coalesce(started_at, now()) \
			where job_id = $1 and n = $2",
			&[&id.to_string(), &n.to_string()],
		)
		.await?;
		let mut cx = StepCtx {
			app: app.clone(),
			job: id,
			n,
			settings,
			detail,
		};
		let mut step_home = Pg::connect(app, &Target::home(app)).await?;
		let result = steps::run(&mut cx, &mut step_home, &step).await;
		step_home.close().await;
		match result {
			Ok(()) => {
				h.query(
					"update lepis.job_step set state = 'done', finished_at = now() where job_id = $1 and n = $2",
					&[&id.to_string(), &n.to_string()],
				)
				.await?;
				// A node's row may have taken another id than planned (`steps::write_node`), written
				// into the later steps: they are read again.
				if matches!(step, Step::NodeInsert { .. } | Step::NodeAttach { .. }) {
					return Ok(Ran::Turned);
				}
			}
			Err(e) if e.is(steps::PARKED) => {
				tracing::info!(job = id, step = n, "set aside: {}", e.message);
				return Ok(Ran::Parked);
			}
			Err(e) if e.is("57014") && e.message == steps::cancelled().message => {
				cancelling = true;
				h.query(
					"update lepis.job_step set state = 'skipped', finished_at = now() where job_id = $1 and n = $2",
					&[&id.to_string(), &n.to_string()],
				)
				.await?;
			}
			Err(e) if passing(&e) => {
				let attempts = cx.get("step_attempts").and_then(Value::as_u64).unwrap_or(0) + 1;
				h.query(
					"update lepis.job_step set detail = detail || $3::jsonb where job_id = $1 and n = $2",
					&[
						&id.to_string(),
						&n.to_string(),
						&json!({"step_attempts": attempts, "last_error": e.to_string()})
							.to_string(),
					],
				)
				.await?;
				if attempts < MAX_ATTEMPTS {
					tracing::warn!(job = id, step = n, attempts, "step will be retried: {e}");
					tokio::time::sleep(Duration::from_millis(500 * attempts.min(10))).await;
					return Ok(Ran::Turned);
				}
				return fail(h, id, n, &e).await.map(|()| Ran::Turned);
			}
			Err(e) => return fail(h, id, n, &e).await.map(|()| Ran::Turned),
		}
	}
	// A cancel that arrived after the last step began still ends the job as cancelled.
	cancelling = cancelling || state_of(h, id).await? == "cancelling";
	h.query(
		"update lepis.job set state = $2, updated_at = now(), finished_at = now() where id = $1",
		&[
			&id.to_string(),
			if cancelling { "cancelled" } else { "done" },
		],
	)
	.await?;
	tracing::info!(job = id, "job finished");
	Ok(Ran::Turned)
}

async fn state_of(h: &mut Pg, id: i64) -> Result<String, OpError> {
	Ok(h.value(
		"select state from lepis.job where id = $1",
		&[&id.to_string()],
	)
	.await?
	.unwrap_or_default())
}

async fn fail(h: &mut Pg, id: i64, n: i32, e: &OpError) -> Result<(), OpError> {
	tracing::warn!(job = id, step = n, "job failed: {e}");
	h.query(
		"update lepis.job_step set state = 'failed', finished_at = now(), \
		detail = detail || jsonb_build_object('error', $3::text) where job_id = $1 and n = $2",
		&[&id.to_string(), &n.to_string(), &e.to_string()],
	)
	.await?;
	h.query(
		"update lepis.job set state = 'failed', error = $2, updated_at = now(), finished_at = now() where id = $1",
		&[&id.to_string(), &e.to_string()],
	)
	.await?;
	Ok(())
}

/// Plans `op` and writes it as a job. Returns the job id and the plan. A refusal is written to
/// the refusal log (`record_refusal`) before it is returned.
pub async fn submit(
	app: &Arc<App>,
	h: &mut Pg,
	op: &Op,
	args: &Value,
) -> Result<(i64, Value), OpError> {
	let out = submit_job(app, h, op, args).await;
	if let Err(e) = &out {
		record_refusal(h, op.name(), args, e).await;
	}
	out
}

/// A refused operation on the refusal log (`lepis.refusal`): what was asked, the kind of refusal
/// and its sentence. The same refusal as the latest row only moves that row's `last_at` and
/// `times`, so an operation asked again every minute (the Cloud's queue) is one row that says how
/// long it has been refused. Errors that are not refusals are not written; a log that cannot be
/// written loses the line, never the answer.
pub async fn record_refusal(h: &mut Pg, op: &str, args: &Value, e: &OpError) {
	let Some(kind) = e.kind else {
		return;
	};
	if matches!(kind, Kind::NoCatalog | Kind::NothingToDo) {
		return;
	}
	let sql = "with latest as (select * from lepis.refusal order by id desc limit 1), \
		bumped as (update lepis.refusal r set last_at = now(), times = r.times + 1 from latest l \
		where r.id = l.id and l.op = $1 and l.args = $2::jsonb and l.kind = $3 and l.reason = $4 returning r.id), \
		pruned as (delete from lepis.refusal where last_at < now() - interval '30 days') \
		insert into lepis.refusal (op, args, kind, reason) select $1, $2::jsonb, $3, $4 \
		where not exists (select from bumped)";
	let args = args.to_string();
	if let Err(err) = h
		.query(sql, &[op, args.as_str(), kind.name(), e.message.as_str()])
		.await
	{
		tracing::warn!("a refusal could not be written to lepis.refusal: {err}");
	}
}

/// The latest refusals, newest first.
pub async fn refusals(h: &mut Pg, limit: i64) -> Result<Value, OpError> {
	if !ensure_jobs_schema(h).await? {
		return Ok(json!([]));
	}
	let rows = h
		.query(
			"select coalesce(json_agg(r order by id desc), '[]')::text from (select id, op, args, kind, reason, \
			first_at, last_at, times from lepis.refusal order by id desc limit $1) r",
			&[&limit.to_string()],
		)
		.await?;
	Ok(rows
		.first()
		.and_then(|r| r.first().cloned().flatten())
		.and_then(|t| serde_json::from_str(&t).ok())
		.unwrap_or(json!([])))
}

async fn submit_job(
	app: &Arc<App>,
	h: &mut Pg,
	op: &Op,
	args: &Value,
) -> Result<(i64, Value), OpError> {
	if !ensure_jobs_schema(h).await? {
		return Err(OpError::refused(
			Kind::NoCatalog,
			"this database has no Lepis catalog (schema lepis)",
		));
	}
	let cluster: Value = h
		.value("select settings::text from lepis.cluster where id = 1", &[])
		.await?
		.and_then(|v| serde_json::from_str(&v).ok())
		.unwrap_or(Value::Null);
	let settings = Settings::from_json(&cluster, args);
	let planned = match plan::plan(app, h, op, settings).await {
		Ok(p) => p,
		// A guard's readdress already done: the row keeps its epoch, so an older guard asking
		// later is stale. Only here, where a job was asked for, never at a plan alone.
		Err(e) if e.kind == Some(Kind::AlreadyDone) => {
			if let Op::NodeReaddress {
				node,
				spec,
				epoch: Some(epoch),
			} = op
			{
				let c = super::load_catalog(h).await?;
				if let Ok(id) = node.resolve(&c) {
					super::readdress::keep_epoch(h, id, spec, Some(*epoch)).await?;
				}
			}
			return Err(e);
		}
		Err(e) => return Err(e),
	};
	if planned.steps.is_empty() {
		return Err(OpError::refused(
			Kind::NothingToDo,
			"there is nothing to do",
		));
	}
	let mut sql = format!(
		"begin; insert into lepis.job (op, args, plan) values ({}, {}::jsonb, {}::jsonb) returning id;",
		quote_literal(op.name()),
		quote_literal(&args.to_string()),
		quote_literal(&planned.summary.to_string()),
	);
	for (n, st) in planned.steps.iter().enumerate() {
		sql.push_str(&format!(
			"insert into lepis.job_step (job_id, n, kind, args) values (currval(pg_get_serial_sequence('lepis.job', 'id')), {n}, {}, {}::jsonb);",
			quote_literal(st.kind()),
			quote_literal(&st.args().to_string()),
		));
	}
	sql.push_str("commit;");
	let rows = match h.simple(&sql).await {
		Ok(r) => r,
		Err(e) => {
			let _ = h.simple("rollback").await;
			return Err(e);
		}
	};
	let id = rows
		.first()
		.and_then(|r| r.first().cloned().flatten())
		.and_then(|v| v.parse().ok())
		.ok_or_else(|| OpError::new("the job was not written"))?;
	Ok((id, planned.summary))
}

/// Asks a job to stop: a pending one is cancelled at once, a running one at its next step
/// boundary (a move before its cutover rolls back; after it, it finishes).
pub async fn cancel(h: &mut Pg, id: i64) -> Result<String, OpError> {
	let rows = h
		.query(
			"update lepis.job set state = case state when 'pending' then 'cancelled' \
			when 'running' then 'cancelling' else state end, updated_at = now(), \
			finished_at = case when state = 'pending' then now() else finished_at end \
			where id = $1 returning state",
			&[&id.to_string()],
		)
		.await?;
	rows.first()
		.and_then(|r| r.first().cloned().flatten())
		.ok_or_else(|| OpError::refused(Kind::NoSuchJob, format!("there is no job {id}")))
}

/// The keyspaces and tables a step (`$s`) names, as a JSON array of strings.
macro_rules! step_names {
	($s:literal) => {
		concat!(
			"(jsonb_path_query_array(",
			$s,
			".args, 'strict $.**.keyspace ? (@.type() == \"string\")') || jsonb_path_query_array(",
			$s,
			".args, 'strict $.**.table ? (@.type() == \"string\")') || jsonb_path_query_array(",
			$s,
			".args, 'strict $.**.tables[*] ? (@.type() == \"string\")') || jsonb_path_query_array(",
			$s,
			".args, 'strict $.**.name ? (@.type() == \"string\")'))"
		)
	};
}

/// The kinds of steps that change no table's rows, place or definition. Every other kind counts,
/// one that is not known here too.
macro_rules! still_kinds {
	() => {
		"('node.check', 'node.insert', 'roles.sync', 'node.attach', 'node.failover', 'node.readdress', 'verify', 'restore_point')"
	};
}

/// The jobs made after job `o` that may have changed what its steps were planned on. A plan is
/// made on the catalog of its time, and a move keeps what it worked out for its reruns, so a job
/// goes on only while nothing made after it touches the same tables or keyspaces, whatever became
/// of that one. A step that names none counts for every table. A job cancelled before any of its
/// steps began did nothing.
macro_rules! later_jobs {
	() => {
		concat!(
			"lepis.job l, lepis.job_step ls, lepis.job_step os \
			where l.id > o.id and ls.job_id = l.id and os.job_id = o.id and ls.kind not in ",
			still_kinds!(),
			" and os.kind not in ",
			still_kinds!(),
			" and (l.state <> 'cancelled' or exists (select from lepis.job_step b where b.job_id = l.id \
				and (b.started_at is not null or b.detail <> '{}'))) \
			and (",
			step_names!("ls"),
			" = '[]' or ",
			step_names!("os"),
			" = '[]' or exists (select from jsonb_array_elements(",
			step_names!("ls"),
			") a join jsonb_array_elements(",
			step_names!("os"),
			") b on a = b))"
		)
	};
}

/// `resume`'s statement: `$1` the job. Nothing is set running when a later job may have changed
/// what this one was planned on (`later_jobs`).
pub const RESUME_SQL: &str = concat!(
	"with j as (update lepis.job o set state = 'running', error = null, finished_at = null, \
			updated_at = now() where o.id = $1 and o.state = 'failed' and not exists (select from ",
	later_jobs!(),
	") returning id) \
			update lepis.job_step s set state = 'pending', finished_at = null, \
			started_at = case when s.kind in ('transfer', 'dechunk', 'dissolve', 'cleanup') then null \
				else s.started_at end, \
			detail = s.detail - 'error' - 'step_attempts' - coalesce((select array_agg(k) \
				from jsonb_object_keys(s.detail) k where k like 'retire\\_lsn\\_%' and not exists \
				(select 1 from lepis.node n where n.state = 'removed' and k = 'retire_lsn_' || n.id)), \
				'{}'::text[]) from j \
			where s.job_id = j.id and s.state = 'failed' returning s.n"
);

/// The later job a failed one (`$1`) can't go on for, and whether both name a table or keyspace:
/// the newest that does, or else the newest of the others.
pub const LATER_JOB_SQL: &str = concat!(
	"select l.id::text, (",
	step_names!("ls"),
	" <> '[]' and ",
	step_names!("os"),
	" <> '[]')::text from lepis.job o, ",
	later_jobs!(),
	" and o.id = $1 and o.state = 'failed' order by 2 desc, l.id desc limit 1"
);

/// Why job `id` does not go on: job `later`, which names one of its tables or keyspaces, or
/// (`named` false) one of the two names none.
fn outdated(id: i64, later: &str, named: bool) -> String {
	let what = if named {
		"works on the same tables"
	} else {
		"may have changed the same tables"
	};
	format!("Job {id} can't go on: job {later}, started after it, {what}. Start a new job instead.")
}

/// Runs a failed job again from the step that failed, while its plan still holds (`later_jobs`).
/// A failed step that moves rows or drops chunks (`stream::HELD_KINDS`) is admitted again under
/// `lepis.hold` (its `started_at` is cleared): while failed it moved nothing, and `lepis.moving()`
/// said so. A removal's retire position (`retire_lsn_<id>`) of a node not yet removed is forgotten,
/// so the rerun writes a new one.
pub async fn resume(h: &mut Pg, id: i64) -> Result<String, OpError> {
	if h.value(
		"select state from lepis.job where id = $1",
		&[&id.to_string()],
	)
	.await?
	.is_none()
	{
		return Err(OpError::refused(
			Kind::NoSuchJob,
			format!("there is no job {id}"),
		));
	}
	// A job being written now is waited for, and none is written until this one is set running.
	let done = async {
		h.simple(
			"begin; set local lock_timeout = '5s'; lock table lepis.job in share row exclusive mode",
		)
		.await?;
		let rows = h.query(RESUME_SQL, &[&id.to_string()]).await?;
		if !rows.is_empty() {
			h.simple("commit").await?;
			return Ok(());
		}
		let later = h.query(LATER_JOB_SQL, &[&id.to_string()]).await?;
		let why = match later
			.first()
			.map(|r| (r.first().cloned().flatten(), r.get(1).cloned().flatten()))
		{
			Some((Some(l), named)) => outdated(id, &l, named.as_deref() == Some("true")),
			_ => format!(
				"job {id} is not a failed job; only a failed job is resumed (a running one resumes by itself)"
			),
		};
		Err(OpError::refused(Kind::JobNotFailed, why))
	}
	.await;
	if done.is_err() {
		let _ = h.simple("rollback").await;
	}
	done.map(|()| "running".into())
}

/// A job and its steps, as the admin API shows them.
pub async fn show(h: &mut Pg, id: i64) -> Result<Value, OpError> {
	let job = h
		.query(
			"select row_to_json(j)::text from (select id, op, args, plan, state, error, runner, \
			created_at, updated_at, finished_at from lepis.job where id = $1) j",
			&[&id.to_string()],
		)
		.await?;
	let Some(text) = job.first().and_then(|r| r.first().cloned().flatten()) else {
		return Err(OpError::refused(
			Kind::NoSuchJob,
			format!("there is no job {id}"),
		));
	};
	let mut v: Value = serde_json::from_str(&text).map_err(|e| OpError::new(e.to_string()))?;
	let steps = h
		.query(
			"select coalesce(json_agg(s order by n), '[]')::text from (select n, kind, args, state, detail, \
			started_at, finished_at from lepis.job_step where job_id = $1) s",
			&[&id.to_string()],
		)
		.await?;
	let steps: Value = steps
		.first()
		.and_then(|r| r.first().cloned().flatten())
		.and_then(|t| serde_json::from_str(&t).ok())
		.unwrap_or(json!([]));
	v["steps"] = steps;
	Ok(v)
}

pub async fn list(h: &mut Pg, limit: i64) -> Result<Value, OpError> {
	let rows = h
		.query(
			"select coalesce(json_agg(j order by id desc), '[]')::text from (select id, op, state, error, \
			coalesce(args->>'actor', 'person') actor, created_at, finished_at, (select count(*) from lepis.job_step s where s.job_id = job.id) steps, \
			(select count(*) from lepis.job_step s where s.job_id = job.id and s.state in ('done', 'skipped')) steps_done \
			from lepis.job order by id desc limit $1) j",
			&[&limit.to_string()],
		)
		.await?;
	Ok(rows
		.first()
		.and_then(|r| r.first().cloned().flatten())
		.and_then(|t| serde_json::from_str(&t).ok())
		.unwrap_or(json!([])))
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn reachability_goes_first_and_a_parked_job_is_passed_by() {
		let s = next_job_sql(&[]);
		assert!(
			s.ends_with("order by (op in ('node.readdress', 'node.failover')) desc, id limit 1"),
			"{s}"
		);
		assert!(!s.contains("not in"), "{s}");
		let s = next_job_sql(&[4, 9]);
		assert!(
			s.contains("and (state = 'cancelling' or id not in (4, 9))"),
			"a parked job is passed by unless it is being cancelled: {s}"
		);
		assert!(
			s.contains("p.id in (4, 9) and p.id <> j.id and p.state = 'running'"),
			"a parked job begun keeps the others off its keyspaces and tables: {s}"
		);
	}

	/// The kinds that never stand in a resume's way are kinds there are, and none of them moves
	/// rows or drops chunks.
	#[test]
	fn a_later_job_counts_unless_its_steps_change_no_table() {
		let still: Vec<&str> = still_kinds!()
			.trim_matches(['(', ')'])
			.split(", ")
			.map(|k| k.trim_matches('\''))
			.collect();
		assert_eq!(still.len(), 8, "{still:?}");
		for k in &still {
			assert!(!super::super::stream::HELD_KINDS.contains(k), "{k}");
		}
		for k in [
			"transfer",
			"catalog",
			"fences",
			"table.create",
			"table.drop",
			"dechunk",
			"dissolve",
			"cleanup",
		] {
			assert!(!still.contains(&k), "{k}");
		}
		for s in [RESUME_SQL, LATER_JOB_SQL] {
			assert_eq!(s.matches(still_kinds!()).count(), 2, "{s}");
			assert!(s.contains("l.id > o.id"), "{s}");
		}
	}

	#[test]
	fn a_job_that_can_not_go_on_names_the_later_one() {
		assert_eq!(
			outdated(4, "5", true),
			"Job 4 can't go on: job 5, started after it, works on the same tables. Start a new job instead."
		);
		assert_eq!(
			outdated(4, "5", false),
			"Job 4 can't go on: job 5, started after it, may have changed the same tables. Start a new job instead."
		);
	}
}
