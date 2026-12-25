//! `node.readdress`: a node is reached somewhere else now, and its catalog row says so.
//!
//! Whoever runs the nodes may move one: in SnoutData Cloud a node, or the home with the router
//! beside it, can move to another machine, after which the router dials it at another host and
//! port, and the other nodes reach it (for a subscription) by other labels (`spec::reach`). Its id,
//! name, ranges, pins and fences stay what they are; only `host`, `port` and the addressing labels
//! (`spec::ADDRESS_LABELS`) change, in one home transaction with the epoch, so every router reads
//! the new address.
//!
//! A session still on the old address ends a second after its router has read the new one (`left.rs`), also
//! when the server is the same one and well: 08007 for a commit under way, else 08006. The router cannot
//! tell that server from one that is gone.
//!
//! What is checked first, at the plan and again when the step runs: the node is in the catalog and
//! not removed, no other node is at that address, and the node answers there in the state its
//! catalog row implies (a joining node is a standby, in recovery; an active or draining one is
//! not). A row that already says all of it is refused as already done at the plan, and left as it
//! is by the step, so running it twice changes nothing.
//!
//! A guard's readdress carries its witness epoch (`epoch`); the row keeps the newest it took
//! (`labels.readdress_epoch`), and one older than that is refused (`stale_epoch`), so a job written
//! for an old primary never wins over the new one's, whatever order the jobs run in.

use serde_json::{Value, json};

use super::Kind;
use super::attach::target_of;
use super::spec::{ADDRESS_LABELS, NodeSpec};
use super::steps::{StepCtx, in_recovery};
use super::{OpError, Pg, Target, load_catalog, state_name};
use crate::catalog::{Catalog, NodeId, NodeState, quote_literal};
use crate::server::App;

/// The label that keeps the newest guard epoch a readdress took.
pub const EPOCH_LABEL: &str = "readdress_epoch";

/// The label a person's readdress (no epoch) sets, and a guard's clears: the row's address is no
/// longer the one its epoch named, so the guard of that epoch may put its own back.
pub const BY_HAND_LABEL: &str = "readdress_by_hand";

/// The most a guard's epoch may be above the row's last: a witness epoch moves by one per
/// promotion, so one far ahead is a token misused to pin the row against every later primary.
pub const MAX_EPOCH_STEP: i64 = 1_000_000;

/// A guard's readdress at `epoch` refused when the row took a newer one, or the same one for
/// another address (`at`: whether it asks for the address the row has; one epoch is one primary)
/// unless a person re-addressed the row since, or when it is more than `MAX_EPOCH_STEP` above the
/// row's last (0 when it has none).
pub fn stale(labels: &Value, name: &str, epoch: Option<i64>, at: bool) -> Option<OpError> {
	let e = epoch?;
	let last = labels.get(EPOCH_LABEL).and_then(super::i64_of);
	if e > last.unwrap_or(0).saturating_add(MAX_EPOCH_STEP) {
		return Some(OpError::refused(
			Kind::BadRequest,
			format!(
				"epoch {e} is more than {MAX_EPOCH_STEP} above {name}'s last readdress ({})",
				last.unwrap_or(0)
			),
		));
	}
	let have = last?;
	let by_hand = labels.get(BY_HAND_LABEL).and_then(Value::as_bool) == Some(true);
	if e == have && !at && !by_hand {
		return Some(OpError::refused(
			Kind::StaleEpoch,
			format!(
				"{name} was re-addressed at witness epoch {have} to another address; one epoch names one primary"
			),
		));
	}
	(e < have).then(|| {
		OpError::refused(
			Kind::StaleEpoch,
			format!(
				"{name} was re-addressed at witness epoch {have}; this asks at {e}, an older primary's"
			),
		)
	})
}

/// The node's labels as its row holds them.
async fn labels_of(h: &mut Pg, node: NodeId) -> Result<Value, OpError> {
	let text = h
		.value(
			"select coalesce(labels, '{}')::text from lepis.node where id = $1",
			&[&node.0.to_string()],
		)
		.await?
		.unwrap_or_else(|| "{}".into());
	Ok(serde_json::from_str(&text).unwrap_or_else(|_| json!({})))
}

/// The addressing labels of a label object, and nothing else.
pub fn only_address(labels: &Value) -> Value {
	let mut v = json!({});
	for k in ADDRESS_LABELS {
		if let Some(x) = labels.get(k).filter(|x| !x.is_null()) {
			v[k] = x.clone();
		}
	}
	v
}

/// Why this address may not be written on this node, or None. Pure, so the rules are tested.
pub fn refusal(c: &Catalog, node: NodeId, spec: &NodeSpec) -> Option<OpError> {
	let Some(n) = c.nodes.get(&node) else {
		return Some(OpError::refused(
			Kind::NoSuchNode,
			format!("there is no {node}"),
		));
	};
	if n.state == NodeState::Removed {
		return Some(OpError::refused(
			Kind::NodeUnsuitable,
			format!(
				"{} is removed; only a node of the cluster is re-addressed",
				n.name
			),
		));
	}
	if spec.host.is_empty() || spec.port == 0 {
		return Some(OpError::refused(
			Kind::BadRequest,
			"host and port are required",
		));
	}
	if let Some(o) = c.nodes.values().find(|o| {
		o.id != node && o.state != NodeState::Removed && o.host == spec.host && o.port == spec.port
	}) {
		return Some(OpError::refused(
			Kind::NodeNameTaken,
			format!("{}:{} is {}'s address", spec.host, spec.port, o.name),
		));
	}
	None
}

/// Whether the row already says this: the same host and port, and the same addressing labels.
pub fn already(c: &Catalog, node: NodeId, spec: &NodeSpec, labels: &Value) -> bool {
	c.nodes.get(&node).is_some_and(|n| {
		n.host == spec.host && n.port == spec.port && only_address(labels) == spec.address_labels()
	})
}

/// The node answers at the new address, in the state its row implies.
async fn reachable(app: &App, c: &Catalog, node: NodeId, spec: &NodeSpec) -> Result<(), OpError> {
	let n = &c.nodes[&node];
	let at = NodeSpec {
		name: n.name.clone(),
		dbname: n.dbname.clone(),
		sslmode: n.sslmode,
		..spec.clone()
	};
	let target: Target = target_of(app, &at);
	let mut pg = Pg::connect(app, &target).await?;
	let standby = in_recovery(&mut pg).await?;
	pg.close().await;
	let wanted = n.state == NodeState::Joining;
	if standby != wanted {
		return Err(OpError::refused(
			Kind::NodeUnsuitable,
			format!(
				"{} is {}, and what answers at {}:{} {}",
				n.name,
				state_name(n.state),
				spec.host,
				spec.port,
				if standby {
					"is a standby"
				} else {
					"is not a standby"
				}
			),
		));
	}
	Ok(())
}

/// Writes `epoch` into the row's labels, and clears a person's mark, when the row's is no newer
/// and its address is still `spec`'s (the address unchanged): one conditional update, so a newer
/// epoch or another address written meanwhile is never overwritten.
pub async fn keep_epoch(
	h: &mut Pg,
	node: NodeId,
	spec: &NodeSpec,
	epoch: Option<i64>,
) -> Result<(), OpError> {
	let Some(e) = epoch else {
		return Ok(());
	};
	h.query(
		&format!(
			"update lepis.node set labels = (coalesce(labels, '{{}}'::jsonb) - '{BY_HAND_LABEL}') || jsonb_build_object('{EPOCH_LABEL}', $2::bigint) \
			where id = $1::int and host = $3 and port = $4::int \
				and coalesce((labels->>'{EPOCH_LABEL}')::bigint, -1) <= $2::bigint \
				and (coalesce((labels->>'{EPOCH_LABEL}')::bigint, -1) < $2::bigint or labels ? '{BY_HAND_LABEL}')"
		),
		&[&node.0.to_string(), &e.to_string(), &spec.host, &spec.port.to_string()],
	)
	.await?;
	Ok(())
}

/// What `plan` refuses on, so a re-address that cannot be right is refused before it is a job.
pub async fn precheck(
	app: &App,
	c: &Catalog,
	node: NodeId,
	spec: &NodeSpec,
	epoch: Option<i64>,
) -> Result<(), OpError> {
	if let Some(e) = refusal(c, node, spec) {
		return Err(e);
	}
	let mut h = Pg::connect(app, &Target::home(app)).await?;
	let all = labels_of(&mut h, node).await?;
	let done = already(c, node, spec, &only_address(&all));
	if let Some(e) = stale(&all, &c.nodes[&node].name, epoch, done) {
		h.close().await;
		return Err(e);
	}
	h.close().await;
	// Refused as done; a job's submission still keeps the epoch (`engine::submit_job`), a plan
	// alone writes nothing.
	if done {
		return Err(OpError::refused(
			Kind::AlreadyDone,
			format!(
				"{} is already at {}:{}",
				c.nodes[&node].name, spec.host, spec.port
			),
		));
	}
	reachable(app, c, node, spec).await
}

/// The step: checked again, then the row written with the epoch, unless it already says it.
pub async fn run(
	cx: &mut StepCtx,
	h: &mut Pg,
	node: NodeId,
	spec: &NodeSpec,
	epoch: Option<i64>,
) -> Result<(), OpError> {
	let c = load_catalog(h).await?;
	if let Some(e) = refusal(&c, node, spec) {
		return Err(e);
	}
	let all = labels_of(h, node).await?;
	let at = already(&c, node, spec, &only_address(&all));
	if let Some(e) = stale(&all, &c.nodes[&node].name, epoch, at) {
		return Err(e);
	}
	// The newest guard epoch the row has taken, this one's or the one before (a person's
	// readdress, with none, keeps it and marks the row).
	let mut labels = spec.address_labels();
	let have = all.get(EPOCH_LABEL).and_then(super::i64_of);
	if let Some(e) = epoch.max(have) {
		labels[EPOCH_LABEL] = json!(e);
	}
	if epoch.is_none() && have.is_some() {
		labels[BY_HAND_LABEL] = json!(true);
	}
	if at {
		// The newest epoch is kept even when the address is already this one.
		keep_epoch(h, node, spec, epoch).await?;
		return cx.save(h, json!({"readdressed": false})).await;
	}
	reachable(&cx.app, &c, node, spec).await?;
	let drop = ADDRESS_LABELS
		.iter()
		.chain([&EPOCH_LABEL, &BY_HAND_LABEL])
		.map(|k| format!(" - '{k}'"))
		.collect::<String>();
	h.simple(&format!(
		"begin; update lepis.node set host = {}, port = {}, \
		labels = (coalesce(labels, '{{}}'::jsonb){drop}) || {}::jsonb where id = {}; \
		select lepis.bump(); {} commit",
		quote_literal(&spec.host),
		spec.port,
		quote_literal(&labels.to_string()),
		node.0,
		cx.save_sql(
			&json!({"readdressed": true, "host": spec.host, "port": spec.port, "epoch": epoch})
		),
	))
	.await?;
	Ok(())
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::ops::tests::cat;

	fn spec(v: Value) -> NodeSpec {
		let mut v = v;
		v["name"] = json!("");
		NodeSpec::from_json(&v).unwrap()
	}

	#[test]
	fn refuses_what_cannot_be_right() {
		let mut c = cat(2, 2);
		let n2 = c.nodes[&NodeId(2)].clone();
		let s = spec(json!({"host": "10.0.0.7", "port": 15433}));
		assert!(refusal(&c, NodeId(2), &s).is_none());
		assert_eq!(
			refusal(&c, NodeId(99), &s).unwrap().kind,
			Some(Kind::NoSuchNode)
		);
		let taken = spec(json!({"host": n2.host, "port": n2.port}));
		assert_eq!(
			refusal(&c, NodeId(1), &taken).unwrap().kind,
			Some(Kind::NodeNameTaken)
		);
		// Its own address is not another node's.
		assert!(refusal(&c, NodeId(2), &taken).is_none());
		c.nodes.get_mut(&NodeId(2)).unwrap().state = NodeState::Removed;
		assert_eq!(
			refusal(&c, NodeId(2), &s).unwrap().kind,
			Some(Kind::NodeUnsuitable)
		);
		// A removed node's old address is free.
		assert!(refusal(&c, NodeId(1), &taken).is_none());
	}

	#[test]
	fn a_readdress_older_than_the_rows_last_is_refused() {
		let row = json!({"readdress_epoch": 5, "peer_host": "a"});
		assert_eq!(
			stale(&row, "n2", Some(4), true).unwrap().kind,
			Some(Kind::StaleEpoch)
		);
		assert!(
			stale(&row, "n2", Some(5), true).is_none(),
			"the same epoch again"
		);
		assert!(stale(&row, "n2", Some(6), true).is_none());
		assert_eq!(
			stale(&row, "n2", Some(5), false).unwrap().kind,
			Some(Kind::StaleEpoch),
			"the same epoch for another address"
		);
		let by_hand = json!({"readdress_epoch": 5, "readdress_by_hand": true});
		assert!(
			stale(&by_hand, "n2", Some(5), false).is_none(),
			"the same epoch for another address after a person's readdress"
		);
		assert_eq!(
			stale(&by_hand, "n2", Some(4), false).unwrap().kind,
			Some(Kind::StaleEpoch)
		);
		assert!(
			stale(&row, "n2", Some(6), false).is_none(),
			"a newer primary elsewhere"
		);
		assert!(
			stale(&row, "n2", None, false).is_none(),
			"a person's, elsewhere"
		);
		assert!(
			stale(&row, "n2", None, true).is_none(),
			"a person's readdress"
		);
		assert!(
			stale(&json!({}), "n2", Some(0), true).is_none(),
			"none taken yet"
		);
		// Far ahead: refused, so a token cannot pin the row against every later primary.
		assert_eq!(
			stale(&row, "n2", Some(5 + MAX_EPOCH_STEP + 1), true)
				.unwrap()
				.kind,
			Some(Kind::BadRequest)
		);
		assert!(stale(&row, "n2", Some(5 + MAX_EPOCH_STEP), true).is_none());
		assert!(stale(&json!({}), "n2", Some(MAX_EPOCH_STEP + 1), true).is_some());
	}

	#[test]
	fn already_compares_the_address_and_its_labels_only() {
		let c = cat(2, 2);
		let n2 = c.nodes[&NodeId(2)].clone();
		let same = spec(json!({"host": n2.host, "port": n2.port}));
		assert!(already(&c, NodeId(2), &same, &json!({"standby_of": 1})));
		assert!(!already(&c, NodeId(2), &same, &json!({"peer_host": "x"})));
		let site = spec(
			json!({"host": n2.host, "port": n2.port, "site": "10.0.0.5", "site_host": "pod", "site_port": 5432, "peer_host": "10.0.0.5", "peer_port": 15433}),
		);
		assert!(!already(&c, NodeId(2), &site, &json!({})));
		assert!(already(
			&c,
			NodeId(2),
			&site,
			&json!({"site": "10.0.0.5", "site_host": "pod", "site_port": 5432, "peer_host": "10.0.0.5", "peer_port": 15433, "failed_over_from": "n9"})
		));
		let moved = spec(json!({"host": "10.0.0.6", "port": n2.port}));
		assert!(!already(&c, NodeId(2), &moved, &json!({})));
	}
}
