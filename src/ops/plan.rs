//! `plan`: an operation turned into the steps a job will run, against the catalog as it is now,
//! with what will move, how much, how long the copy should take and what pause to expect. A plan
//! runs nothing; `run` writes the same plan as a job.
//!
//! How much is read from each source node's own statistics (`pg_total_relation_size`,
//! `reltuples`) scaled by the share of the hash space that moves, which is exact in expectation
//! because the hash is uniform. The copy time assumes `copy_mb_per_s` (chosen, 50 MB/s by
//! default); the pause is an estimate, and the job records the one it measured.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use serde_json::{Value, json};

use super::Kind;
use super::spec::{NodeSpec, Op, Step, TransferSpec};
use super::steps::{check_node, connect_node, tables_of};
use super::{Change, OpError, Pg, Settings, Target, load_catalog, qualified, schema};
use crate::catalog::{Catalog, Keyspace, NodeId, NodeState, Range, RelationKind, RelationName};
use crate::chunk;
use crate::hash::KeyType;
use crate::server::App;

#[derive(Debug)]
pub struct Planned {
	pub steps: Vec<Step>,
	pub summary: Value,
}

fn width(r: &Range) -> u128 {
	(r.hi as i128 - r.lo as i128 + 1) as u128
}

/// Nodes that can take rows: active, not being drained.
fn active(c: &Catalog) -> Vec<NodeId> {
	c.nodes
		.values()
		.filter(|n| n.state == NodeState::Active)
		.map(|n| n.id)
		.collect()
}

/// Where a rebalance may put ranges: the active nodes and the joining ones. A node attached from
/// the home's backup (Cloud) stays Joining, a standby, until a range moves onto it, so counting
/// only Active nodes made a rebalance right after an attach plan nothing at all, while a hand
/// move onto the same node worked. Draining and removed nodes are never destinations.
fn destinations(c: &Catalog) -> Vec<NodeId> {
	c.nodes
		.values()
		.filter(|n| matches!(n.state, NodeState::Active | NodeState::Joining))
		.map(|n| n.id)
		.collect()
}

/// Who owned the hash `at` in `ranges` (the layout before a plan).
fn owner_before(ranges: &[Range], at: i64) -> Option<NodeId> {
	ranges
		.iter()
		.find(|r| r.lo <= at && at <= r.hi)
		.map(|r| r.node)
}

/// Each joining node attached as a physical standby, and the node it is a standby of (its
/// `standby_of` label, which the catalog does not carry), for `rebalance_from`.
async fn joining_sources(app: &Arc<App>, c: &Catalog) -> Result<BTreeMap<NodeId, NodeId>, OpError> {
	let joining: Vec<NodeId> = c
		.nodes
		.values()
		.filter(|n| n.state == NodeState::Joining)
		.map(|n| n.id)
		.collect();
	let mut out = BTreeMap::new();
	if joining.is_empty() {
		return Ok(out);
	}
	let mut h = Pg::connect(app, &Target::home(app)).await?;
	for n in joining {
		if let Some(of) = super::physical::standby_of(&mut h, n).await? {
			out.insert(n, of);
		}
	}
	Ok(out)
}

fn ks<'a>(c: &'a Catalog, name: &str) -> Result<&'a Keyspace, OpError> {
	c.keyspaces.get(name).ok_or_else(|| {
		OpError::refused(Kind::NoSuchKeyspace, format!("there is no keyspace {name}"))
	})
}

/// Moves that even out a keyspace's share of the hash space over `members`, splitting a range
/// when none fits. Ranges on nodes that are not members (being drained) all move. Returns the
/// splits, in order, as (lo, at), and the final layout.
/// Where a range `[lo, hi]` of `ks` may be cut nearest `at` (the upper half starting there):
/// `at` itself in a keyspace without chunks, else the chunk boundary inside the range nearest it
/// (a range is a set of whole chunks). None when no boundary is inside.
pub fn snap_to_chunk(ks: &Keyspace, lo: i64, hi: i64, at: i64) -> Option<i64> {
	if ks.chunks.is_empty() {
		return (at > lo && at <= hi).then_some(at);
	}
	ks.chunks
		.iter()
		.map(|c| c.lo)
		.filter(|b| *b > lo && *b <= hi)
		.min_by_key(|b| (i128::from(*b) - i128::from(at)).unsigned_abs())
}

pub fn rebalance(ks: &Keyspace, members: &[NodeId]) -> (Vec<(i64, i64)>, Vec<Range>) {
	rebalance_from(ks, members, &BTreeMap::new())
}

/// `rebalance`, with `only_from`: a joining node attached as a physical standby (L8, the Cloud's
/// node add) can take ranges only from the node it is a standby of, until a move from that node
/// promotes it (`physical::select` refuses anything else). A plan that gave it a range from any
/// other node failed at that transfer every time it ran: adding a node to a cluster of three, the
/// rebalance moved node 3's share onto the new standby of node 1 (the node-failure drill,
/// 2026-10-15). Such a node is given its share from its source alone, and never gives one away in
/// the same plan; a later rebalance evens out the rest once it is active.
pub fn rebalance_from(
	ks: &Keyspace,
	members: &[NodeId],
	only_from: &BTreeMap<NodeId, NodeId>,
) -> (Vec<(i64, i64)>, Vec<Range>) {
	let mut ranges = ks.ranges.clone();
	let mut splits = Vec::new();
	if members.is_empty() {
		return (splits, ranges);
	}
	// Whether `b` may take a range from `a` in this plan.
	let may = |b: NodeId, a: NodeId| {
		only_from.get(&b).is_none_or(|of| *of == a) && !only_from.contains_key(&a)
	};
	let total: u128 = ranges.iter().map(width).sum();
	let fair = total / members.len() as u128;
	let tolerance = (fair / 20).max(1);
	for _ in 0..512 {
		let mut load: BTreeMap<NodeId, u128> = members.iter().map(|n| (*n, 0)).collect();
		let mut outsider = None;
		for r in &ranges {
			match load.get_mut(&r.node) {
				Some(l) => *l += width(r),
				None => outsider = Some(r.node),
			}
		}
		if let Some(a) = outsider {
			let Some((&b, _)) = load
				.iter()
				.filter(|(n, _)| may(**n, a))
				.min_by_key(|(n, l)| (**l, **n))
			else {
				break;
			};
			let i = ranges
				.iter()
				.position(|r| r.node == a)
				.expect("outsider range");
			ranges[i].node = b;
			continue;
		}
		// The least-loaded node that can take a range, and the most-loaded node it may take one
		// from, the pair with something worth moving between them and a range that may move.
		let mut by_load: Vec<(NodeId, u128)> = load.iter().map(|(n, l)| (*n, *l)).collect();
		by_load.sort_by_key(|(n, l)| (*l, *n));
		// A range may go to a joining standby only if its source held it before this plan.
		let movable = |r: &Range, a: NodeId, b: NodeId| {
			r.node == a
				&& (!only_from.contains_key(&b) || owner_before(&ks.ranges, r.lo) == Some(a))
		};
		let mut chosen = None;
		for &(b, lb) in &by_load {
			let Some((a, la)) = load
				.iter()
				.filter(|(n, _)| **n != b && may(b, **n))
				.max_by_key(|(n, l)| (**l, std::cmp::Reverse(**n)))
				.map(|(n, l)| (*n, *l))
			else {
				continue;
			};
			if la <= lb || la - lb <= tolerance {
				continue;
			}
			let diff = la - lb;
			let want = diff / 2;
			// The range on `a` whose width is nearest `want` without reaching `diff`.
			let pick = ranges
				.iter()
				.enumerate()
				.filter(|(_, r)| movable(r, a, b) && width(r) < diff)
				.min_by_key(|(_, r)| width(r).abs_diff(want))
				.map(|(i, _)| i);
			let split = ranges
				.iter()
				.enumerate()
				.filter(|(_, r)| {
					movable(r, a, b)
						&& width(r) > want && snap_to_chunk(ks, r.lo, r.hi, r.lo.saturating_add(1))
						.is_some()
				})
				.min_by_key(|(_, r)| width(r))
				.map(|(i, _)| i);
			if pick.is_some() || split.is_some() {
				chosen = Some((b, want, pick, split));
				break;
			}
		}
		let Some((b, want, pick, split)) = chosen else {
			break;
		};
		match (pick, split) {
			(Some(i), _) => ranges[i].node = b,
			(None, Some(i)) => {
				let r = ranges[i];
				let at = (r.lo as i128 + want as i128) as i64;
				let Some(at) = snap_to_chunk(ks, r.lo, r.hi, at) else {
					break;
				};
				splits.push((r.lo, at));
				ranges[i].hi = at - 1;
				ranges[i].node = b;
				ranges.insert(
					i + 1,
					Range {
						lo: at,
						hi: r.hi,
						node: r.node,
					},
				);
			}
			(None, None) => break,
		}
	}
	(splits, ranges)
}

/// The steps that take a keyspace from its layout to `ranges` (after `splits`): the splits, then
/// one transfer per (source, target) pair carrying every range between them.
fn moves_to(
	c: &Catalog,
	name: &str,
	splits: &[(i64, i64)],
	ranges: &[Range],
) -> Result<Vec<Step>, OpError> {
	let k = ks(c, name)?;
	let mut steps: Vec<Step> = splits
		.iter()
		.map(|(lo, at)| {
			Step::Catalog(Change::Split {
				keyspace: name.into(),
				lo: *lo,
				at: *at,
			})
		})
		.collect();
	let mut by_pair: BTreeMap<(NodeId, NodeId), Vec<Change>> = BTreeMap::new();
	for r in ranges {
		let from = k.owner_of_hash(r.lo);
		if from != r.node {
			by_pair
				.entry((from, r.node))
				.or_default()
				.push(Change::RangeOwner {
					keyspace: name.into(),
					lo: r.lo,
					hi: r.hi,
					to: r.node,
				});
		}
	}
	let tables = tables_of(c, name);
	for ((from, to), changes) in by_pair {
		steps.push(Step::Transfer(TransferSpec {
			source: from,
			targets: vec![to],
			tables: tables.clone(),
			change: if changes.len() == 1 {
				changes.into_iter().next().expect("one")
			} else {
				Change::Many(changes)
			},
		}));
	}
	Ok(steps)
}

fn least_loaded(k: &Keyspace, candidates: &[NodeId], not: NodeId) -> Option<NodeId> {
	let mut load: HashMap<NodeId, u128> = candidates.iter().map(|n| (*n, 0)).collect();
	for r in &k.ranges {
		if let Some(l) = load.get_mut(&r.node) {
			*l += width(r);
		}
	}
	candidates
		.iter()
		.copied()
		.filter(|n| *n != not)
		.min_by_key(|n| (load[n], *n))
}

fn random_seed() -> u64 {
	let mut b = [0u8; 4];
	getrandom::fill(&mut b).expect("the operating system has randomness");
	u32::from_le_bytes(b) as u64
}

/// Expands `op` against the catalog `c`.
pub async fn expand(app: &Arc<App>, c: &Catalog, op: &Op) -> Result<Vec<Step>, OpError> {
	let home = c
		.home()
		.map(|n| n.id)
		.ok_or_else(|| OpError::refused(Kind::CatalogInvalid, "the catalog has no home node"))?;
	Ok(match op {
		Op::NodeAdd(spec) => {
			let hist = node_history(app).await?;
			let id = match new_node(c, spec, &hist)? {
				Some(again) => again.0,
				None => next_node_id(c, hist.high),
			};
			node_add(app, c, spec, id).await?
		}
		Op::NodeDrain { node, to } => {
			let node = node.resolve(c)?;
			let mut targets: Vec<NodeId> = if to.is_empty() {
				active(c)
			} else {
				to.iter().map(|t| t.resolve(c)).collect::<Result<_, _>>()?
			};
			targets.retain(|n| *n != node);
			if targets.is_empty() {
				return Err(OpError::refused(
					Kind::NoTargetNode,
					format!("there is no other active node to drain {node} to"),
				));
			}
			let mut steps = vec![Step::Catalog(Change::NodeState {
				node,
				state: NodeState::Draining,
			})];
			steps.extend(drain_moves(c, node, &targets)?);
			steps
		}
		Op::NodeRemove { node } => {
			let node = node.resolve(c)?;
			if node == home {
				return Err(OpError::refused(
					Kind::HomeNode,
					"the home node holds the catalog and cannot be removed",
				));
			}
			for k in c.keyspaces.values() {
				if k.ranges.iter().any(|r| r.node == node) || k.pins.values().any(|n| *n == node) {
					return Err(OpError::refused(
						Kind::NodeNotEmpty,
						format!(
							"{node} still owns rows of keyspace {}; drain it first",
							k.name
						),
					));
				}
			}
			vec![Step::Catalog(Change::NodeState {
				node,
				state: NodeState::Removed,
			})]
		}
		Op::KeyspaceCreate {
			name,
			key_type,
			seed,
			ranges,
			nodes,
			second_key_type,
		} => {
			let second = match second_key_type {
				None => None,
				Some(t) => Some(KeyType::from_sql_name(t).ok_or_else(|| {
					OpError::refused(
						Kind::BadKeyType,
						format!(
							"second key type {t}: one of {}",
							KeyType::ALL.map(|k| k.sql_name()).join(", ")
						),
					)
				})?),
			};
			let kt = KeyType::from_sql_name(key_type).ok_or_else(|| {
				OpError::refused(
					Kind::BadKeyType,
					format!(
						"key type {key_type}: one of {}",
						KeyType::ALL.map(|k| k.sql_name()).join(", ")
					),
				)
			})?;
			let owners: Vec<NodeId> = if nodes.is_empty() {
				active(c)
			} else {
				nodes
					.iter()
					.map(|n| n.resolve(c))
					.collect::<Result<_, _>>()?
			};
			if owners.is_empty() {
				return Err(OpError::refused(
					Kind::NoTargetNode,
					"no active node to own the ranges",
				));
			}
			let n = ranges.unwrap_or(owners.len()).max(1);
			vec![Step::Catalog(Change::Keyspace {
				name: name.clone(),
				key_type: kt,
				seed: seed.unwrap_or_else(random_seed),
				ranges: Keyspace::even_ranges(n, &owners),
				second,
			})]
		}
		Op::TableDistribute {
			table,
			column,
			keyspace,
			heap,
			chunks,
			expected_bytes,
			second,
		} => {
			if matches!(
				c.relations.get(table),
				Some(RelationKind::Sharded { .. } | RelationKind::Reference)
			) {
				return Err(OpError::refused(
					Kind::AlreadyDistributed,
					format!("{table} is already distributed; it must be global to be distributed"),
				));
			}
			let k = ks(c, keyspace)?;
			// A second key (Phase 5): only in a keyspace that has one, always with one there,
			// and only in chunk tables (a heap's fence, move filter and cleanup name one column).
			match (k.second, second) {
				(None, Some(s)) => {
					return Err(OpError::refused(
						Kind::BadRequest,
						format!(
							"keyspace {keyspace} has one key; distribute {table} by {column} alone, or into a keyspace made with second_key_type to spread it by {s} too"
						),
					));
				}
				(Some(t), None) => {
					return Err(OpError::refused(
						Kind::BadRequest,
						format!(
							"keyspace {keyspace} places rows by two columns: name the second, a {} column of {table} (\"by\": [\"{column}\", \"<column>\"])",
							t.sql_name()
						),
					));
				}
				(Some(_), Some(_)) if *heap => {
					return Err(OpError::refused(
						Kind::BadRequest,
						"a table with a second key is stored as chunk tables: distribute it without heap",
					));
				}
				_ => {}
			}
			let mut h = connect_node(app, c, home).await?;
			schema::check_movable(&mut h, table, Some((column, k)), c).await?;
			if let (Some(t), Some(s)) = (k.second, second) {
				schema::check_second_key(&mut h, table, column, s, t).await?;
			}
			let change = Change::Relation {
				name: table.clone(),
				kind: RelationKind::Sharded {
					keyspace: keyspace.clone(),
					key_column: column.clone(),
				},
			};
			let targets: Vec<NodeId> = c
				.nodes_of(keyspace)
				.into_iter()
				.filter(|n| *n != home)
				.collect();
			// Chunk tables: the keyspace's chunks first, if it has none; then
			// the heap on the home node is chunked online and the other nodes' chunks go to them.
			if !*heap {
				let mut steps = Vec::new();
				let have = !k.chunks.is_empty();
				let layout = if have {
					k.chunks.clone()
				} else {
					let count = chunks.unwrap_or_else(|| chunk::chunk_count_for(*expected_bytes));
					chunk::chunks_for(count, k).map_err(|e| OpError::refused(Kind::BadBound, e))?
				};
				if let Some(m) = chunk::name_refusal(&table.table, &layout) {
					return Err(OpError::refused(Kind::BadRequest, m));
				}
				if !k.pins.is_empty() {
					return Err(OpError::refused(
						Kind::BadRequest,
						format!(
							"keyspace {keyspace} has pinned values, and a chunked keyspace cannot: distribute with heap = true, or unpin them"
						),
					));
				}
				if !have {
					steps.push(Step::Catalog(Change::Chunks {
						keyspace: keyspace.clone(),
						chunks: layout,
					}));
				}
				steps.push(Step::Transfer(TransferSpec {
					source: home,
					targets,
					tables: vec![table.clone()],
					change: Change::Many(vec![
						change,
						Change::Chunked {
							name: table.clone(),
							chunked: true,
						},
						Change::SecondKey {
							name: table.clone(),
							column: second.clone(),
						},
					]),
				}));
				return Ok(steps);
			}
			if targets.is_empty() {
				vec![
					Step::Catalog(change),
					Step::Fences {
						keyspace: keyspace.clone(),
					},
				]
			} else {
				vec![Step::Transfer(TransferSpec {
					source: home,
					targets,
					tables: vec![table.clone()],
					change,
				})]
			}
		}
		Op::TableReference { table } => {
			if c.relations
				.get(table)
				.is_some_and(|k| *k != RelationKind::Global)
			{
				return Err(OpError::refused(
					Kind::NotGlobal,
					format!("{table} is not a global table"),
				));
			}
			let mut h = connect_node(app, c, home).await?;
			schema::check_movable(&mut h, table, None, c).await?;
			let change = Change::Relation {
				name: table.clone(),
				kind: RelationKind::Reference,
			};
			let targets: Vec<NodeId> = c
				.nodes
				.values()
				.filter(|n| !n.home && n.state != NodeState::Removed)
				.map(|n| n.id)
				.collect();
			if targets.is_empty() {
				vec![Step::Catalog(change)]
			} else {
				vec![Step::Transfer(TransferSpec {
					source: home,
					targets,
					tables: vec![table.clone()],
					change,
				})]
			}
		}
		Op::TableGlobal { table } => table_global(c, table, home)?,
		Op::TableAuto { .. } => super::auto::plan(app, c, home, op).await?.steps,
		Op::ChunkSplit {
			keyspace,
			chunk: number,
		} => {
			let k = ks(c, keyspace)?;
			let Some(old) = k.chunks.iter().find(|x| x.number == *number).copied() else {
				return Err(OpError::refused(
					Kind::NoSuchRange,
					format!("keyspace {keyspace} has no chunk {number}"),
				));
			};
			let next = k.chunks.iter().map(|x| x.number).max().unwrap_or(0) + 1;
			let Some((lo, hi)) = chunk::split(old, next) else {
				return Err(OpError::refused(
					Kind::BadBound,
					format!("chunk {number} of {keyspace} is one hash value and cannot split"),
				));
			};
			let halves = [
				crate::catalog::Chunk { number: next, ..lo },
				crate::catalog::Chunk {
					number: next + 1,
					..hi
				},
			];
			let mut layout: Vec<crate::catalog::Chunk> = k
				.chunks
				.iter()
				.filter(|x| x.number != *number)
				.copied()
				.collect();
			layout.extend(halves);
			layout.sort_by_key(|x| x.lo);
			let tables: Vec<RelationName> = tables_of(c, keyspace)
				.into_iter()
				.filter(|t| c.chunked.contains(t))
				.collect();
			if tables.is_empty() {
				return Err(OpError::refused(
					Kind::NoSuchTable,
					format!("keyspace {keyspace} has no chunked table"),
				));
			}
			for t in &tables {
				if let Some(m) = chunk::name_refusal(&t.table, &layout) {
					return Err(OpError::refused(Kind::BadRequest, m));
				}
			}
			vec![Step::Transfer(TransferSpec {
				source: k.owner_of_hash(old.lo),
				targets: Vec::new(),
				tables,
				change: Change::Chunks {
					keyspace: keyspace.clone(),
					chunks: layout,
				},
			})]
		}
		Op::RangeSplit {
			keyspace,
			range,
			at,
			to,
		} => {
			let k = ks(c, keyspace)?;
			let r = *k.ranges.iter().find(|r| r.lo == *range).ok_or_else(|| {
				OpError::refused(
					Kind::NoSuchRange,
					format!("keyspace {keyspace} has no range starting at {range}"),
				)
			})?;
			if r.lo == r.hi {
				return Err(OpError::refused(
					Kind::BadBound,
					"a range of one value cannot be split",
				));
			}
			let at = at.unwrap_or((r.lo as i128 + (r.hi as i128 - r.lo as i128) / 2 + 1) as i64);
			// A chunked keyspace is cut between chunks only.
			let at = if k.chunks.is_empty() || at <= r.lo || at > r.hi {
				at
			} else {
				snap_to_chunk(k, r.lo, r.hi, at).ok_or_else(|| {
					OpError::refused(
						Kind::BadBound,
						format!(
							"the range [{}, {}] is one chunk; a chunk splits in place, not by a range split",
							r.lo, r.hi
						),
					)
				})?
			};
			if at <= r.lo || at > r.hi {
				return Err(OpError::refused(
					Kind::BadBound,
					format!(
						"{at} is not inside the range [{}, {}] (the upper half starts at it)",
						r.lo, r.hi
					),
				));
			}
			let target = match to {
				Some(t) => Some(t.resolve(c)?),
				None => least_loaded(k, &active(c), r.node),
			};
			let mut steps = vec![Step::Catalog(Change::Split {
				keyspace: keyspace.clone(),
				lo: r.lo,
				at,
			})];
			if let Some(t) = target.filter(|t| *t != r.node) {
				steps.push(Step::Transfer(TransferSpec {
					source: r.node,
					targets: vec![t],
					tables: tables_of(c, keyspace),
					change: Change::RangeOwner {
						keyspace: keyspace.clone(),
						lo: at,
						hi: r.hi,
						to: t,
					},
				}));
			}
			steps
		}
		Op::RangeMerge { keyspace, a, b } => {
			let k = ks(c, keyspace)?;
			let (a, b) = if a < b { (*a, *b) } else { (*b, *a) };
			let ra = *k.ranges.iter().find(|r| r.lo == a).ok_or_else(|| {
				OpError::refused(
					Kind::NoSuchRange,
					format!("keyspace {keyspace} has no range starting at {a}"),
				)
			})?;
			let rb = *k.ranges.iter().find(|r| r.lo == b).ok_or_else(|| {
				OpError::refused(
					Kind::NoSuchRange,
					format!("keyspace {keyspace} has no range starting at {b}"),
				)
			})?;
			if ra.hi.checked_add(1) != Some(rb.lo) {
				return Err(OpError::refused(
					Kind::NotAdjacent,
					format!("ranges {a} and {b} are not adjacent"),
				));
			}
			let mut steps = Vec::new();
			if ra.node != rb.node {
				steps.push(Step::Transfer(TransferSpec {
					source: rb.node,
					targets: vec![ra.node],
					tables: tables_of(c, keyspace),
					change: Change::RangeOwner {
						keyspace: keyspace.clone(),
						lo: rb.lo,
						hi: rb.hi,
						to: ra.node,
					},
				}));
			}
			steps.push(Step::Catalog(Change::Merge {
				keyspace: keyspace.clone(),
				a,
				b,
			}));
			steps
		}
		Op::RangeMove {
			keyspace,
			range,
			to,
		} => {
			let k = ks(c, keyspace)?;
			let r = *k.ranges.iter().find(|r| r.lo == *range).ok_or_else(|| {
				OpError::refused(
					Kind::NoSuchRange,
					format!("keyspace {keyspace} has no range starting at {range}"),
				)
			})?;
			let to = to.resolve(c)?;
			if to == r.node {
				return Err(OpError::refused(
					Kind::AlreadyDone,
					format!("{to} already owns that range"),
				));
			}
			vec![Step::Transfer(TransferSpec {
				source: r.node,
				targets: vec![to],
				tables: tables_of(c, keyspace),
				change: Change::RangeOwner {
					keyspace: keyspace.clone(),
					lo: r.lo,
					hi: r.hi,
					to,
				},
			})]
		}
		Op::TenantPin {
			keyspace,
			value,
			node,
		} => {
			let k = ks(c, keyspace)?;
			let owner = c
				.owner(keyspace, value)
				.map_err(|e| OpError::refused(Kind::BadKey, e.0))?;
			let mut steps = Vec::new();
			if !k.pins.contains_key(value) {
				steps.push(Step::Catalog(Change::Pin {
					keyspace: keyspace.clone(),
					value: value.clone(),
					node: owner,
				}));
				steps.push(Step::Fences {
					keyspace: keyspace.clone(),
				});
			}
			if let Some(n) = node {
				let n = n.resolve(c)?;
				if n != owner {
					steps.push(Step::Transfer(TransferSpec {
						source: owner,
						targets: vec![n],
						tables: tables_of(c, keyspace),
						change: Change::PinOwner {
							keyspace: keyspace.clone(),
							value: value.clone(),
							to: n,
						},
					}));
				}
			}
			if steps.is_empty() {
				return Err(OpError::refused(
					Kind::AlreadyDone,
					format!("{value} is already pinned there"),
				));
			}
			steps
		}
		Op::Rebalance { keyspace } => {
			let members = destinations(c);
			let only_from = joining_sources(app, c).await?;
			let mut names: Vec<&String> = c.keyspaces.keys().collect();
			names.sort();
			let mut steps = Vec::new();
			for name in names {
				if keyspace.as_ref().is_some_and(|k| k != name) {
					continue;
				}
				let (splits, ranges) = rebalance_from(&c.keyspaces[name], &members, &only_from);
				steps.extend(moves_to(c, name, &splits, &ranges)?);
			}
			steps
		}
		Op::Scale { add, remove } => scale(app, c, add, *remove, home).await?,
		Op::Verify { keyspace } => vec![Step::Verify {
			keyspace: keyspace.clone(),
		}],
		Op::Cleanup { node } => vec![Step::Cleanup {
			node: node.as_ref().map(|n| n.resolve(c)).transpose()?,
		}],
		Op::NodeAttach { spec, standby_of } => {
			let standby_of = standby_of.resolve(c)?;
			let hist = node_history(app).await?;
			let id = new_node(c, spec, &hist)?.unwrap_or(NodeId(next_node_id(c, hist.high)));
			super::attach::precheck(app, c, spec, standby_of, id).await?;
			vec![Step::NodeAttach {
				id,
				spec: spec.clone(),
				standby_of,
			}]
		}
		Op::NodeFailover { node, spec, fenced } => {
			let node = node.resolve(c)?;
			super::failover::precheck(app, c, node, spec).await?;
			vec![Step::NodeFailover {
				node,
				spec: spec.clone(),
				fenced: *fenced,
			}]
		}
		Op::NodeReaddress { node, spec, epoch } => {
			let node = node.resolve(c)?;
			super::readdress::precheck(app, c, node, spec, *epoch).await?;
			vec![Step::NodeReaddress {
				node,
				spec: spec.clone(),
				epoch: *epoch,
			}]
		}
		Op::RestorePoint { name } => {
			let name = name
				.clone()
				.unwrap_or_else(super::restore_point::default_name);
			super::restore_point::check_name(&name)?;
			vec![Step::RestorePoint { name }]
		}
		Op::KeyspaceDrop { name } => {
			ks(c, name)?;
			let change = Change::DropKeyspace { name: name.clone() };
			// Refused now, naming the tables, rather than when the job reaches it.
			change.apply(&mut c.clone())?;
			vec![Step::Catalog(change)]
		}
		Op::Dissolve => {
			only_home(c, home)?;
			// Checked before anything changes: every distributed table fenced, every row where the
			// catalog says. Then the fences come off and the catalog forgets its shape.
			vec![Step::Verify { keyspace: None }, Step::Dissolve]
		}
	})
}

/// `dissolve`'s condition: the home is the cluster's only node, so every row is already on it.
pub fn only_home(c: &Catalog, home: NodeId) -> Result<(), OpError> {
	let mut others: Vec<&str> = c
		.nodes
		.values()
		.filter(|n| n.id != home && n.state != NodeState::Removed)
		.map(|n| n.name.as_str())
		.collect();
	if others.is_empty() {
		return Ok(());
	}
	others.sort();
	Err(OpError::refused(
		Kind::NotSingleNode,
		format!(
			"the cluster still has {} besides the home node ({}); drain and remove {} first, so every row is on the home node",
			if others.len() == 1 { "a node" } else { "nodes" },
			others.join(", "),
			if others.len() == 1 { "it" } else { "them" }
		),
	))
}

/// The cluster's node history (`lepis.node_history`): the highest id a node has had, the names
/// nodes had while active, and the names an unfinished job is adding a node under. Nothing for a
/// catalog its jobs schema has not reached yet.
pub struct NodeHistory {
	pub high: i32,
	pub retired: Vec<String>,
	pub busy: Vec<String>,
}

pub async fn node_history(app: &App) -> Result<NodeHistory, OpError> {
	let mut h = Pg::connect(app, &Target::home(app)).await?;
	let r = async {
		let busy = h
			.query(
				"select distinct s.args->'spec'->>'name' from lepis.job_step s join lepis.job j on j.id = s.job_id \
				where j.state in ('pending', 'running', 'cancelling') and s.kind in ('node.insert', 'node.attach')",
				&[],
			)
			.await?
			.into_iter()
			.filter_map(|r| r.first().cloned().flatten())
			.collect();
		if h.value(
			"select (to_regclass('lepis.node_history') is not null)::text",
			&[],
		)
		.await?
		.as_deref()
			!= Some("true")
		{
			return Ok(NodeHistory {
				high: 0,
				retired: Vec::new(),
				busy,
			});
		}
		let high = h
			.value(
				"select coalesce(max(id), 0)::text from lepis.node_history",
				&[],
			)
			.await?
			.and_then(|v| v.parse().ok())
			.unwrap_or(0);
		let retired = h
			.query(
				"select distinct name from lepis.node_history where active_at is not null order by 1",
				&[],
			)
			.await?
			.into_iter()
			.filter_map(|r| r.first().cloned().flatten())
			.collect();
		Ok(NodeHistory {
			high,
			retired,
			busy,
		})
	}
	.await;
	h.close().await;
	r
}

/// A new node's id: above every id a node of the cluster has had (`high`, from the history), never
/// the highest of the nodes left, so a removed node's id is never given again. A proposal: the
/// insert takes it in its own transaction (`steps::write_node`).
pub fn next_node_id(c: &Catalog, high: i32) -> i32 {
	c.nodes.keys().map(|n| n.0).max().unwrap_or(0).max(high) + 1
}

/// The node `spec` names. `Some(id)`: a node of that name at that address that never got as far as
/// active, whose add or attach failed or was cancelled (no job still writing it), so this is that
/// add run again: its id again. `None`: a new node. Refused when another node has the name (one
/// still being added, or the same name at another address, included), or a node had it while
/// active (`retired`): a change stream keys a node's log and records by its name, so a name is
/// never used for a second node.
pub fn new_node(
	c: &Catalog,
	spec: &NodeSpec,
	hist: &NodeHistory,
) -> Result<Option<NodeId>, OpError> {
	let name = &spec.name;
	let once = hist.retired.iter().any(|r| r == name);
	let taken = |why: String| Err(OpError::refused(Kind::NodeNameTaken, why));
	if hist.busy.contains(name) {
		return taken(format!(
			"{name} is being added by a job not finished; wait for it, or cancel it"
		));
	}
	match c.nodes.values().find(|n| &n.name == name) {
		Some(n) if !once && matches!(n.state, NodeState::Joining | NodeState::Removed) => {
			if (n.host.as_str(), n.port, n.dbname.as_str())
				!= (spec.host.as_str(), spec.port, spec.dbname.as_str())
			{
				return taken(format!(
					"a node named {name} ({}) was being added at {}:{}/{}; only that add run again may use the name",
					n.id, n.host, n.port, n.dbname
				));
			}
			Ok(Some(n.id))
		}
		Some(n) if n.state != NodeState::Removed => taken(format!(
			"a node named {name} is already in the cluster ({})",
			n.id
		)),
		_ if once => Err(OpError::refused(
			Kind::NodeNameRetired,
			format!(
				"a node of this cluster was named {name} before; a name is never given to a second node (a change stream keeps each node's changes under its name), so choose another"
			),
		)),
		_ => Ok(None),
	}
}

async fn node_add(
	app: &Arc<App>,
	c: &Catalog,
	spec: &NodeSpec,
	id: i32,
) -> Result<Vec<Step>, OpError> {
	if let Some(e) = super::steps::address_taken(c, spec, Some(NodeId(id))) {
		return Err(e);
	}
	// Refused now, with the setting to change, rather than when the job reaches it.
	let t = Target {
		label: spec.name.clone(),
		address: crate::config::NodeAddress {
			host: spec.host.clone(),
			port: spec.port,
			sslmode: spec.sslmode,
			ca_file: app.config.home().ca_file.clone(),
		},
		dbname: spec.dbname.clone(),
	};
	let mut pg = Pg::connect(app, &t).await?;
	check_node(&mut pg).await?;
	let home = c.home().map(|n| n.id).expect("home");
	let mut h = super::steps::connect_node(app, c, home).await?;
	super::steps::refuse_own_rows(&mut h, c, spec, &mut pg).await?;
	let id = NodeId(id);
	let mut steps = vec![
		Step::NodeCheck(spec.clone()),
		Step::NodeInsert {
			id,
			spec: spec.clone(),
		},
		Step::RolesSync { node: id },
	];
	let mut sharded: Vec<&RelationName> = c
		.relations
		.iter()
		.filter(|(_, k)| matches!(k, RelationKind::Sharded { .. }))
		.map(|(r, _)| r)
		.collect();
	sharded.sort();
	for r in sharded {
		steps.push(Step::TableCreate {
			node: id,
			table: r.clone(),
		});
	}
	let mut reference: Vec<RelationName> = c
		.relations
		.iter()
		.filter(|(_, k)| **k == RelationKind::Reference)
		.map(|(r, _)| r.clone())
		.collect();
	reference.sort();
	steps.push(serves(c, id, reference));
	Ok(steps)
}

/// The last step of adding a server: one switch for all tables that every server has, and it
/// serves from it on. A write between the end of the copy and that moment would reach every server
/// but this one.
fn serves(c: &Catalog, id: NodeId, reference: Vec<RelationName>) -> Step {
	let change = Change::NodeState {
		node: id,
		state: NodeState::Active,
	};
	if reference.is_empty() {
		return Step::Catalog(change);
	}
	Step::Transfer(TransferSpec {
		source: c.home().map(|n| n.id).expect("home"),
		targets: vec![id],
		tables: reference,
		change,
	})
}

/// `layout` as `step` leaves it, for what is planned or calculated after it. A server that the
/// plan itself adds is in no catalog yet.
fn step_into(layout: &mut Catalog, step: &Step) -> Result<(), OpError> {
	match step {
		Step::NodeInsert { id, spec } => {
			layout.nodes.insert(*id, joining(*id, spec));
		}
		Step::Transfer(t) => t.change.apply(layout)?,
		Step::Catalog(change) => change.apply(layout)?,
		_ => {}
	}
	Ok(())
}

/// A server that a plan adds, as it is before it serves.
fn joining(id: NodeId, spec: &NodeSpec) -> crate::catalog::Node {
	crate::catalog::Node {
		id,
		name: spec.name.clone(),
		host: spec.host.clone(),
		port: spec.port,
		dbname: spec.dbname.clone(),
		sslmode: spec.sslmode,
		home: false,
		state: NodeState::Joining,
		server_version_num: None,
		pod: None,
	}
}

/// Every range and pin of `node`, moved to the least loaded of `targets`.
fn drain_moves(c: &Catalog, node: NodeId, targets: &[NodeId]) -> Result<Vec<Step>, OpError> {
	let mut steps = Vec::new();
	let mut names: Vec<&String> = c.keyspaces.keys().collect();
	names.sort();
	for name in names {
		let k = &c.keyspaces[name];
		// Only what leaves `node` moves, each range to the least loaded target: a drain is not
		// a rebalance of everyone else.
		let mut load: BTreeMap<NodeId, u128> = targets.iter().map(|n| (*n, 0)).collect();
		for r in &k.ranges {
			if let Some(l) = load.get_mut(&r.node) {
				*l += width(r);
			}
		}
		let mut final_ranges = k.ranges.clone();
		for r in final_ranges.iter_mut().filter(|r| r.node == node) {
			let (&t, _) = load
				.iter()
				.min_by_key(|(n, l)| (**l, **n))
				.expect("targets");
			r.node = t;
			*load.get_mut(&t).expect("target") += width(r);
		}
		steps.extend(moves_to(c, name, &[], &final_ranges)?);
		let mut pins: Vec<(&String, &NodeId)> =
			k.pins.iter().filter(|(_, n)| **n == node).collect();
		pins.sort();
		for (value, _) in pins {
			let h = k
				.key_type
				.hash_text_value(value, k.seed)
				.map_err(|e| OpError::refused(Kind::BadKey, e.to_string()))?;
			let to = final_ranges
				.iter()
				.find(|r| r.lo <= h && h <= r.hi)
				.map_or(targets[0], |r| r.node);
			steps.push(Step::Transfer(TransferSpec {
				source: node,
				targets: vec![to],
				tables: tables_of(c, name),
				change: Change::PinOwner {
					keyspace: name.clone(),
					value: value.clone(),
					to,
				},
			}));
		}
	}
	Ok(steps)
}

fn table_global(c: &Catalog, table: &RelationName, home: NodeId) -> Result<Vec<Step>, OpError> {
	let change = Step::Catalog(Change::Relation {
		name: table.clone(),
		kind: RelationKind::Global,
	});
	match c.relations.get(table) {
		Some(RelationKind::Reference) => {
			let mut steps = vec![change];
			for n in c
				.nodes
				.values()
				.filter(|n| !n.home && n.state != NodeState::Removed)
			{
				steps.push(Step::TableDrop {
					node: n.id,
					table: table.clone(),
				});
			}
			Ok(steps)
		}
		Some(RelationKind::Sharded { keyspace, .. }) => {
			let others: Vec<RelationName> = tables_of(c, keyspace)
				.into_iter()
				.filter(|t| t != table)
				.collect();
			if !others.is_empty() {
				return Err(OpError::refused(
					Kind::TableNotShardable,
					format!(
						"{table} shares keyspace {keyspace} with {}; its rows cannot go home alone",
						others
							.iter()
							.map(|t| t.to_string())
							.collect::<Vec<_>>()
							.join(", ")
					),
				));
			}
			let k = ks(c, keyspace)?;
			let all_home: Vec<Range> = k
				.ranges
				.iter()
				.map(|r| Range { node: home, ..*r })
				.collect();
			let mut steps = moves_to(c, keyspace, &[], &all_home)?;
			let mut pins: Vec<&String> = k
				.pins
				.iter()
				.filter(|(_, n)| **n != home)
				.map(|(v, _)| v)
				.collect();
			pins.sort();
			for v in pins {
				steps.push(Step::Transfer(TransferSpec {
					source: k.pins[v],
					targets: vec![home],
					tables: vec![table.clone()],
					change: Change::PinOwner {
						keyspace: keyspace.clone(),
						value: v.clone(),
						to: home,
					},
				}));
			}
			// A chunked table's chunks are all home now: one heap again, and global.
			if c.chunked.contains(table) {
				steps.push(Step::Dechunk {
					table: table.clone(),
				});
			} else {
				steps.push(change);
			}
			Ok(steps)
		}
		_ => Err(OpError::refused(
			Kind::AlreadyDone,
			format!("{table} is already global"),
		)),
	}
}

async fn scale(
	app: &Arc<App>,
	c: &Catalog,
	add: &[NodeSpec],
	remove: usize,
	home: NodeId,
) -> Result<Vec<Step>, OpError> {
	if !add.is_empty() && remove > 0 {
		return Err(OpError::refused(
			Kind::BadRequest,
			"scale either adds nodes or removes them, not both at once",
		));
	}
	let mut steps = Vec::new();
	if !add.is_empty() {
		let hist = node_history(app).await?;
		let mut fresh = next_node_id(c, hist.high);
		let mut after = c.clone();
		for (i, spec) in add.iter().enumerate() {
			if add[..i].iter().any(|s| s.name == spec.name) {
				return Err(OpError::refused(
					Kind::NodeNameTaken,
					format!("{} is named twice", spec.name),
				));
			}
			let next = match new_node(c, spec, &hist)? {
				Some(again) => again.0,
				None => {
					fresh += 1;
					fresh - 1
				}
			};
			steps.extend(node_add(app, c, spec, next).await?);
			let mut node = joining(NodeId(next), spec);
			node.state = NodeState::Active;
			after.nodes.insert(node.id, node);
		}
		let members = active(&after);
		let mut names: Vec<&String> = c.keyspaces.keys().collect();
		names.sort();
		for name in names {
			let (splits, ranges) = rebalance(&c.keyspaces[name], &members);
			steps.extend(moves_to(c, name, &splits, &ranges)?);
		}
		return Ok(steps);
	}
	// Down: the emptiest data nodes are drained and removed.
	let mut load: Vec<(u128, NodeId)> = active(c)
		.into_iter()
		.filter(|n| *n != home)
		.map(|n| {
			let w: u128 = c
				.keyspaces
				.values()
				.flat_map(|k| k.ranges.iter())
				.filter(|r| r.node == n)
				.map(width)
				.sum();
			(w, n)
		})
		.collect();
	load.sort();
	if remove > load.len() {
		return Err(OpError::refused(
			Kind::NoTargetNode,
			format!(
				"only {} data nodes can be removed (the home node stays)",
				load.len()
			),
		));
	}
	let going: Vec<NodeId> = load.iter().take(remove).map(|(_, n)| *n).collect();
	let staying: Vec<NodeId> = active(c)
		.into_iter()
		.filter(|n| !going.contains(n))
		.collect();
	let mut layout = c.clone();
	for &n in &going {
		steps.push(Step::Catalog(Change::NodeState {
			node: n,
			state: NodeState::Draining,
		}));
		steps.extend(drain_moves(&layout, n, &staying)?);
		// Later drains plan against the layout this one leaves.
		for st in &steps {
			if let Step::Transfer(t) = st {
				let _ = t.change.apply(&mut layout);
			} else if let Step::Catalog(ch) = st {
				let _ = ch.apply(&mut layout);
			}
		}
	}
	for n in going {
		steps.push(Step::Catalog(Change::NodeState {
			node: n,
			state: NodeState::Removed,
		}));
	}
	Ok(steps)
}

/// The plan's numbers for the steps: per move, how many rows and bytes, the copy time at the
/// assumed rate, and the pause expected at its cutover.
pub async fn summarize(
	app: &Arc<App>,
	c: &Catalog,
	op: &Op,
	steps: &[Step],
	settings: Settings,
) -> Result<Value, OpError> {
	let mut moves = Vec::new();
	let (mut rows_total, mut bytes_total, mut seconds_total) = (0f64, 0f64, 0f64);
	let mut layout = c.clone();
	let mut warnings: Vec<String> = Vec::new();
	let mut sizes: HashMap<(NodeId, RelationName), (f64, f64)> = HashMap::new();
	for st in steps {
		match st {
			Step::Transfer(t) => {
				let mut after = layout.clone();
				step_into(&mut after, st)?;
				let mut rows = 0f64;
				let mut bytes = 0f64;
				let mut chunks_moving = 0usize;
				for rel in &t.tables {
					// A chunked table moves whole chunk tables: their own sizes, exactly.
					if let (Some(chunks), Some(RelationKind::Sharded { keyspace, .. })) =
						(layout.chunks_of(rel), layout.relations.get(rel))
					{
						let (kb, ka) = (&layout.keyspaces[keyspace], &after.keyspaces[keyspace]);
						let moving: Vec<String> = chunks
							.iter()
							.filter(|c| {
								kb.owner_of_hash(c.lo) == t.source
									&& t.targets.contains(&ka.owner_of_hash(c.lo))
							})
							.map(|c| qualified(&chunk::chunk_relation(rel, c.number)))
							.collect();
						chunks_moving += moving.len();
						if moving.is_empty() {
							continue;
						}
						let mut pg = connect_node(app, &layout, t.source).await?;
						let r = pg
							.query(
								"select coalesce(sum(pg_total_relation_size(k.oid)), 0), \
								coalesce(sum(greatest(k.reltuples, 0)), 0) \
								from unnest($1::text[]) x(name) join pg_class k on k.oid = to_regclass(x.name)",
								&[&format!(
									"{{{}}}",
									moving
										.iter()
										.map(|m| format!(
											"\"{}\"",
											m.replace('\\', "\\\\").replace('"', "\\\"")
										))
										.collect::<Vec<_>>()
										.join(",")
								)],
							)
							.await?;
						let row = r.first().cloned().unwrap_or_default();
						let num = |i: usize| {
							row.get(i)
								.cloned()
								.flatten()
								.and_then(|v| v.parse::<f64>().ok())
								.unwrap_or(0.0)
						};
						bytes += num(0);
						rows += num(1);
						continue;
					}
					let key = (t.source, rel.clone());
					if !sizes.contains_key(&key) {
						let mut pg = connect_node(app, &layout, t.source).await?;
						let r = pg
							.query(
								"select coalesce(pg_total_relation_size(to_regclass($1)), 0), \
								coalesce((select reltuples from pg_class where oid = to_regclass($1)), 0)",
								&[&qualified(rel)],
							)
							.await?;
						let row = r.first().cloned().unwrap_or_default();
						let num = |i: usize| {
							row.get(i)
								.cloned()
								.flatten()
								.and_then(|v| v.parse::<f64>().ok())
								.unwrap_or(0.0)
						};
						let mut tuples = num(1);
						if tuples <= 0.0 && num(0) > 0.0 && num(0) < 1e9 {
							// Never analyzed (-1): count it, when that is cheap.
							tuples = pg
								.value(&format!("select count(*) from {}", qualified(rel)), &[])
								.await?
								.and_then(|v| v.parse().ok())
								.unwrap_or(0.0);
						}
						sizes.insert(key.clone(), (tuples.max(0.0), num(0)));
					}
					let (r, b) = sizes[&key];
					let share = share_moving(&layout, &after, rel, t.source, &t.targets);
					let pinned = match (&t.change, layout.relations.get(rel)) {
						(
							Change::PinOwner { value, .. },
							Some(RelationKind::Sharded { key_column, .. }),
						) => {
							let mut pg = connect_node(app, &layout, t.source).await?;
							pg.value(
								&format!(
									"select count(*) from {} where {} = $1",
									qualified(rel),
									crate::catalog::quote_ident(key_column)
								),
								&[value],
							)
							.await?
							.and_then(|v| v.parse::<f64>().ok())
						}
						_ => None,
					};
					let moving = pinned.unwrap_or(r * share);
					rows += moving;
					bytes += if r > 0.0 { b * moving / r } else { b * share };
				}
				let seconds = bytes / (settings.copy_mb_per_s as f64 * 1e6) + 1.0;
				rows_total += rows;
				bytes_total += bytes;
				seconds_total += seconds;
				moves.push(json!({
					"source": t.source.0,
					"targets": t.targets.iter().map(|n| n.0).collect::<Vec<_>>(),
					"tables": t.tables.iter().map(|r| r.to_string()).collect::<Vec<_>>(),
					"change": t.change.to_json(),
					"estimated_rows": rows.round() as u64,
					"estimated_bytes": bytes.round() as u64,
					"chunks_moving": chunks_moving,
					"estimated_copy_seconds": (seconds * 10.0).round() / 10.0,
					"expected_pause_ms": expected_pause_ms(t.tables.len()),
				}));
				layout = after;
			}
			// Only numbers hang on it here: what can't be done, the step itself says.
			_ => drop(step_into(&mut layout, st)),
		}
	}
	if let Op::TenantPin { .. } = op
		&& !moves.is_empty()
	{
		warnings.push("a keyspace with pins routes binary-format keys only in text format (bind the key as text)".into());
	}
	Ok(json!({
		"op": op.name(),
		"steps": steps.iter().map(|s| json!({"kind": s.kind(), "args": s.args()})).collect::<Vec<_>>(),
		"moves": moves,
		"cutovers": moves.len(),
		"estimated_rows": rows_total.round() as u64,
		"estimated_bytes": bytes_total.round() as u64,
		"estimated_copy_seconds": (seconds_total * 10.0).round() / 10.0,
		"expected_pause_ms": moves.iter().filter_map(|m| m["expected_pause_ms"].as_u64()).max().unwrap_or(0),
		"max_write_pause_ms": settings.max_write_pause.as_millis() as u64,
		"assumptions": format!(
			"sizes from the source's statistics scaled by the share of the hash space that moves; copy at {} MB/s (chosen); pause estimated, and never above max_write_pause_ms: a cutover that would exceed it is postponed and retried",
			settings.copy_mb_per_s
		),
		"warnings": warnings,
	}))
}

/// An estimate, not a measurement: a lock, a marker round trip, one ALTER per table, a catalog
/// write and the routers' acks.
fn expected_pause_ms(tables: usize) -> u64 {
	50 + 15 * tables as u64
}

/// The fraction of the source's rows of `rel` that move to the targets.
fn share_moving(
	before: &Catalog,
	after: &Catalog,
	rel: &RelationName,
	source: NodeId,
	targets: &[NodeId],
) -> f64 {
	let held = |c: &Catalog, n: NodeId| -> Option<u128> {
		match c.relations.get(rel) {
			Some(RelationKind::Sharded { keyspace, .. }) => c
				.keyspaces
				.get(keyspace)
				.map(|k| k.ranges.iter().filter(|r| r.node == n).map(width).sum()),
			_ => None,
		}
	};
	match (held(before, source), held(after, source)) {
		(Some(b), Some(a)) if b > 0 => (b.saturating_sub(a)) as f64 / b as f64,
		(None, Some(a)) => {
			// Distributed from the home node: the share the home no longer owns.
			let total: f64 = 2f64.powi(64);
			1.0 - a as f64 / total
		}
		(None, None) if targets.is_empty() => 0.0,
		_ => 1.0,
	}
}

/// How much more room a node must have than what it will hold, for what a copy writes besides
/// its rows (its WAL, an index built, a table's bloat) and to stay clear of a full disk.
pub const ROOM_MARGIN: f64 = 1.2;

/// What one node's disk holds, as the node itself says.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Room {
	/// Its disk, `lepis.disk_limit_mb` (whoever runs the node sets it; the Cloud does). None: not
	/// said, so not checked.
	pub limit_bytes: Option<f64>,
	/// Its databases.
	pub used_bytes: f64,
	/// Its WAL now (`pg_ls_waldir`), or `max_wal_size` when that cannot be read.
	pub wal_bytes: f64,
}

/// Whether `incoming` fits on a node with `room`: what it will hold, with `ROOM_MARGIN`, within its
/// disk. None when its disk is not known.
pub fn fits(room: &Room, incoming: f64) -> Option<bool> {
	room.limit_bytes
		.map(|limit| (room.used_bytes + room.wal_bytes + incoming) * ROOM_MARGIN <= limit)
}

/// Bytes in the unit a person reads them in.
pub fn human_bytes(bytes: f64) -> String {
	let units = ["B", "KB", "MB", "GB", "TB"];
	let (mut v, mut u) = (bytes.max(0.0), 0);
	while v >= 1024.0 && u < units.len() - 1 {
		v /= 1024.0;
		u += 1;
	}
	if v >= 10.0 || u == 0 {
		format!("{} {}", v.round(), units[u])
	} else {
		format!("{v:.1} {}", units[u])
	}
}

/// What a node's disk holds, read on the node.
async fn read_room(app: &Arc<App>, c: &Catalog, n: NodeId) -> Result<Room, OpError> {
	let mut pg = connect_node(app, c, n).await?;
	let r = pg
		.query(
			"select current_setting('lepis.disk_limit_mb', true), \
			(select coalesce(sum(pg_database_size(d.oid)), 0) from pg_database d \
			where d.datallowconn and has_database_privilege(d.oid, 'connect'))::text, \
			pg_size_bytes(current_setting('max_wal_size'))::text",
			&[],
		)
		.await?;
	let row = r.first().cloned().unwrap_or_default();
	let num = |i: usize| -> Option<f64> {
		row.get(i)
			.cloned()
			.flatten()
			.and_then(|v| v.trim().parse::<f64>().ok())
	};
	let wal = match pg
		.value(
			"select coalesce(sum(size), 0)::text from pg_ls_waldir()",
			&[],
		)
		.await
	{
		Ok(v) => v.and_then(|v| v.parse::<f64>().ok()),
		// Without pg_monitor: the most WAL it keeps between checkpoints.
		Err(_) => None,
	};
	Ok(Room {
		limit_bytes: num(0).filter(|mb| *mb > 0.0).map(|mb| mb * 1024.0 * 1024.0),
		used_bytes: num(1).unwrap_or(0.0),
		wal_bytes: wal.or(num(2)).unwrap_or(0.0),
	})
}

/// Whether every node a plan moves rows onto has room for them (Joel, 2026-12-15: a node is not
/// drained, and so not removed, onto nodes that cannot hold its data). What arrives on each is the
/// plan's own estimate (`summarize`), split evenly over a move's targets; a joining node that is a
/// physical standby of the move's source already holds those rows and takes nothing more. Each
/// destination's disk is read on it (`read_room`). A plan that does not fit is refused with the
/// node and the numbers, and nothing runs (the refusal is logged, `engine::record_refusal`); a
/// destination whose disk is not said is not checked, and the plan's warnings say so. Returns each
/// destination's numbers, for the plan.
async fn room_check(
	app: &Arc<App>,
	c: &Catalog,
	steps: &[Step],
	summary: &mut Value,
) -> Result<Value, OpError> {
	// A node the plan itself adds (`node.add`, a scale up) is not in the catalog yet: it is read
	// at the address the plan gives it.
	let mut layout = c.clone();
	for st in steps {
		if let Step::NodeInsert { id, spec } = st {
			layout.nodes.insert(*id, joining(*id, spec));
		}
	}
	let c = &layout;
	let mut incoming: BTreeMap<NodeId, f64> = BTreeMap::new();
	let standbys = if c.nodes.values().any(|n| n.state == NodeState::Joining) {
		joining_sources(app, c).await?
	} else {
		BTreeMap::new()
	};
	for m in summary["moves"].as_array().cloned().unwrap_or_default() {
		let source = NodeId(m["source"].as_i64().unwrap_or(0) as i32);
		let targets: Vec<NodeId> = m["targets"]
			.as_array()
			.map(|a| {
				a.iter()
					.filter_map(Value::as_i64)
					.map(|t| NodeId(t as i32))
					.collect()
			})
			.unwrap_or_default();
		let bytes = m["estimated_bytes"].as_f64().unwrap_or(0.0);
		if targets.is_empty() || bytes <= 0.0 {
			continue;
		}
		for t in &targets {
			if standbys.get(t) == Some(&source) {
				continue;
			}
			*incoming.entry(*t).or_default() += bytes / targets.len() as f64;
		}
	}
	// The nodes this plan drains: what the refusal says stays.
	let draining: Vec<String> = steps
		.iter()
		.filter_map(|s| match s {
			Step::Catalog(Change::NodeState {
				node,
				state: NodeState::Draining,
			}) => Some(
				c.nodes
					.get(node)
					.map_or(node.to_string(), |n| n.name.clone()),
			),
			_ => None,
		})
		.collect();
	let mut out = Vec::new();
	for (t, bytes) in incoming {
		let name = c.nodes.get(&t).map_or(t.to_string(), |n| n.name.clone());
		let room = read_room(app, c, t).await.map_err(|e| {
			OpError::refused(
				Kind::NoRoom,
				format!(
					"could not read how much room {name} has ({}), so nothing was moved",
					e.message
				),
			)
		})?;
		let fit = fits(&room, bytes);
		out.push(json!({
			"node": t.0,
			"name": name,
			"incoming_bytes": bytes.round() as u64,
			"used_bytes": room.used_bytes.round() as u64,
			"wal_bytes": room.wal_bytes.round() as u64,
			"limit_bytes": room.limit_bytes.map(|l| l.round() as u64),
			"fits": fit,
		}));
		match fit {
			Some(true) => {}
			None => {
				if let Some(w) = summary["warnings"].as_array_mut() {
					w.push(json!(format!(
						"how much room {name} has is not known (lepis.disk_limit_mb is not set on it), so it was not checked"
					)));
				}
			}
			Some(false) => {
				let limit = room.limit_bytes.unwrap_or(0.0);
				let free = (limit - room.used_bytes - room.wal_bytes).max(0.0);
				let keeps = if draining.is_empty() {
					"every node keeps what it holds".to_string()
				} else {
					format!("{} keeps its data and is not removed", draining.join(", "))
				};
				return Err(OpError::refused(
					Kind::NoRoom,
					format!(
						"{name} has no room for this: about {} would arrive, which with room to work in needs {} free, and it has {} free of its {} disk. Nothing was moved; {keeps}",
						human_bytes(bytes),
						human_bytes(
							(room.used_bytes + room.wal_bytes + bytes) * ROOM_MARGIN
								- room.used_bytes - room.wal_bytes
						),
						human_bytes(free),
						human_bytes(limit),
					),
				));
			}
		}
	}
	Ok(Value::Array(out))
}

/// Plans `op` against the catalog as it is now.
pub async fn plan(
	app: &Arc<App>,
	h: &mut Pg,
	op: &Op,
	settings: Settings,
) -> Result<Planned, OpError> {
	let c = load_catalog(h).await?;
	// table.auto says, per table, what it chose and why, beside the moves.
	let (steps, choices) = match op {
		Op::TableAuto { .. } => {
			let home = c.home().map(|n| n.id).ok_or_else(|| {
				OpError::refused(Kind::CatalogInvalid, "the catalog has no home node")
			})?;
			let a = super::auto::plan(app, &c, home, op).await?;
			(a.steps, Some(a.choices))
		}
		_ => (expand(app, &c, op).await?, None),
	};
	// Nothing moves onto a node that is leaving (draining, removed, or a node.remove not done).
	let targets: Vec<NodeId> = steps
		.iter()
		.filter_map(|s| match s {
			Step::Transfer(t) => Some(t.targets.clone()),
			_ => None,
		})
		.flatten()
		.collect();
	if !targets.is_empty() {
		super::stream::refuse_removing_targets(h, &c, &targets).await?;
	}
	let mut summary = summarize(app, &c, op, &steps, settings).await?;
	summary["room"] = room_check(app, &c, &steps, &mut summary).await?;
	if let Some(choices) = choices {
		summary["choices"] = choices.iter().map(|c| c.to_json()).collect();
	}
	// The design check (L24) of the tables the operation changes, before it changes them. It
	// warns and never refuses: what must refuse already has (check_movable). A check that cannot
	// read the home node says so instead of failing the plan.
	match super::check::for_plan(app, &c, op).await {
		Ok(Some(check)) => summary["check"] = check,
		Ok(None) => {}
		Err(e) => summary["check"] = json!({"error": e.message}),
	}
	Ok(Planned { steps, summary })
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::ops::tests::cat;

	#[test]
	fn a_node_name_is_never_given_twice_and_an_id_never_again() {
		let mut c = cat(3, 3);
		let n3 = c.nodes[&NodeId(3)].name.clone();
		let hist = |retired: &[&str], busy: &[&str]| NodeHistory {
			high: 0,
			retired: retired.iter().map(|s| s.to_string()).collect(),
			busy: busy.iter().map(|s| s.to_string()).collect(),
		};
		let spec = |name: &str, host: &str| {
			NodeSpec::from_json(
				&json!({"name": name, "host": host, "port": 5432, "dbname": "postgres"}),
			)
			.unwrap()
		};
		// Above every id the cluster has had, not the highest of the nodes left.
		assert_eq!(next_node_id(&c, 0), 4);
		assert_eq!(next_node_id(&c, 9), 10);
		c.nodes.remove(&NodeId(3));
		assert_eq!(
			next_node_id(&c, 3),
			4,
			"a removed node's id is not given again"
		);
		// A new name: a new node.
		assert_eq!(
			new_node(&c, &spec("fresh", "h"), &hist(&[], &[])).unwrap(),
			None
		);
		// Another node's name, or one a node had while active, is refused.
		let n2 = c.nodes[&NodeId(2)].name.clone();
		assert_eq!(
			new_node(&c, &spec(&n2, "h"), &hist(&[], &[]))
				.unwrap_err()
				.kind,
			Some(Kind::NodeNameTaken)
		);
		assert_eq!(
			new_node(&c, &spec(&n3, "h"), &hist(&[&n3], &[]))
				.unwrap_err()
				.kind,
			Some(Kind::NodeNameRetired)
		);
		// One that never got as far as active (joining, or removed so), whose add stopped, is that
		// add run again at the same address; still being added, or elsewhere, it is refused.
		let mut stopped = c.nodes[&NodeId(2)].clone();
		stopped.id = NodeId(7);
		stopped.name = "stopped".into();
		stopped.host = "here".into();
		stopped.port = 5432;
		stopped.dbname = "postgres".into();
		stopped.state = NodeState::Joining;
		c.nodes.insert(NodeId(7), stopped);
		assert_eq!(
			new_node(&c, &spec("stopped", "here"), &hist(&[], &[])).unwrap(),
			Some(NodeId(7))
		);
		assert_eq!(
			new_node(&c, &spec("stopped", "here"), &hist(&[], &["stopped"]))
				.unwrap_err()
				.kind,
			Some(Kind::NodeNameTaken),
			"its add is still running"
		);
		assert_eq!(
			new_node(&c, &spec("stopped", "elsewhere"), &hist(&[], &[]))
				.unwrap_err()
				.kind,
			Some(Kind::NodeNameTaken),
			"another address"
		);
		c.nodes.get_mut(&NodeId(7)).unwrap().state = NodeState::Removed;
		assert_eq!(
			new_node(&c, &spec("stopped", "here"), &hist(&[], &[])).unwrap(),
			Some(NodeId(7))
		);
		assert_eq!(
			new_node(&c, &spec("stopped", "here"), &hist(&["stopped"], &[]))
				.unwrap_err()
				.kind,
			Some(Kind::NodeNameRetired),
			"removed after it was active"
		);
	}

	#[test]
	fn a_node_id_taken_meanwhile_is_written_into_the_later_steps() {
		let (from, to) = (NodeId(4), NodeId(6));
		let t = TransferSpec {
			source: NodeId(1),
			targets: vec![NodeId(2), from],
			tables: vec![],
			change: Change::Many(vec![
				Change::RangeOwner {
					keyspace: "k".into(),
					lo: 0,
					hi: 9,
					to: from,
				},
				Change::NodeState {
					node: from,
					state: NodeState::Active,
				},
			]),
		};
		for step in [
			Step::RolesSync { node: from },
			Step::Transfer(t),
			Step::Catalog(Change::NodeState {
				node: from,
				state: NodeState::Active,
			}),
		] {
			let mut a = step.args();
			super::super::steps::remap_node_id(&mut a, from.0, to.0);
			let text = a.to_string();
			assert!(
				!text.contains(&format!(":{}", from.0)) && !text.contains(&format!(",{}]", from.0)),
				"{text}"
			);
			assert!(text.contains(&format!("{}", to.0)), "{text}");
			Step::from_json(step.kind(), &a).expect("still a step");
		}
		// Keys that name a node change; a bound written as text does not.
		let mut a = json!({"source": 1, "lo": "1", "ranges": [["0", "9", 1]]});
		super::super::steps::remap_node_id(&mut a, 1, 6);
		assert_eq!(
			a,
			json!({"source": 6, "lo": "1", "ranges": [["0", "9", 6]]})
		);
	}

	fn loads(ranges: &[Range]) -> BTreeMap<NodeId, u128> {
		let mut m = BTreeMap::new();
		for r in ranges {
			*m.entry(r.node).or_default() += width(r);
		}
		m
	}

	#[test]
	fn room_fits_within_the_disk_with_margin_and_is_unknown_without_one() {
		let gb = 1024.0 * 1024.0 * 1024.0;
		let room = Room {
			limit_bytes: Some(12.0 * gb),
			used_bytes: 4.0 * gb,
			wal_bytes: 1.0 * gb,
		};
		// (4 + 1 + 5) * 1.2 = 12: just fits; a byte more does not.
		assert_eq!(fits(&room, 5.0 * gb), Some(true));
		assert_eq!(fits(&room, 5.0 * gb + 1.0), Some(false));
		// What it already holds counts with the margin: a node near full takes nothing much.
		assert_eq!(fits(&room, 6.0 * gb), Some(false));
		let unknown = Room {
			limit_bytes: None,
			..room
		};
		assert_eq!(fits(&unknown, 100.0 * gb), None);
	}

	#[test]
	fn human_bytes_reads_as_a_person_would() {
		assert_eq!(human_bytes(512.0), "512 B");
		assert_eq!(human_bytes(1536.0 * 1024.0 * 1024.0), "1.5 GB");
		assert_eq!(human_bytes(12.0 * 1024.0 * 1024.0 * 1024.0), "12 GB");
		assert_eq!(human_bytes(-5.0), "0 B");
	}

	#[test]
	fn rebalance_spreads_onto_a_new_node() {
		let c = cat(3, 6);
		let mut k = c.keyspaces["k"].clone();
		// Two nodes own everything; node 3 joins empty.
		for r in k.ranges.iter_mut() {
			if r.node == NodeId(3) {
				r.node = NodeId(1);
			}
		}
		let (_, out) = rebalance(&k, &[NodeId(1), NodeId(2), NodeId(3)]);
		let mut check = k.clone();
		check.ranges = out.clone();
		let l = loads(&out);
		let fair = u64::MAX as u128 / 3;
		for (_, v) in l {
			assert!(v.abs_diff(fair) < fair / 10, "{v} vs {fair}");
		}
		// Still covers the space once.
		let mut cat2 = c.clone();
		cat2.keyspaces.insert("k".into(), check);
		cat2.validate().unwrap();
	}

	#[test]
	fn rebalance_counts_a_joining_node() {
		let mut c = cat(2, 2);
		// Node 2 was just attached from the home's backup: a standby, owning nothing yet.
		c.nodes.get_mut(&NodeId(2)).unwrap().state = NodeState::Joining;
		let mut k = c.keyspaces["k"].clone();
		for r in k.ranges.iter_mut() {
			r.node = NodeId(1);
		}
		let members = destinations(&c);
		assert!(members.contains(&NodeId(2)), "{members:?}");
		let (_, out) = rebalance(&k, &members);
		assert!(
			out.iter().any(|r| r.node == NodeId(2)),
			"nothing moved to the joining node"
		);
		c.nodes.get_mut(&NodeId(2)).unwrap().state = NodeState::Draining;
		assert!(!destinations(&c).contains(&NodeId(2)));
	}

	#[test]
	fn a_joining_standby_takes_its_share_from_its_source_alone() {
		// Three active nodes own the space evenly; node 4 joins as a standby of node 1.
		let c = cat(3, 6);
		let k = c.keyspaces["k"].clone();
		let members = [NodeId(1), NodeId(2), NodeId(3), NodeId(4)];
		let only_from: BTreeMap<NodeId, NodeId> = [(NodeId(4), NodeId(1))].into_iter().collect();
		let (_, out) = rebalance_from(&k, &members, &only_from);
		let before: BTreeMap<(i64, i64), NodeId> =
			k.ranges.iter().map(|r| ((r.lo, r.hi), r.node)).collect();
		let moved_to_4: Vec<&Range> = out.iter().filter(|r| r.node == NodeId(4)).collect();
		assert!(!moved_to_4.is_empty(), "node 4 was given nothing");
		for r in &moved_to_4 {
			// Every range node 4 takes was node 1's, possibly split from one.
			let owner = k
				.ranges
				.iter()
				.find(|o| o.lo <= r.lo && r.hi <= o.hi)
				.map(|o| o.node);
			assert_eq!(owner, Some(NodeId(1)), "{r:?} came from {owner:?}");
		}
		// And nothing left node 4 in the same plan, nor did 2 and 3 give anything to it.
		assert!(before.values().all(|n| *n != NodeId(4)));
		let mut cat2 = c.clone();
		let mut k2 = k.clone();
		k2.ranges = out;
		cat2.keyspaces.insert("k".into(), k2);
		cat2.nodes.insert(
			NodeId(4),
			crate::catalog::Node {
				id: NodeId(4),
				name: "n4".into(),
				state: NodeState::Joining,
				..c.nodes[&NodeId(2)].clone()
			},
		);
		cat2.validate().unwrap();
	}

	#[test]
	fn rebalance_splits_when_nothing_fits() {
		let c = cat(2, 1);
		let k = c.keyspaces["k"].clone();
		let (splits, out) = rebalance(&k, &[NodeId(1), NodeId(2)]);
		assert_eq!(splits.len(), 1);
		assert_eq!(out.len(), 2);
		assert_ne!(out[0].node, out[1].node);
	}

	#[test]
	fn a_server_is_known_again_by_its_whole_address_and_the_home_never_is() {
		use crate::ops::steps::had_before;
		let mut c = cat(2, 1);
		c.nodes.get_mut(&NodeId(2)).unwrap().state = NodeState::Removed;
		let at = |id: i32, dbname: &str| {
			let n = &c.nodes[&NodeId(id)];
			let port = n.port;
			NodeSpec::from_json(
				&json!({"name": "again", "host": n.host, "port": port, "dbname": dbname}),
			)
			.unwrap()
		};
		let db = c.nodes[&NodeId(2)].dbname.clone();
		assert!(had_before(&c, &at(2, &db)));
		assert!(!had_before(&c, &at(2, "another")));
		assert!(!had_before(&c, &at(1, &c.nodes[&NodeId(1)].dbname)));
	}

	#[test]
	fn a_plan_that_adds_a_server_can_be_calculated() {
		let c = cat(2, 2);
		let spec = NodeSpec::from_json(
			&json!({"name": "new", "host": "h3", "port": 5432, "dbname": "postgres"}),
		)
		.unwrap();
		let id = NodeId(3);
		let table = RelationName {
			schema: "public".into(),
			table: "list".into(),
		};
		for reference in [vec![], vec![table]] {
			let mut layout = c.clone();
			for step in [
				Step::NodeInsert {
					id,
					spec: spec.clone(),
				},
				serves(&c, id, reference),
			] {
				step_into(&mut layout, &step).unwrap();
			}
			assert_eq!(layout.nodes[&id].state, NodeState::Active);
		}
	}

	#[test]
	fn drain_moves_only_the_drained_node() {
		let c = cat(3, 6);
		let steps = drain_moves(&c, NodeId(3), &[NodeId(1), NodeId(2)]).unwrap();
		let mut after = c.clone();
		for st in &steps {
			match st {
				Step::Transfer(t) => {
					assert_eq!(t.source, NodeId(3));
					t.change.apply(&mut after).unwrap();
				}
				Step::Catalog(ch) => ch.apply(&mut after).unwrap(),
				_ => {}
			}
		}
		after.validate().unwrap();
		assert!(
			after.keyspaces["k"]
				.ranges
				.iter()
				.all(|r| r.node != NodeId(3))
		);
		let moved: usize = steps
			.iter()
			.filter(|s| matches!(s, Step::Transfer(_)))
			.count();
		assert!((1..=2).contains(&moved), "{steps:?}");
	}

	#[test]
	fn dissolve_waits_for_the_home_to_be_alone() {
		let mut c = cat(3, 3);
		let e = only_home(&c, NodeId(1)).unwrap_err();
		assert_eq!(e.kind, Some(Kind::NotSingleNode));
		assert!(e.message.contains("(n2, n3)"), "{e}");
		c.nodes.get_mut(&NodeId(2)).unwrap().state = NodeState::Removed;
		c.nodes.get_mut(&NodeId(3)).unwrap().state = NodeState::Joining;
		assert!(
			only_home(&c, NodeId(1))
				.unwrap_err()
				.message
				.contains("a node besides the home node (n3)")
		);
		c.nodes.get_mut(&NodeId(3)).unwrap().state = NodeState::Removed;
		only_home(&c, NodeId(1)).unwrap();
	}
}
