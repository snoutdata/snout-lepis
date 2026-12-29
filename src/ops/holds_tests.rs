use super::super::Change;
use super::*;
use crate::catalog::{Node, Range, Strategy};
use crate::config::SslMode;
use crate::hash::KeyType;
use std::collections::HashMap;

fn rel(t: &str) -> RelationName {
	RelationName {
		schema: "public".into(),
		table: t.into(),
	}
}

fn sharded(keyspace: &str) -> RelationKind {
	RelationKind::Sharded {
		keyspace: keyspace.into(),
		key_column: "id".into(),
	}
}

/// Three servers, the first the home. Keyspace `k` in two halves, both on the home, with `t`.
fn catalog() -> Catalog {
	let mut c = Catalog::default();
	for i in 1..=3 {
		c.nodes.insert(
			NodeId(i),
			Node {
				id: NodeId(i),
				name: format!("n{i}"),
				host: "h".into(),
				port: 5432,
				dbname: "d".into(),
				sslmode: SslMode::Disable,
				home: i == 1,
				state: NodeState::Active,
				server_version_num: Some(190_000),
				pod: None,
			},
		);
	}
	for k in ["k", "other"] {
		c.keyspaces.insert(
			k.into(),
			Keyspace {
				name: k.into(),
				strategy: Strategy::Hash,
				key_type: KeyType::Int8,
				seed: 3,
				ranges: Keyspace::even_ranges(2, &[NodeId(1)]),
				pins: HashMap::new(),
				chunks: Vec::new(),
				second: None,
			},
		);
	}
	c.relations.insert(rel("t"), sharded("k"));
	c
}

fn half(c: &Catalog, i: usize) -> Range {
	c.keyspaces["k"].ranges[i]
}

fn owner(r: Range, to: i32) -> Change {
	Change::RangeOwner {
		keyspace: "k".into(),
		lo: r.lo,
		hi: r.hi,
		to: NodeId(to),
	}
}

fn transfer(source: i32, to: &[i32], tables: &[&str], change: Change) -> TransferSpec {
	TransferSpec {
		source: NodeId(source),
		targets: to.iter().map(|n| NodeId(*n)).collect(),
		tables: tables.iter().map(|t| rel(t)).collect(),
		change,
	}
}

fn with(c: &Catalog, change: &Change) -> Catalog {
	let mut after = c.clone();
	change.apply(&mut after).unwrap();
	after
}

/// The table a transfer planned some time ago would lose from sight on `c`, if any.
fn lost(c: &Catalog, t: &TransferSpec) -> Option<String> {
	astray(c, &with(c, &t.change), Some(t)).map(|(r, _)| r.table)
}

/// The same for a change of the catalog alone.
fn lost_by(c: &Catalog, change: &Change) -> Option<String> {
	astray(c, &with(c, change), None).map(|(r, _)| r.table)
}

#[test]
fn a_move_holds_only_while_its_source_has_the_rows() {
	let c = catalog();
	let there = transfer(1, &[2], &["t"], owner(half(&c, 0), 2));
	let on = transfer(1, &[3], &["t"], owner(half(&c, 0), 3));
	assert_eq!(lost(&c, &there), None);
	assert_eq!(lost(&c, &on), None);
	// The first one went through: the same again has nothing to do, the other one's source is empty.
	let moved = with(&c, &there.change);
	assert_eq!(lost(&moved, &there), None);
	assert_eq!(lost(&moved, &on), Some("t".into()));
	// Asked for now, it holds; so does the way home, and the one of the half that stayed.
	assert_eq!(
		lost(&moved, &transfer(2, &[3], &["t"], owner(half(&c, 0), 3))),
		None
	);
	assert_eq!(
		lost(&moved, &transfer(2, &[1], &["t"], owner(half(&c, 0), 1))),
		None
	);
	assert_eq!(
		lost(&moved, &transfer(1, &[3], &["t"], owner(half(&c, 1), 3))),
		None
	);
}

#[test]
fn a_move_of_two_halves_stops_when_one_of_them_has_left() {
	let c = catalog();
	let both = transfer(
		1,
		&[3],
		&["t"],
		Change::Many(vec![owner(half(&c, 0), 3), owner(half(&c, 1), 3)]),
	);
	assert_eq!(lost(&c, &both), None);
	for i in 0..2 {
		assert_eq!(
			lost(&with(&c, &owner(half(&c, i), 2)), &both),
			Some("t".into())
		);
		// It is where this one would bring it: only the other half goes. That is safe because the
		// slice is what the source owns when the move is prepared. One prepared before the other
		// half left still has the old slice and would send old rows over new ones: a failed one is
		// not resumed then (`engine::resume`). Neither rule may go without the other.
		assert_eq!(lost(&with(&c, &owner(half(&c, i), 3)), &both), None);
	}
}

#[test]
fn a_move_stops_for_a_table_it_does_not_bring() {
	let mut c = catalog();
	let there = transfer(1, &[2], &["t"], owner(half(&c, 0), 2));
	c.relations.insert(rel("joined"), sharded("k"));
	assert_eq!(lost(&c, &there), Some("joined".into()));
	let both = transfer(1, &[2], &["t", "joined"], owner(half(&c, 0), 2));
	assert_eq!(lost(&c, &both), None);
	// One of another keyspace, or on the home alone, is not concerned.
	c.relations.insert(rel("joined"), sharded("other"));
	c.relations.insert(rel("alone"), RelationKind::Global);
	assert_eq!(lost(&c, &there), None);
}

#[test]
fn a_table_is_split_only_to_the_servers_the_job_knows() {
	let mut c = catalog();
	c.relations.insert(rel("t"), RelationKind::Global);
	let split = Change::Relation {
		name: rel("t"),
		kind: sharded("k"),
	};
	// Planned with all of the keyspace at home: nothing to bring.
	assert_eq!(lost_by(&c, &split), None);
	assert_eq!(lost(&c, &transfer(1, &[2], &["t"], split.clone())), None);
	let half_there = with(&c, &owner(half(&c, 0), 2));
	assert_eq!(lost_by(&half_there, &split), Some("t".into()));
	assert_eq!(
		lost(&half_there, &transfer(1, &[2], &["t"], split.clone())),
		None
	);
	assert_eq!(
		lost(&half_there, &transfer(1, &[3], &["t"], split.clone())),
		Some("t".into())
	);
	// Split already, by another keyspace: this plan was for a table in one piece.
	let other = with(&c, &split);
	let again = Change::Relation {
		name: rel("t"),
		kind: sharded("other"),
	};
	assert_eq!(
		lost(&other, &transfer(1, &[2], &["t"], again)),
		Some("t".into())
	);
	assert_eq!(lost(&other, &transfer(1, &[2], &["t"], split)), None);
}

#[test]
fn a_table_is_whole_again_only_when_all_of_it_is_home() {
	let c = catalog();
	let global = Change::Relation {
		name: rel("t"),
		kind: RelationKind::Global,
	};
	let forget = Change::DropRelation { name: rel("t") };
	let away = with(&c, &owner(half(&c, 1), 2));
	for change in [&global, &forget] {
		assert_eq!(lost_by(&c, change), None);
		assert_eq!(lost_by(&away, change), Some("t".into()));
	}
}

#[test]
fn a_pinned_value_stays_where_its_rows_are() {
	let c = catalog();
	let pin = |n: i32| Change::Pin {
		keyspace: "k".into(),
		value: "7".into(),
		node: NodeId(n),
	};
	let to = |n: i32| Change::PinOwner {
		keyspace: "k".into(),
		value: "7".into(),
		to: NodeId(n),
	};
	assert_eq!(lost_by(&c, &pin(1)), None);
	assert_eq!(lost_by(&c, &pin(2)), Some("t".into()));
	let pinned = with(&c, &pin(1));
	assert_eq!(lost(&pinned, &transfer(1, &[2], &["t"], to(2))), None);
	let away = with(&pinned, &to(2));
	assert_eq!(
		lost(&away, &transfer(1, &[3], &["t"], to(3))),
		Some("t".into())
	);
	// Its range moves, and the value stays behind with its rows.
	assert_eq!(
		lost(&away, &transfer(1, &[3], &["t"], owner(half(&c, 0), 3))),
		None
	);
	// Every row of both halves is elsewhere, and the pin was planned before that.
	let gone = with(&with(&c, &owner(half(&c, 0), 2)), &owner(half(&c, 1), 2));
	assert_eq!(lost_by(&gone, &pin(1)), Some("t".into()));
}

#[test]
fn a_copy_on_every_server_needs_all_of_them_named() {
	let mut c = catalog();
	c.relations.insert(rel("small"), RelationKind::Global);
	let copy = Change::Relation {
		name: rel("small"),
		kind: RelationKind::Reference,
	};
	assert_eq!(
		lost(&c, &transfer(1, &[2, 3], &["small"], copy.clone())),
		None
	);
	assert_eq!(
		lost(&c, &transfer(1, &[2], &["small"], copy.clone())),
		Some("small".into())
	);
	assert_eq!(lost_by(&c, &copy), Some("small".into()));
	// The way back: the home has all of it.
	let global = Change::Relation {
		name: rel("small"),
		kind: RelationKind::Global,
	};
	assert_eq!(lost_by(&with(&c, &copy), &global), None);
}

#[test]
fn a_copy_on_every_server_is_not_split_by_an_older_plan() {
	let mut c = catalog();
	c.relations.insert(rel("small"), RelationKind::Reference);
	let split = Change::Relation {
		name: rel("small"),
		kind: sharded("k"),
	};
	assert_eq!(lost_by(&c, &split), Some("small".into()));
	assert_eq!(
		lost(&c, &transfer(1, &[2], &["small"], split)),
		Some("small".into())
	);
}

#[test]
fn a_server_serves_only_with_every_copy() {
	let mut c = catalog();
	c.nodes.get_mut(&NodeId(3)).unwrap().state = NodeState::Joining;
	let serve = |n: i32, state: NodeState| Change::NodeState {
		node: NodeId(n),
		state,
	};
	let now = serve(3, NodeState::Active);
	// No reference table, nothing to have.
	assert_eq!(lost_by(&c, &now), None);
	c.relations.insert(rel("a"), RelationKind::Reference);
	assert_eq!(lost_by(&c, &now), Some("a".into()));
	let with_a = transfer(1, &[3], &["a"], now.clone());
	assert_eq!(lost(&c, &with_a), None);
	c.relations.insert(rel("b"), RelationKind::Reference);
	assert_eq!(lost(&c, &with_a), Some("b".into()));
	assert_eq!(lost(&c, &transfer(1, &[3], &["a", "b"], now)), None);
	// One that serves already, or stops serving, needs nothing brought.
	assert_eq!(lost_by(&c, &serve(2, NodeState::Draining)), None);
	assert_eq!(lost_by(&c, &serve(2, NodeState::Removed)), None);
	// A standby is promoted by the move of a range onto it: it has all that its source has.
	let on = transfer(1, &[3], &["t"], owner(half(&c, 0), 3));
	let mut after = with(&c, &on.change);
	after.nodes.get_mut(&NodeId(3)).unwrap().state = NodeState::Active;
	assert_eq!(astray(&c, &after, Some(&on)), None);
}

#[test]
fn what_moves_nothing_always_holds() {
	let c = catalog();
	let r = half(&c, 0);
	let split = Change::Split {
		keyspace: "k".into(),
		lo: r.lo,
		at: r.lo / 2 + r.hi / 2,
	};
	let cut = with(&c, &split);
	assert_eq!(lost_by(&c, &split), None);
	let ranges = &cut.keyspaces["k"].ranges;
	let merge = Change::Merge {
		keyspace: "k".into(),
		a: ranges[0].lo,
		b: ranges[1].lo,
	};
	assert_eq!(lost_by(&cut, &merge), None);
	assert_eq!(lost(&c, &transfer(1, &[3], &["t"], Change::None)), None);
}

#[test]
fn the_owner_hears_which_table_and_what_to_do() {
	let mut c = catalog();
	let says = |c: &Catalog, change: &Change, t: Option<&TransferSpec>| {
		let e = check(c, &with(c, change), t).unwrap_err();
		assert_eq!(e.kind, Some(Kind::StaleEpoch));
		e.message
	};
	let t = transfer(1, &[3], &["t"], owner(half(&c, 0), 3));
	let moved = with(&c, &owner(half(&c, 0), 2));
	assert_eq!(
		says(&moved, &t.change, Some(&t)),
		"The rows of public.t that this move was planned for have moved since. Nothing was changed. Start the move again."
	);
	let global = Change::Relation {
		name: rel("t"),
		kind: RelationKind::Global,
	};
	assert_eq!(
		says(&moved, &global, None),
		"The rows of public.t have moved since this job was planned. Nothing was changed. Start the job again."
	);
	let copy = Change::Relation {
		name: rel("small"),
		kind: RelationKind::Reference,
	};
	assert_eq!(
		says(
			&c,
			&copy,
			Some(&transfer(1, &[2], &["small"], copy.clone()))
		),
		"public.small and n3 were added at the same time, so public.small isn't on n3 yet. No row was changed. Start this job again."
	);
	c.relations.insert(rel("joined"), sharded("k"));
	assert_eq!(
		says(&c, &t.change, Some(&t)),
		"public.joined was added to this group after the move was planned, so its rows were not copied. Nothing was changed. Start the move again."
	);
}
