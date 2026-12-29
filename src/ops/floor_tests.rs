use super::*;
use crate::catalog::{Keyspace, Node, Strategy};
use crate::chunk::Chunk;
use crate::config::SslMode;
use crate::hash::KeyType;
use std::collections::HashMap;

fn rel(t: &str) -> RelationName {
	RelationName {
		schema: "public".into(),
		table: t.into(),
	}
}

/// Three nodes, the first the home and the third still joining; keyspace `k` split over the first
/// two, with `t` in chunks 0 (on the home) and 1 (on the second) and `heap` in one table each.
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
				state: if i == 3 {
					NodeState::Joining
				} else {
					NodeState::Active
				},
				server_version_num: Some(190_000),
				pod: None,
			},
		);
	}
	let ranges = Keyspace::even_ranges(2, &[NodeId(1), NodeId(2)]);
	let chunks = (ranges.iter().zip(0..))
		.map(|(r, number)| Chunk {
			number,
			lo: r.lo,
			hi: r.hi,
		})
		.collect();
	c.keyspaces.insert(
		"k".into(),
		Keyspace {
			name: "k".into(),
			strategy: Strategy::Hash,
			key_type: KeyType::Int8,
			seed: 3,
			ranges,
			pins: HashMap::new(),
			chunks,
			second: None,
		},
	);
	for t in ["t", "heap"] {
		c.relations.insert(
			rel(t),
			RelationKind::Sharded {
				keyspace: "k".into(),
				key_column: "id".into(),
			},
		);
	}
	c.relations.insert(rel("ref"), RelationKind::Reference);
	c.chunked.insert(rel("t"));
	c
}

#[test]
fn a_chunk_lives_where_its_slice_is_owned_and_only_there() {
	let c = catalog();
	let lives = |t: &str, number: u32, n: i32| chunk_lives(&c, &rel(t), number, NodeId(n));
	assert!(lives("t", 0, 1) && lives("t", 1, 2));
	assert!(!lives("t", 0, 2) && !lives("t", 1, 1) && !lives("t", 0, 3));
	// A half a split is still making; a table not in chunks yet; one the catalog does not know.
	assert!(!lives("t", 2, 1) && !lives("heap", 0, 1) && !lives("other", 0, 1));
	// The same chunk once its range has changed hands.
	let mut moved = c.clone();
	moved.keyspaces.get_mut("k").unwrap().ranges[0].node = NodeId(2);
	assert!(chunk_lives(&moved, &rel("t"), 0, NodeId(2)));
	assert!(!chunk_lives(&moved, &rel("t"), 0, NodeId(1)));
}

#[test]
fn a_table_lives_on_every_node_that_serves_rows_of_it() {
	let mut c = catalog();
	let lives = |c: &Catalog, t: &str| [1, 2, 3].map(|n| table_lives(c, &rel(t), NodeId(n)));
	assert_eq!(lives(&c, "heap"), [true, true, false]);
	// A joining node's copy of a reference table is still being filled, and is emptied for it.
	assert_eq!(lives(&c, "ref"), [true, true, false]);
	assert_eq!(lives(&c, "global"), [true, false, false]);
	c.nodes.get_mut(&NodeId(2)).unwrap().state = NodeState::Draining;
	assert_eq!(lives(&c, "ref"), [true, true, false]);
	c.nodes.get_mut(&NodeId(2)).unwrap().state = NodeState::Removed;
	assert_eq!(lives(&c, "ref"), [true, false, false]);
	c.keyspaces
		.get_mut("k")
		.unwrap()
		.pins
		.insert("7".into(), NodeId(3));
	assert_eq!(lives(&c, "heap"), [true, true, true]);
}

#[test]
fn the_owner_hears_the_table_and_the_server() {
	assert_eq!(
		left_where_it_lives("public.t", "n2"),
		"public.t: now on n2, so this job left everything there as it is and stopped. Nothing of yours was changed."
	);
}
