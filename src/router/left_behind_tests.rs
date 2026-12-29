//! What a session keeps open when the catalog changes (`close_left_behind`).

use super::ended_tests::on_two_servers;
use super::*;

/// A connection that holds a place of `gate`.
fn open(gate: &Arc<crate::gate::Gate>) -> Conn {
	let (near, _) = tokio::io::duplex(64);
	Conn {
		reader: FrameReader::of_server(Box::new(near)),
		pid: 1,
		key: Vec::new(),
		prepared: HashMap::new(),
		sets_applied: 0,
		sets_list: 0,
		closes_owed: Vec::new(),
		tx_applied: 0,
		slot: Some(gate.try_slot().expect("a free place")),
		since: tokio::time::Instant::now(),
	}
}

/// A session with a connection to server 2 in use and one to server 3 set aside, and the places of both.
fn with_two_open(cancel_pid: i32) -> (Router, Arc<crate::gate::Gate>) {
	let mut r = on_two_servers(1, cancel_pid);
	let mut c = (*r.catalog).clone();
	let third = crate::catalog::Node {
		id: NodeId(3),
		..c.nodes[&NodeId(2)].clone()
	};
	c.nodes.insert(third.id, third);
	r.catalog = Arc::new(c);
	let gates = crate::gate::Gates::new(2, std::time::Duration::ZERO);
	let gate = gates.of("127.0.0.1:1/postgres").unwrap();
	r.conns.insert(NodeId(2), open(&gate));
	r.parked.push((NodeId(3), open(&gate)));
	(r, gate)
}

/// The catalog changes to this one.
fn changes(r: &Router, change: impl Fn(&mut Catalog)) {
	let mut c = (*r.catalog).clone();
	c.epoch += 1;
	change(&mut c);
	r.app.set_catalog(Some(c));
}

/// The change `node.remove` makes (ops/plan.rs): the server stays in the catalog, as a removed one.
fn is_removed(c: &mut Catalog) {
	let (node, state) = (NodeId(2), crate::catalog::NodeState::Removed);
	let change = crate::ops::Change::NodeState { node, state };
	change.apply(c).unwrap();
}

#[tokio::test]
async fn a_server_that_is_gone_or_at_another_address_keeps_no_connection_open() {
	let (mut r, gate) = with_two_open(910_020);
	changes(&r, |_| ());
	r.refresh_catalog();
	assert_eq!(gate.free(), 0, "the same servers: both stay");
	assert!(r.conns.contains_key(&NodeId(1)), "the main server's too");
	changes(&r, |c| {
		is_removed(c);
		c.nodes.get_mut(&NodeId(3)).unwrap().port = 2;
	});
	r.refresh_catalog();
	assert_eq!(gate.free(), 2);
	assert!(r.conns.contains_key(&NodeId(1)) && r.conns.len() == 1 && r.parked.is_empty());
}

#[tokio::test]
async fn a_catalog_taken_inside_a_transaction_closes_them_after_its_end() {
	for again in [true, false] {
		let (mut r, gate) = with_two_open(910_021);
		(r.tx_status, r.pinned) = (b'T', Some(NodeId(1)));
		// Two changes in one transaction: the connections are from before both.
		changes(&r, is_removed);
		r.refresh_catalog();
		changes(&r, |c| c.nodes.get_mut(&NodeId(3)).unwrap().port = 2);
		r.refresh_catalog();
		assert!(r.moved_in_tx);
		assert_eq!(gate.free(), 0, "inside a transaction nothing is closed");
		(r.tx_status, r.pinned) = (b'I', None);
		// The catalog does not change again: the next statement, or the pool.
		if again {
			r.refresh_catalog();
		} else {
			r.release().await.unwrap();
			r.publish();
		}
		assert_eq!(gate.free(), 2);
	}
}
