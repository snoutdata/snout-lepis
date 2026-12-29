//! One question for all who wait (`router/askers.rs`), against a stand-in for the server.

use super::ended_tests::on_two_servers;
use super::*;
use askers::{Answer, ask};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;

type Rows = Vec<[Option<String>; 2]>;

/// What the stand-in was asked: the process ids of each question, and how often somebody signed in.
#[derive(Default)]
struct Seen {
	questions: Vec<Vec<i32>>,
	ages: Vec<Vec<i64>>,
	logins: usize,
}

struct Server {
	port: u16,
	seen: Arc<std::sync::Mutex<Seen>>,
	/// Each question needs one of these for its answer.
	go: Arc<Semaphore>,
}

impl Server {
	fn questions(&self) -> Vec<Vec<i32>> {
		self.seen.lock().unwrap().questions.clone()
	}

	/// Until the server has got `n` questions.
	async fn got(&self, n: usize) {
		for _ in 0..1_000 {
			if self.questions().len() >= n {
				return;
			}
			tokio::time::sleep(Duration::from_millis(1)).await;
		}
		panic!("{n} questions didn't come: {:?}", self.questions());
	}
}

fn numbers<T: std::str::FromStr>(list: &str) -> Vec<T> {
	(list.trim_matches(['{', '}']).split(','))
		.filter_map(|n| n.parse().ok())
		.collect()
}

/// A server that lets everybody in and answers each question by `answer`: its rows, or an error's code.
async fn stand_in(go: usize, answer: fn(&[i32]) -> Result<Rows, &'static str>) -> Server {
	let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
	let server = Server {
		port: listener.local_addr().unwrap().port(),
		seen: Default::default(),
		go: Arc::new(Semaphore::new(go)),
	};
	let (seen, go) = (server.seen.clone(), server.go.clone());
	tokio::spawn(async move {
		while let Ok((socket, _)) = listener.accept().await {
			tokio::spawn(serve(socket, seen.clone(), go.clone(), answer));
		}
	});
	server
}

async fn serve(
	mut socket: tokio::net::TcpStream,
	seen: Arc<std::sync::Mutex<Seen>>,
	go: Arc<Semaphore>,
	answer: fn(&[i32]) -> Result<Rows, &'static str>,
) -> Option<()> {
	use tokio::io::AsyncReadExt;
	let ready = Body::new().byte(b'I').message(b'Z').encode();
	let mut startup = vec![0; socket.read_i32().await.ok()? as usize - 4];
	socket.read_exact(&mut startup).await.ok()?;
	let mut out = Body::new().i32(0).message(b'R').encode();
	out.extend(wire::backend_key_data(1, &[0; 4]).encode());
	out.extend(&ready);
	wire::write_all(&mut socket, &out).await.ok()?;
	seen.lock().unwrap().logins += 1;
	let mut of = Vec::new();
	loop {
		let m = wire::read_message(&mut socket, 1 << 20).await.ok()?;
		let mut out = Vec::new();
		match m.tag {
			b'Q' => out.extend(Body::new().cstr("SET").message(b'C').encode()),
			b'B' => {
				// Two names, no formats, then the number of parameters and each with its length.
				let (mut at, mut lists) = (6, Vec::new());
				for _ in 0..u16::from_be_bytes([m.body[4], m.body[5]]) {
					let len = i32::from_be_bytes(m.body[at..at + 4].try_into().unwrap()) as usize;
					lists.push(String::from_utf8(m.body[at + 4..at + 4 + len].to_vec()).unwrap());
					at += 4 + len;
				}
				of = lists.first().map(|l| numbers(l)).unwrap_or_default();
				let ages = lists.get(1).map(|l| numbers(l)).unwrap_or_default();
				let mut seen = seen.lock().unwrap();
				seen.questions.push(of.clone());
				seen.ages.push(ages);
				continue;
			}
			b'S' => {
				go.acquire().await.unwrap().forget();
				match answer(&of) {
					Ok(rows) => {
						for row in rows {
							let mut body = Body::new().bytes(&2u16.to_be_bytes());
							for v in row {
								body = match v {
									Some(v) => body.i32(v.len() as i32).bytes(v.as_bytes()),
									None => body.i32(-1),
								};
							}
							out.extend(body.message(b'D').encode());
						}
					}
					Err(code) => out.extend(ErrorFields::error(code, "no").message().encode()),
				}
			}
			_ => continue,
		}
		out.extend(&ready);
		wire::write_all(&mut socket, &out).await.ok()?;
	}
}

/// The catalog's number is 9, and a switch cancelled the sessions with an odd process id. Told backwards.
fn odd_ones(of: &[i32]) -> Result<Rows, &'static str> {
	let mut rows: Rows = vec![[None, Some("9".into())]];
	rows.extend(
		(of.iter().rev())
			.filter(|p| **p % 2 == 1)
			.map(|p| [Some(p.to_string()), None]),
	);
	Ok(rows)
}

/// A router whose main server is that one.
fn beside(server: &Server) -> (Arc<App>, Arc<Catalog>) {
	let r = on_two_servers(2, 920_001);
	let mut c = (*r.catalog).clone();
	c.nodes.values_mut().for_each(|n| n.port = server.port);
	(r.app.clone(), Arc::new(c))
}

const HOME: (NodeId, bool) = (NodeId(1), true);

/// A session's question, asked in a task of its own.
fn asks(
	(app, c): &(Arc<App>, Arc<Catalog>),
	pid: i32,
) -> tokio::task::JoinHandle<Result<Answer, String>> {
	let (app, c) = (app.clone(), c.clone());
	tokio::spawn(async move { ask(&app, &c, HOME, Some((pid, Instant::now()))).await })
}

fn by_switch(by_switch: bool) -> Result<Answer, String> {
	Ok(Answer {
		by_switch,
		epoch: Some(9),
	})
}

#[tokio::test]
async fn hundreds_are_told_by_two_questions_at_most_and_each_what_is_its_own() {
	let server = stand_in(Semaphore::MAX_PERMITS, odd_ones).await;
	let router = beside(&server);
	let all: Vec<_> = (1..=360).map(|pid| (pid, asks(&router, pid))).collect();
	for (pid, told) in all {
		assert_eq!(told.await.unwrap(), by_switch(pid % 2 == 1), "{pid}");
	}
	let questions = server.questions();
	assert!(questions.len() <= 2, "{} questions", questions.len());
	assert_eq!(questions.iter().map(Vec::len).sum::<usize>(), 360);
	assert_eq!(server.seen.lock().unwrap().logins, 1);
	// Nobody waits any more: the next one signs in anew.
	assert_eq!(asks(&router, 7).await.unwrap(), by_switch(true));
}

#[tokio::test]
async fn who_comes_while_a_question_is_out_goes_into_the_next_with_an_age_of_its_own() {
	let server = stand_in(0, odd_ones).await;
	let router = beside(&server);
	let first = asks(&router, 1);
	server.got(1).await;
	let more: Vec<_> = (2..=6).map(|pid| (pid, asks(&router, pid))).collect();
	tokio::time::sleep(Duration::from_millis(60)).await;
	assert_eq!(server.questions(), vec![vec![1]], "one at a time");
	server.go.add_permits(2);
	assert_eq!(first.await.unwrap(), by_switch(true));
	for (pid, told) in more {
		assert_eq!(told.await.unwrap(), by_switch(pid % 2 == 1), "{pid}");
	}
	let mut second = server.questions().remove(1);
	second.sort_unstable();
	assert_eq!(second, vec![2, 3, 4, 5, 6]);
	// Measured when it is asked, so the wait for the first question is in it.
	let ages = server.seen.lock().unwrap().ages[1].clone();
	assert!(
		ages.len() == 5 && ages.iter().all(|us| *us >= 55_000),
		"{ages:?}"
	);
}

#[tokio::test]
async fn who_gives_up_keeps_nobody_from_an_answer() {
	let server = stand_in(0, odd_ones).await;
	let router = beside(&server);
	let (gone, stays) = (asks(&router, 1), asks(&router, 3));
	server.got(1).await;
	let before = asks(&router, 5);
	let after = asks(&router, 7);
	tokio::time::sleep(Duration::from_millis(20)).await;
	gone.abort();
	before.abort();
	tokio::time::sleep(Duration::from_millis(20)).await;
	server.go.add_permits(2);
	assert_eq!(stays.await.unwrap(), by_switch(true));
	assert_eq!(after.await.unwrap(), by_switch(true));
	assert_eq!(server.questions()[1], vec![7], "nobody waits for 5");
}

#[tokio::test]
async fn a_question_that_fails_is_told_to_all_and_the_next_one_is_asked_anew() {
	let server = stand_in(Semaphore::MAX_PERMITS, |of| match of {
		[2] => odd_ones(of),
		_ => Err("57P01"),
	})
	.await;
	let router = beside(&server);
	let all: Vec<_> = [1, 3, 5].map(|pid| asks(&router, pid)).into();
	for told in all {
		assert!(told.await.unwrap().is_err());
	}
	assert_eq!(asks(&router, 2).await.unwrap(), by_switch(false));
}

/// No switch of this version has been there: nobody's cancel was one, and the catalog's number comes all the same.
#[tokio::test]
async fn a_server_without_the_list_has_had_no_switch() {
	type Says = fn(&[i32]) -> Result<Rows, &'static str>;
	let no_table: Says = |of| match of {
		[] => odd_ones(of),
		_ => Err("42P01"),
	};
	let no_schema: Says = |of| match of {
		[] => odd_ones(of),
		_ => Err("3F000"),
	};
	for (code, says) in [("42P01", no_table), ("3F000", no_schema)] {
		let server = stand_in(99, says).await;
		let router = beside(&server);
		let all: Vec<_> = [1, 3, 5].map(|pid| asks(&router, pid)).into();
		for told in all {
			assert_eq!(told.await.unwrap(), by_switch(false), "{code}");
		}
		let (app, c) = &router;
		assert_eq!(ask(app, c, HOME, None).await, by_switch(false), "{code}");
	}
}
