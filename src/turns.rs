//! Reading a long text takes a while, and the router's threads are there for every client. So whatever has to do with
//! one is done beside them, and only so much at once as there are processors: each holds many times its text in memory
//! meanwhile.
//!
//! The turns go in the order they were asked for. Who waits for one holds no thread: tokio has only so many (512), and
//! past them nobody would serve the others. A turn is given back wherever its holder waits for a server or for its
//! client, or two could wait for each other: one for the turn, the other for a lock.

use std::cell::Cell;
use std::future::poll_fn;
use std::sync::LazyLock;
use std::task::Poll;

use tokio::runtime::{Handle, RuntimeFlavor};
use tokio::sync::Semaphore;

static TURNS: LazyLock<Semaphore> = LazyLock::new(|| {
	Semaphore::new(std::thread::available_parallelism().map_or(1, std::num::NonZero::get))
});

/// What this thread does.
#[derive(Clone, Copy, PartialEq)]
enum Now {
	/// It serves whoever comes.
	Serves,
	/// It has its turn.
	Reads,
	/// It had it, and nothing more is read (`over`).
	Over,
}

thread_local! {
	static NOW: Cell<Now> = const { Cell::new(Now::Serves) };
}

/// Runs `f`, which has to do with a long text, beside the runtime's threads: each stretch of it between two waits when
/// its turn comes. Where nobody else waits for this thread (a runtime of a single one, as in a test) it just runs.
pub async fn aside<F: Future>(f: F) -> F::Output {
	in_turns(&TURNS, f).await
}

/// Nothing of the text is read any more: what `aside` still runs, such as an answer that flows to its client, needs no
/// turn.
pub fn over() {
	if NOW.get() == Now::Reads {
		NOW.set(Now::Over);
	}
}

/// Whether a long text may be read here.
pub fn may_read() -> bool {
	NOW.get() == Now::Reads || !shared()
}

/// Whether other clients wait for this thread.
fn shared() -> bool {
	Handle::try_current().is_ok_and(|h| h.runtime_flavor() == RuntimeFlavor::MultiThread)
}

async fn in_turns<F: Future>(turns: &Semaphore, f: F) -> F::Output {
	let mut f = std::pin::pin!(f);
	while shared() {
		let Ok(turn) = turns.acquire().await else {
			break;
		};
		let (polled, now) = poll_fn(|cx| Poll::Ready(stretch(|| f.as_mut().poll(cx)))).await;
		drop(turn);
		if let Poll::Ready(done) = polled {
			return done;
		}
		if now == Now::Over {
			break;
		}
		// Until something of what it waits for has come.
		let mut told = false;
		poll_fn(|_| match std::mem::replace(&mut told, true) {
			true => Poll::Ready(()),
			false => Poll::Pending,
		})
		.await;
	}
	f.await
}

/// Runs `f` with this thread's other work given to another one, and says what it did at the end.
fn stretch<T>(f: impl FnOnce() -> T) -> (T, Now) {
	struct Back;
	impl Drop for Back {
		fn drop(&mut self) {
			NOW.set(Now::Serves);
		}
	}
	tokio::task::block_in_place(|| {
		NOW.set(Now::Reads);
		let _back = Back;
		let done = f();
		(done, NOW.get())
	})
}

#[cfg(test)]
mod tests {
	use super::*;
	use std::sync::atomic::{AtomicUsize, Ordering};
	use std::sync::{Arc, Mutex};
	use std::time::{Duration, Instant};

	const LONG: Duration = Duration::from_millis(200);

	fn threads(of_the_runtime: usize, beside: usize) -> tokio::runtime::Runtime {
		tokio::runtime::Builder::new_multi_thread()
			.worker_threads(of_the_runtime)
			.max_blocking_threads(beside)
			.enable_all()
			.build()
			.unwrap()
	}

	/// The longest that somebody else waits while `n` clients come with a text that takes `LONG` each.
	async fn waited_beside(n: usize) -> Duration {
		let done = Arc::new(AtomicUsize::new(0));
		let (on, seen) = tokio::sync::oneshot::channel();
		let other = tokio::spawn({
			let done = done.clone();
			async move {
				let (mut longest, mut on) = (Duration::ZERO, Some(on));
				while done.load(Ordering::SeqCst) < n {
					let from = Instant::now();
					tokio::time::sleep(Duration::from_millis(1)).await;
					longest = longest.max(from.elapsed());
					on.take().map(|on| on.send(()));
				}
				longest
			}
		});
		// It goes round before the first of them comes.
		seen.await.unwrap();
		let turns = Arc::new(Semaphore::new(1));
		for _ in 0..n {
			let (turns, done) = (turns.clone(), done.clone());
			tokio::spawn(async move {
				in_turns(&turns, async { std::thread::sleep(LONG) }).await;
				done.fetch_add(1, Ordering::SeqCst);
			});
		}
		other.await.unwrap()
	}

	#[test]
	fn the_others_go_on_meanwhile() {
		for workers in [1, 2] {
			let longest = threads(workers, 512).block_on(waited_beside(5));
			assert!(longest < LONG / 2, "{workers}: {longest:?}");
		}
	}

	/// More of them than there are threads: those that wait take none.
	#[test]
	fn who_waits_holds_no_thread() {
		for workers in [1, 2] {
			let longest = threads(workers, workers + 3).block_on(waited_beside(12));
			assert!(longest < LONG / 2, "{workers}: {longest:?}");
		}
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
	async fn so_many_at_once_in_the_order_they_came() {
		for at_once in [1, 3] {
			let turns = Arc::new(Semaphore::new(at_once));
			let (now, most) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
			let order = Arc::new(Mutex::new(Vec::new()));
			let mut all = Vec::new();
			for n in 0..12 {
				let (turns, now, most, order) =
					(turns.clone(), now.clone(), most.clone(), order.clone());
				all.push(tokio::spawn(async move {
					in_turns(&turns, async {
						order.lock().unwrap().push(n);
						most.fetch_max(now.fetch_add(1, Ordering::SeqCst) + 1, Ordering::SeqCst);
						std::thread::sleep(LONG / 2);
						now.fetch_sub(1, Ordering::SeqCst);
					})
					.await;
				}));
				tokio::time::sleep(Duration::from_millis(10)).await;
			}
			for t in all {
				t.await.unwrap();
			}
			assert_eq!(most.load(Ordering::SeqCst), at_once);
			if at_once == 1 {
				assert_eq!(*order.lock().unwrap(), (0..12).collect::<Vec<_>>());
			}
			assert_eq!(turns.available_permits(), at_once);
		}
	}

	/// The first waits for what the second does in its turn, as a statement does for a lock.
	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn who_waits_for_something_else_gives_the_turn_back() {
		let turns = Arc::new(Semaphore::new(1));
		let (unlock, locked) = tokio::sync::oneshot::channel::<()>();
		let (on, reads) = tokio::sync::oneshot::channel::<()>();
		let first = tokio::spawn({
			let turns = turns.clone();
			async move {
				in_turns(&turns, async {
					assert!(may_read());
					on.send(()).unwrap();
					locked.await.unwrap();
					assert!(may_read(), "it has its turn again");
				})
				.await;
			}
		});
		reads.await.unwrap();
		let second = in_turns(&turns, async { unlock.send(()).unwrap() });
		tokio::time::timeout(LONG * 10, second).await.unwrap();
		let first = tokio::time::timeout(LONG * 10, first).await;
		first.unwrap().unwrap();
		assert!(!may_read(), "here others wait");
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn what_reads_no_more_needs_no_turn() {
		let turns = Semaphore::new(1);
		let all = in_turns(&turns, async {
			over();
			tokio::time::sleep(Duration::from_millis(1)).await;
			let none_left = turns.acquire().await.unwrap();
			// With the only turn taken it goes on.
			for _ in 0..3 {
				tokio::time::sleep(Duration::from_millis(1)).await;
				assert!(!may_read());
			}
			drop(none_left);
		});
		tokio::time::timeout(LONG * 10, all).await.unwrap();
		over();
		assert!(!may_read());
	}

	#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
	async fn a_turn_that_ends_in_a_panic_is_the_next_ones() {
		let turns = Arc::new(Semaphore::new(1));
		let t = turns.clone();
		assert!(
			tokio::spawn(async move { in_turns(&t, async { panic!("on purpose") }).await })
				.await
				.is_err()
		);
		assert_eq!(in_turns(&turns, async { 8 }).await, 8);
		assert!(!may_read());
	}

	#[tokio::test]
	async fn a_runtime_of_one_thread_just_runs_it() {
		assert!(may_read());
		assert_eq!(aside(async { 7 }).await, 7);
	}
}
