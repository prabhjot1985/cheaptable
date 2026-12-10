//! Per-tenant fair admission of data-plane requests (spec §8.3).
//!
//! At most `limit` requests run at once on a node. Beyond that, requests queue
//! per tenant and are let in by start-time fair queueing: each request gets a
//! start tag `max(V, F_t)` (`F_t`: the finish tag of the tenant's previous
//! request, `V`: the start tag of the last request let in) and a finish tag
//! `start + cost`; the smallest start tag goes first. A tenant flooding the
//! node therefore queues behind its own backlog, and another tenant's request
//! is let in at the next free slot: its latency does not grow with the noisy
//! tenant's load. The proxy's rate limits bound each tenant's load; this keeps
//! what gets through from crowding out the others.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::sync::{Arc, Mutex};

use tokio::sync::oneshot;

/// Requests with no tenant (direct callers, tests) share this one.
pub const NO_TENANT: &str = "";

#[derive(Debug)]
pub struct Admission {
    limit: usize,
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    inflight: usize,
    /// Virtual time: the start tag of the last request let in.
    vtime: u64,
    seq: u64,
    /// Each tenant's last finish tag.
    finish: HashMap<String, u64>,
    /// `(start tag, seq)` of waiting requests, smallest first.
    queue: BinaryHeap<Reverse<(u64, u64)>>,
    waiting: HashMap<u64, oneshot::Sender<Permit>>,
}

impl State {
    /// Tags a request of `tenant`; returns its start tag.
    fn tag(&mut self, tenant: &str, cost: u64) -> u64 {
        let f = self.finish.entry(tenant.to_owned()).or_insert(0);
        let start = (*f).max(self.vtime);
        *f = start + cost.max(1);
        start
    }

    /// Finish tags at or below the virtual time carry no information: drop
    /// them so the map holds only tenants with a backlog.
    fn forget_idle(&mut self) {
        if self.finish.len() > 1024 {
            let v = self.vtime;
            self.finish.retain(|_, f| *f > v);
        }
    }
}

/// A slot; dropping it lets the next request in.
#[derive(Debug)]
pub struct Permit {
    adm: Arc<Admission>,
}

impl Drop for Permit {
    fn drop(&mut self) {
        self.adm.release();
    }
}

impl Admission {
    pub fn new(limit: usize) -> Arc<Self> {
        Arc::new(Self {
            limit: limit.max(1),
            state: Mutex::new(State::default()),
        })
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Requests running and waiting.
    pub fn load(&self) -> (usize, usize) {
        let s = self.state.lock().unwrap();
        (s.inflight, s.waiting.len())
    }

    /// Waits for a slot for a request of `tenant` costing `cost` (1: one
    /// small request).
    pub async fn acquire(self: &Arc<Self>, tenant: &str, cost: u64) -> Permit {
        let (seq, rx) = {
            let mut s = self.state.lock().unwrap();
            let start = s.tag(tenant, cost);
            if s.inflight < self.limit && s.queue.is_empty() {
                s.inflight += 1;
                s.vtime = s.vtime.max(start);
                return Permit {
                    adm: Arc::clone(self),
                };
            }
            s.seq += 1;
            let seq = s.seq;
            let (tx, rx) = oneshot::channel();
            s.queue.push(Reverse((start, seq)));
            s.waiting.insert(seq, tx);
            (seq, rx)
        };
        let mut guard = Cancel {
            adm: self,
            seq,
            armed: true,
        };
        let permit = rx.await.expect("admission sender kept until granted");
        guard.armed = false;
        permit
    }

    /// Hands the freed slot to the waiting request with the smallest start
    /// tag, or gives it back.
    fn release(self: &Arc<Self>) {
        let mut s = self.state.lock().unwrap();
        while let Some(Reverse((start, seq))) = s.queue.pop() {
            let Some(tx) = s.waiting.remove(&seq) else {
                continue; // cancelled
            };
            s.vtime = s.vtime.max(start);
            let permit = Permit {
                adm: Arc::clone(self),
            };
            match tx.send(permit) {
                Ok(()) => return,
                // The waiter went away: the slot is still ours to hand on.
                // Forgetting the permit keeps its drop from releasing again
                // while the lock is held.
                Err(p) => std::mem::forget(p),
            }
        }
        s.inflight -= 1;
        s.forget_idle();
    }
}

/// Withdraws a waiting request whose caller gave up.
struct Cancel<'a> {
    adm: &'a Arc<Admission>,
    seq: u64,
    armed: bool,
}

impl Drop for Cancel<'_> {
    fn drop(&mut self) {
        if self.armed {
            // Dropped outside the lock: a permit already sent into it would
            // release (and lock) as it drops with the receiver.
            let tx = self.adm.state.lock().unwrap().waiting.remove(&self.seq);
            drop(tx);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    #[tokio::test]
    async fn fast_path_and_release() {
        let a = Admission::new(2);
        let p1 = a.acquire("a", 1).await;
        let p2 = a.acquire("a", 1).await;
        assert_eq!(a.load(), (2, 0));
        let a2 = Arc::clone(&a);
        let waiter = tokio::spawn(async move { a2.acquire("b", 1).await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(a.load(), (2, 1));
        drop(p1);
        let p3 = waiter.await.unwrap();
        assert_eq!(a.load(), (2, 0));
        drop((p2, p3));
        assert_eq!(a.load(), (0, 0));
    }

    #[tokio::test]
    async fn cancelled_waiters_do_not_leak_slots() {
        let a = Admission::new(1);
        let p = a.acquire("a", 1).await;
        for _ in 0..10 {
            let r = tokio::time::timeout(Duration::from_millis(5), a.acquire("b", 1)).await;
            assert!(r.is_err());
        }
        drop(p);
        assert_eq!(a.load(), (0, 0));
        let _p = tokio::time::timeout(Duration::from_secs(1), a.acquire("c", 1))
            .await
            .expect("slot free");
    }

    #[tokio::test]
    async fn the_queue_alternates_between_tenants() {
        let a = Admission::new(1);
        let hold = a.acquire("noisy", 1).await;
        let order = Arc::new(Mutex::new(vec![]));
        let mut tasks = vec![];
        // The noisy tenant's backlog queues first, then one request of b.
        for i in 0..10 {
            let (a, order) = (Arc::clone(&a), Arc::clone(&order));
            tasks.push(tokio::spawn(async move {
                let _p = a.acquire("noisy", 1).await;
                order.lock().unwrap().push(format!("n{i}"));
            }));
            tokio::task::yield_now().await;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
        let (a2, o2) = (Arc::clone(&a), Arc::clone(&order));
        tasks.push(tokio::spawn(async move {
            let _p = a2.acquire("b", 1).await;
            o2.lock().unwrap().push("b".into());
        }));
        tokio::time::sleep(Duration::from_millis(10)).await;
        drop(hold);
        for t in tasks {
            t.await.unwrap();
        }
        let order = order.lock().unwrap();
        let b = order.iter().position(|x| x == "b").unwrap();
        assert!(b <= 2, "b let in at {b}: {order:?}");
    }

    /// The quiet tenant's p99 over 50 requests, with 64 noisy flooders or none.
    async fn quiet_p99(flooders: usize) -> Duration {
        const SERVICE: Duration = Duration::from_millis(4);
        let a = Admission::new(4);
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let mut flood = vec![];
        for _ in 0..flooders {
            let (a, stop) = (Arc::clone(&a), Arc::clone(&stop));
            flood.push(tokio::spawn(async move {
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    let _p = a.acquire("noisy", 1).await;
                    tokio::time::sleep(SERVICE).await;
                }
            }));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
        let mut lat = vec![];
        for _ in 0..50 {
            let t = Instant::now();
            {
                let _p = a.acquire("quiet", 1).await;
                tokio::time::sleep(SERVICE).await;
            }
            lat.push(t.elapsed());
        }
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        for f in flood {
            f.await.unwrap();
        }
        assert_eq!(a.load(), (0, 0));
        lat.sort();
        lat[lat.len() * 99 / 100]
    }

    /// The exit criterion in miniature: a tenant flooding the node does not
    /// raise another tenant's p99 beyond a few service times. The service time
    /// is measured (timers are coarse on some CI machines), not assumed.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_flood_does_not_raise_another_tenants_p99() {
        let alone = quiet_p99(0).await;
        let flooded = quiet_p99(64).await;
        // FIFO would put each request behind ~60 others: ~16 service times.
        assert!(
            flooded < alone * 6,
            "quiet p99 {flooded:?} under a flood, {alone:?} alone"
        );
    }
}
