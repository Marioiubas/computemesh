//! Sends large new input files to a few workers at a time.
//!
//! When many workers need the same new files, they share the coordinator's
//! link and all of them wait until the end. Served two at a time, the first
//! ones start much sooner and the last one usually hardly later. That holds only if
//! two workers fill the link. So the coordinator measures: it starts with one
//! worker, adds the next, and lets in more as long as more workers make the
//! total faster. Measurements are in
//! `docs/design/worker-to-worker-transfer.md`.
//!
//! A turn belongs to a worker and lasts until its data connections close.
//! It counts only while something is sent. Waiting is only ever an
//! optimisation: whoever may not or need not wait is served at once, as in
//! 1.6.
//!
//! [`State`] decides and knows neither sockets nor the clock; [`Turns`] does
//! the waiting.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::sync::watch;
use tracing::debug;

use crate::protocol::{Lease, WorkerId};

/// Workers served at a time unless configured otherwise.
pub const DEFAULT_INPUT_WORKERS: usize = 2;
/// Requests for less than this are served at once.
pub const MIN_WAIT_BYTES: u64 = 8 * 1024 * 1024;
/// Longest total wait of one task. Workers give up on a silent coordinator
/// after 120 s, so this must stay well below that.
pub const MAX_WAIT: Duration = Duration::from_secs(60);
/// Connections that may wait; the rest is served at once.
const MAX_WAITING: usize = crate::hub::MAX_DATA_CONNS / 2;
/// How often a waiting connection looks again, besides being woken.
const TICK: Duration = Duration::from_millis(100);
/// A worker counts for this long after a file: it may ask for the next one.
const PAUSE: Duration = Duration::from_millis(100);
/// The start of a file says nothing about speed, because it only fills
/// buffers. Measuring starts after this many bytes, or this long.
const WARM_UP_BYTES: u64 = 4 * 1024 * 1024;
const WARM_UP: Duration = Duration::from_secs(1);
/// How long to measure before deciding whether the link has room: at least
/// this many seconds and bytes, or on slow links this many seconds.
const WINDOW: f64 = 0.5;
const WINDOW_BYTES: f64 = 8e6;
const WINDOW_MAX: f64 = 2.0;
/// If added workers clearly bring at least this part of what each one before
/// them got, the link has room, and twice as many are tried, or four times
/// if that already helped once.
const CLEAR: f64 = 0.75;
/// If they bring this part, and the next windows agree, half as many more are
/// tried. The first added worker says little: one alone may not fill a link
/// that two do fill. On such a Wi-Fi link the second brought 0.1 to 0.6.
const SCALES: f64 = 0.4;
/// Above this total (bytes per second) that is clear enough: the link is
/// faster than gigabit, which carries 118 MB/s, and one worker alone is
/// usually held back by something else.
const FAST_LINK: f64 = 160e6;
/// If the total falls to this part of its best, slower workers have the turns
/// now, and more are tried.
const DROPPED: f64 = 0.7;
/// Added workers may stay if they make the total this much faster.
const HELPS: f64 = 1.15;
/// If more workers did not help, they are tried again after this long, as
/// long as some wait: one bad moment of the link must not decide for good.
/// Each time in vain doubles the pause.
const TRY_AGAIN: Duration = Duration::from_secs(20);
const TRY_AGAIN_MAX: Duration = Duration::from_secs(320);
/// Such a try ends after this long, if too few workers are left to measure.
const TRY_ENDS: Duration = Duration::from_secs(10);
/// A worker is slow if it gets less than this part of what the others get on
/// average, over this many seconds of sending, and less than this many bytes
/// per second. Workers faster than [`FAST_LINK`] are left out, as they may be
/// on the coordinator's machine.
const SLOW: f64 = 0.25;
const SLOW_RATE: f64 = 8e6;
const SLOW_WINDOW: f64 = 2.0;
/// A slow worker keeps its files coming but gives up its turn, and does not
/// wait for this long.
const REMEMBER_SLOW: Duration = Duration::from_secs(600);

/// Bytes sent, and the seconds it took.
#[derive(Debug, Default, Clone, Copy)]
struct Meter {
    bytes: f64,
    secs: f64,
}

impl Meter {
    fn rate(self) -> f64 {
        self.bytes / self.secs
    }
}

/// A file being sent.
#[derive(Debug)]
struct Send {
    id: u64,
    start: Instant,
    bytes: u64,
    warm: bool,
}

#[derive(Debug)]
struct Holder {
    id: u64,
    worker: WorkerId,
    /// Connections of the worker that share the turn.
    conns: usize,
    sends: Vec<Send>,
    /// When the last file ended, or the turn began.
    idle_since: Instant,
    meter: Meter,
    /// Its speed when it was last judged.
    rate: Option<f64>,
}

impl Holder {
    fn is_active(&self, now: Instant) -> bool {
        !self.sends.is_empty() || now.saturating_duration_since(self.idle_since) < PAUSE
    }

    fn is_warm(&self) -> bool {
        self.sends.iter().any(|s| s.warm)
    }
}

/// What is known about the link: a number of workers and what they got
/// together.
#[derive(Debug, Clone, Copy)]
enum Link {
    Unknown,
    /// More workers than these are being tried.
    Trying(usize, f64),
    /// More workers than now do not help. With the total now (an average) and
    /// at its best, and if known that of fewer workers, to go on comparing:
    /// one window can mislead.
    Full {
        now: f64,
        best: f64,
        fewer: Option<(usize, f64)>,
    },
}

#[derive(Debug, PartialEq, Eq)]
enum Answer {
    /// Send now, holding the turn with this id if there is one.
    Go(Option<u64>),
    /// Ask again with this ticket.
    Wait(u64),
}

#[derive(Debug)]
struct State {
    /// 0: no turns.
    limit: usize,
    /// Do not measure; exactly `limit` workers.
    fixed: bool,
    last_id: u64,
    holders: Vec<Holder>,
    /// First come, first served: ticket and worker.
    queue: VecDeque<(u64, WorkerId)>,
    /// Workers that do not wait, and until when.
    slow: HashMap<WorkerId, Instant>,
    /// How long tasks have waited so far.
    waited: HashMap<Lease, Duration>,
    link: Link,
    /// Workers served at a time right now.
    allowed: usize,
    /// All holders together, while as many are active as allowed.
    meter: Meter,
    last_tick: Option<Instant>,
    /// While the link is full: when to try more again. During such a try:
    /// when to give it up.
    try_at: Option<Instant>,
    /// How long to wait before the next one.
    pause: Duration,
}

impl State {
    fn new(limit: usize, fixed: bool) -> Self {
        Self {
            limit,
            fixed,
            last_id: 0,
            holders: Vec::new(),
            queue: VecDeque::new(),
            slow: HashMap::new(),
            waited: HashMap::new(),
            link: Link::Unknown,
            allowed: if fixed { limit } else { 1 },
            meter: Meter::default(),
            last_tick: None,
            try_at: None,
            pause: TRY_AGAIN,
        }
    }

    fn next_id(&mut self) -> u64 {
        self.last_id += 1;
        self.last_id
    }

    fn active(&self, now: Instant) -> usize {
        self.holders.iter().filter(|h| h.is_active(now)).count()
    }

    /// Asks for a turn, with the ticket of an earlier [`Answer::Wait`].
    fn ask(&mut self, now: Instant, worker: WorkerId, ticket: Option<u64>) -> Answer {
        self.tick(now);
        if self.limit == 0 || self.slow.get(&worker).is_some_and(|until| now < *until) {
            return Answer::Go(None);
        }
        if let Some(h) = self.holders.iter_mut().find(|h| h.worker == worker) {
            h.conns += 1;
            return Answer::Go(Some(h.id));
        }
        let active = self.active(now);
        if active == 0 && self.queue.is_empty() && !self.fixed {
            // Other workers, maybe at another time: measure anew.
            (self.link, self.allowed) = (Link::Unknown, 1);
            self.meter = Meter::default();
            (self.try_at, self.pause) = (None, TRY_AGAIN);
        }
        let first = match self.queue.front() {
            None => true,
            Some((t, _)) => ticket == Some(*t),
        };
        if first && active < self.allowed {
            let id = self.next_id();
            self.holders.push(Holder {
                id,
                worker,
                conns: 1,
                sends: Vec::new(),
                idle_since: now,
                meter: Meter::default(),
                rate: None,
            });
            return Answer::Go(Some(id));
        }
        if let Some(t) = ticket {
            return Answer::Wait(t);
        }
        if self.queue.len() >= MAX_WAITING {
            return Answer::Go(None);
        }
        let t = self.next_id();
        self.queue.push_back((t, worker));
        Answer::Wait(t)
    }

    fn leave_queue(&mut self, ticket: u64) {
        self.queue.retain(|(t, _)| *t != ticket);
    }

    fn holds(&self, id: u64) -> bool {
        self.holders.iter().any(|h| h.id == id)
    }

    /// One connection stops sharing turn `id`. A turn that was taken away is
    /// left alone.
    fn release(&mut self, now: Instant, id: u64) {
        self.tick(now);
        if let Some(i) = self.holders.iter().position(|h| h.id == id) {
            self.holders[i].conns -= 1;
            if self.holders[i].conns == 0 {
                self.holders.remove(i);
            }
        }
    }

    fn start_send(&mut self, now: Instant, id: u64) -> u64 {
        self.tick(now);
        let send = self.next_id();
        if let Some(h) = self.holders.iter_mut().find(|h| h.id == id) {
            h.sends.push(Send {
                id: send,
                start: now,
                bytes: 0,
                warm: false,
            });
        }
        send
    }

    fn sent(&mut self, now: Instant, id: u64, send: u64, n: usize) {
        self.tick(now);
        let counts = self.active(now) == self.allowed;
        let Some(h) = self.holders.iter_mut().find(|h| h.id == id) else {
            return;
        };
        let Some(s) = h.sends.iter_mut().find(|s| s.id == send) else {
            return;
        };
        s.bytes += n as u64;
        if s.warm {
            h.meter.bytes += n as f64;
            if counts {
                self.meter.bytes += n as f64;
            }
        }
        s.warm |= s.bytes >= WARM_UP_BYTES;
    }

    fn end_send(&mut self, now: Instant, id: u64, send: u64) {
        self.tick(now);
        if let Some(h) = self.holders.iter_mut().find(|h| h.id == id) {
            h.sends.retain(|s| s.id != send);
            h.idle_since = now;
        }
    }

    /// Accounts for the time since the last call. Every change goes through
    /// here first, so nothing changed in between.
    fn tick(&mut self, now: Instant) {
        let last = self.last_tick.replace(now).unwrap_or(now);
        let secs = now.saturating_duration_since(last).as_secs_f64();
        let warm = self.holders.iter_mut().filter(|h| h.is_warm());
        let warm = warm.map(|h| h.meter.secs += secs).count();
        // Not while more are active, after trying more: they get less each.
        if self.active(now) == self.allowed {
            self.meter.secs += secs * warm as f64;
        }
        for s in self.holders.iter_mut().flat_map(|h| &mut h.sends) {
            // Also for a worker that does not receive anything.
            s.warm |= now.saturating_duration_since(s.start) >= WARM_UP;
        }
        self.judge_workers(now);
        let secs = self.meter.secs / self.allowed.max(1) as f64;
        let enough = secs >= WINDOW && self.meter.bytes >= WINDOW_BYTES;
        if !self.fixed && (enough || secs >= WINDOW_MAX) {
            let tried = matches!(self.link, Link::Trying(..));
            self.judge_link();
            match self.link {
                Link::Full { .. } if tried => self.try_later(now),
                Link::Full { .. } => {}
                _ => (self.try_at, self.pause) = (None, TRY_AGAIN),
            }
        }
        if self.try_at.is_some_and(|at| now >= at) {
            self.try_again(now);
        }
    }

    fn try_later(&mut self, now: Instant) {
        self.try_at = Some(now + self.pause);
        self.pause = (2 * self.pause).min(TRY_AGAIN_MAX);
    }

    /// Tries more workers although they did not help before, or ends that.
    fn try_again(&mut self, now: Instant) {
        match self.link {
            Link::Full { now: total, .. } => {
                let mut waiting: Vec<_> = self.queue.iter().map(|(_, w)| *w).collect();
                waiting.sort_unstable();
                waiting.dedup();
                if waiting.is_empty() {
                    return;
                }
                let k = self.allowed;
                self.link = Link::Trying(k, total);
                // Exactly as many as there will be, or it could not be measured.
                // Those let in by an earlier try may still be here.
                self.allowed = (k + k.min(waiting.len()))
                    .max(self.active(now))
                    .min(crate::hub::MAX_DATA_CONNS);
                self.try_at = Some(now + TRY_ENDS);
            }
            Link::Trying(k, total) => {
                self.link = Link::Full {
                    now: total,
                    best: total,
                    fewer: None,
                };
                self.allowed = k;
                self.try_later(now);
            }
            Link::Unknown => return,
        }
        self.meter = Meter::default();
    }

    /// Decides how many workers are served at a time from now on.
    fn judge_link(&mut self) {
        let k = self.allowed;
        let total = self.meter.rate() * k as f64;
        self.meter = Meter::default();
        let more = |k: usize| if k < self.limit { self.limit } else { 2 * k };
        // What each added worker brought, as part of what each of the `j`
        // before got.
        let gain = |total: f64, (j, before): (usize, f64)| {
            (total - before) / (k - j) as f64 / (before / j as f64)
        };
        let clear = |total: f64, fewer: (usize, f64)| {
            gain(total, fewer) >= if total >= FAST_LINK { SCALES } else { CLEAR }
        };
        (self.link, self.allowed) = match self.link {
            Link::Unknown => (Link::Trying(k, total), more(k)),
            Link::Trying(j, before) if clear(total, (j, before)) => {
                let more = if j < self.limit { more(k) } else { 4 * k };
                (Link::Trying(k, total), more)
            }
            Link::Trying(j, before) if total >= HELPS * before || k == self.limit => {
                let fewer = Some((j, before));
                (
                    Link::Full {
                        now: total,
                        best: total,
                        fewer,
                    },
                    k,
                )
            }
            Link::Trying(j, before) => {
                let link = Link::Full {
                    now: before,
                    best: before,
                    fewer: None,
                };
                (link, j.max(self.limit))
            }
            Link::Full { now, best, fewer } => {
                let now = 0.7 * now + 0.3 * total;
                let best = best.max(now);
                match fewer {
                    // Also if nobody receives anything.
                    _ if now <= DROPPED * best => (Link::Trying(k, now), more(k)),
                    Some(f) if clear(now, f) => (Link::Trying(k, now), more(k)),
                    Some(f) if gain(now, f) >= SCALES => (Link::Trying(k, now), k + k.div_ceil(2)),
                    _ => (Link::Full { now, best, fewer }, k),
                }
            }
        };
        self.allowed = self.allowed.min(crate::hub::MAX_DATA_CONNS);
        debug!(
            workers = k,
            mb_per_s = total / 1e6,
            next = self.allowed,
            "speed of large inputs"
        );
    }

    /// Takes the turn of a worker that is much slower than the others.
    fn judge_workers(&mut self, now: Instant) {
        let speed = |h: &Holder| (h.meter.secs >= WINDOW).then(|| h.meter.rate()).or(h.rate);
        for i in 0..self.holders.len() {
            if self.holders[i].meter.secs < SLOW_WINDOW {
                continue;
            }
            let rate = self.holders[i].meter.rate();
            let others: Vec<f64> = (self.holders.iter().enumerate())
                .filter(|(j, h)| *j != i && h.is_active(now))
                .filter_map(|(_, h)| speed(h))
                .filter(|speed| *speed < FAST_LINK)
                .collect();
            let h = &mut self.holders[i];
            h.rate = Some(rate);
            h.meter = Meter::default();
            // Not a number, and so never more, if there are no others.
            let average = others.iter().sum::<f64>() / others.len() as f64;
            if rate < SLOW_RATE && rate < SLOW * average {
                debug!(
                    worker = h.worker,
                    mb_per_s = rate / 1e6,
                    "slow, does not wait for inputs"
                );
                let worker = h.worker;
                self.slow.retain(|_, until| now < *until);
                self.slow.insert(worker, now + REMEMBER_SLOW);
            }
        }
        let slow = &self.slow;
        self.holders
            .retain(|h| !slow.get(&h.worker).is_some_and(|until| now < *until));
    }
}

/// Hands out the turns. See the module documentation.
pub struct Turns {
    state: Mutex<State>,
    /// Wakes the waiting connections when a turn may be free.
    changed: watch::Sender<()>,
    on: bool,
}

impl Turns {
    /// Serves `limit` workers at a time, or more while the link has room
    /// (0: all at once). With `fixed`, never more.
    pub fn new(limit: usize, fixed: bool) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State::new(limit, fixed)),
            changed: watch::Sender::new(()),
            on: limit > 0,
        })
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// False if everyone is served at once.
    pub fn is_on(&self) -> bool {
        self.on
    }

    /// Connections waiting for a turn right now.
    pub fn waiting(&self) -> usize {
        self.lock().queue.len()
    }

    /// Forgets how long a task that ended has waited.
    pub fn forget(&self, lease: Lease) {
        self.lock().waited.remove(&lease);
    }

    /// Waits until `worker` may be sent a large file. Returns its turn, or
    /// `None` if it is served without one: turns are off, it is slow, too
    /// many wait already, its task has waited [`MAX_WAIT`] in total, or
    /// `may_wait`, asked again and again, says no.
    pub async fn wait(
        self: &Arc<Self>,
        worker: WorkerId,
        lease: Lease,
        may_wait: impl Fn() -> bool,
    ) -> Option<Turn> {
        /// Leaves the queue however the wait ends, also if it is dropped.
        struct Queued<'a> {
            turns: &'a Turns,
            lease: Lease,
            ticket: Option<u64>,
            start: Instant,
        }
        impl Drop for Queued<'_> {
            fn drop(&mut self) {
                if let Some(t) = self.ticket {
                    let mut st = self.turns.lock();
                    st.leave_queue(t);
                    if st.waited.len() >= 10_000 {
                        // Only leases that ended during their wait stay here.
                        st.waited.clear();
                    }
                    *st.waited.entry(self.lease).or_default() += self.start.elapsed();
                    drop(st);
                    self.turns.changed.send_replace(());
                }
            }
        }
        let start = Instant::now();
        let waited = self.lock().waited.get(&lease).copied();
        let left = MAX_WAIT.saturating_sub(waited.unwrap_or_default());
        let mut changed = self.changed.subscribe();
        let mut queued = Queued {
            turns: self,
            lease,
            ticket: None,
            start,
        };
        loop {
            changed.borrow_and_update();
            if !may_wait() {
                return None;
            }
            match self.lock().ask(Instant::now(), worker, queued.ticket) {
                Answer::Go(id) => {
                    return id.map(|id| Turn {
                        turns: self.clone(),
                        id,
                    })
                }
                Answer::Wait(ticket) => queued.ticket = Some(ticket),
            }
            let left = left.saturating_sub(start.elapsed());
            if left.is_zero() {
                return None;
            }
            let _ = tokio::time::timeout(TICK.min(left), changed.changed()).await;
        }
    }
}

/// A connection's share of its worker's turn, given back on drop.
pub struct Turn {
    turns: Arc<Turns>,
    id: u64,
}

impl Turn {
    /// False once the turn was taken away.
    pub fn is_valid(&self) -> bool {
        self.turns.lock().holds(self.id)
    }

    /// Call before sending a file; the result counts what is sent.
    pub fn sending(&self) -> Sending<'_> {
        let send = self.turns.lock().start_send(Instant::now(), self.id);
        Sending { turn: self, send }
    }
}

impl Drop for Turn {
    fn drop(&mut self) {
        self.turns.lock().release(Instant::now(), self.id);
        self.turns.changed.send_replace(());
    }
}

/// A file being sent during a [`Turn`].
pub struct Sending<'a> {
    turn: &'a Turn,
    send: u64,
}

impl Sending<'_> {
    pub fn sent(&self, n: usize) {
        let mut st = self.turn.turns.lock();
        st.sent(Instant::now(), self.turn.id, self.send, n);
    }
}

impl Drop for Sending<'_> {
    fn drop(&mut self) {
        let mut st = self.turn.turns.lock();
        st.end_send(Instant::now(), self.turn.id, self.send);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    fn go(a: Answer) -> u64 {
        match a {
            Answer::Go(Some(id)) => id,
            a => panic!("no turn: {a:?}"),
        }
    }

    fn wait(a: Answer) -> u64 {
        match a {
            Answer::Wait(t) => t,
            a => panic!("does not wait: {a:?}"),
        }
    }

    /// A turn that is being used.
    fn busy(s: &mut State, now: Instant, worker: WorkerId) -> u64 {
        let id = go(s.ask(now, worker, None));
        s.start_send(now, id);
        id
    }

    #[test]
    fn turns_go_round_first_come_first_served() {
        let (mut s, t) = (State::new(2, true), Instant::now());
        let a = busy(&mut s, t, 1);
        let b = busy(&mut s, t, 2);
        let c = wait(s.ask(t, 3, None));
        let d = wait(s.ask(t, 4, None));
        // Asking again changes nothing, and nobody jumps the queue.
        assert_eq!(s.ask(t, 3, Some(c)), Answer::Wait(c));
        s.release(t, b);
        assert_eq!(s.ask(t, 4, Some(d)), Answer::Wait(d));
        let e = wait(s.ask(t, 5, None));
        go(s.ask(t, 3, Some(c)));
        s.leave_queue(c);
        assert_eq!(s.ask(t, 4, Some(d)), Answer::Wait(d));
        s.release(t, a);
        go(s.ask(t, 4, Some(d)));
        s.leave_queue(d);
        s.leave_queue(e);
        assert_eq!((s.queue.len(), s.holders.len()), (0, 2));
    }

    #[test]
    fn a_worker_shares_one_turn_between_its_connections() {
        let (mut s, t) = (State::new(1, true), Instant::now());
        let a = busy(&mut s, t, 1);
        let c = wait(s.ask(t, 2, None));
        assert_eq!(go(s.ask(t, 1, None)), a, "even while others wait");
        s.release(t, a);
        assert_eq!(s.ask(t, 2, Some(c)), Answer::Wait(c));
        s.release(t, a);
        go(s.ask(t, 2, Some(c)));
        // A late release of the old turn does not end the new one.
        s.release(t, a);
        assert_eq!(s.holders.len(), 1);
    }

    /// While a worker checks and stores its files, others are served, and it
    /// goes on with its next file without waiting again.
    #[test]
    fn a_turn_counts_only_while_something_is_sent() {
        let (mut s, t) = (State::new(1, true), Instant::now());
        let a = go(s.ask(t, 1, None));
        let send = s.start_send(t, a);
        let c = wait(s.ask(t, 2, None));
        s.end_send(t, a, send);
        assert_eq!(s.ask(t + PAUSE - MS, 2, Some(c)), Answer::Wait(c));
        go(s.ask(t + PAUSE, 2, Some(c)));
        s.leave_queue(c);
        assert!(s.holds(a));
    }

    #[test]
    fn off_and_a_full_queue_mean_no_waiting() {
        let (mut s, t) = (State::new(0, false), Instant::now());
        for w in 0..10 {
            assert_eq!(s.ask(t, w, None), Answer::Go(None));
        }
        let mut s = State::new(1, true);
        busy(&mut s, t, 0);
        for w in 1..=MAX_WAITING as u64 {
            wait(s.ask(t, w, None));
        }
        assert_eq!(s.ask(t, 99, None), Answer::Go(None));
        assert_eq!(s.queue.len(), MAX_WAITING);
    }

    #[tokio::test]
    async fn waiting_ends_when_a_turn_is_free_or_the_wait_is_not_allowed() {
        let turns = Turns::new(1, true);
        let a = turns.wait(1, 1, || true).await.unwrap();
        let sending = a.sending();
        assert!(a.is_valid());
        // Not allowed to wait: served without a turn, nothing left behind.
        assert!(turns.wait(2, 2, || false).await.is_none());
        assert_eq!(turns.waiting(), 0);
        // A dropped wait leaves the queue, and its time counts.
        for _ in 0..2 {
            let w = turns.wait(2, 2, || true);
            assert!(tokio::time::timeout(20 * MS, w).await.is_err());
        }
        assert_eq!(turns.waiting(), 0);
        assert!(turns.lock().waited[&2] >= 40 * MS);
        turns.forget(2);
        assert!(turns.lock().waited.is_empty());
        // A task that has used up its wait is served at once.
        turns.lock().waited.insert(3, MAX_WAIT);
        assert!(turns.wait(3, 3, || true).await.is_none());
        let t = turns.clone();
        let b = tokio::spawn(async move { t.wait(2, 2, || true).await });
        while turns.waiting() == 0 {
            tokio::task::yield_now().await;
        }
        drop(sending);
        drop(a);
        assert!(b.await.unwrap().is_some());
        assert_eq!(turns.waiting(), 0);
    }

    // ------------------------------------------------ simulated network

    /// Workers that each download `files` files of `mb` MB at the same time.
    struct Net {
        /// Speed of the coordinator's link, MB/s.
        link: f64,
        /// Speed of each worker's own link.
        workers: Vec<f64>,
        mb: f64,
        files: usize,
        /// How long a worker checks and stores a file.
        store: f64,
        /// The link changes by up to this part, every 0.1 s.
        noise: f64,
        /// From when to when the link carries only 40 MB/s.
        dip: std::ops::Range<f64>,
    }

    /// The speed of a worker beside the coordinator.
    const LOCAL: f64 = f64::INFINITY;

    /// Splits `link` evenly between those who can take more.
    fn share(link: f64, want: &[f64]) -> Vec<f64> {
        let mut got = vec![0.0; want.len()];
        let mut left = link;
        let mut open: Vec<usize> = (0..want.len()).filter(|i| want[*i] > 0.0).collect();
        while !open.is_empty() && left > 1e-9 {
            let part = left / open.len() as f64;
            for i in &open {
                let more = part.min(want[*i] - got[*i]);
                got[*i] += more;
                left -= more;
            }
            open.retain(|i| want[*i] - got[*i] > 1e-9);
        }
        got
    }

    impl Net {
        /// When each worker has all its files, sorted, in seconds.
        fn run(&self, limit: usize) -> Vec<f64> {
            const STEP: f64 = 0.01;
            /// What the system takes before anything is on the wire, MB.
            const BUFFER: f64 = 3.0;
            #[derive(Default, Clone)]
            struct W {
                ticket: Option<u64>,
                turn: Option<u64>,
                asked: bool,
                send: Option<u64>,
                to_send: f64,
                buffered: f64,
                file: usize,
                storing: f64,
                done: Option<f64>,
            }
            let t0 = Instant::now();
            let mut s = State::new(limit, false);
            let mut random = 12345u64;
            let mut link = self.link;
            let mut ws = vec![W::default(); self.workers.len()];
            for step in 0..200_000 {
                let secs = step as f64 * STEP;
                let now = t0 + Duration::from_secs_f64(secs);
                if step % 10 == 0 {
                    random = random
                        .wrapping_mul(6364136223846793005)
                        .wrapping_add(1442695040888963407);
                    let r = (random >> 33) as f64 / (1u64 << 31) as f64;
                    let full = if self.dip.contains(&secs) {
                        40.0
                    } else {
                        self.link
                    };
                    link = full * (1.0 + self.noise * (2.0 * r - 1.0));
                }
                for (i, w) in ws.iter_mut().enumerate() {
                    if w.done.is_some() {
                        continue;
                    }
                    if !w.asked && step % 10 == 0 {
                        match s.ask(now, i as u64, w.ticket) {
                            Answer::Wait(t) if secs < 60.0 => w.ticket = Some(t),
                            a => {
                                w.ticket.take().into_iter().for_each(|t| s.leave_queue(t));
                                w.asked = true;
                                w.to_send = self.mb;
                                if let Answer::Go(Some(id)) = a {
                                    w.turn = Some(id);
                                    w.send = Some(s.start_send(now, id));
                                }
                            }
                        }
                    }
                    let n = w.to_send.min(BUFFER - w.buffered);
                    if w.asked && n > 0.0 {
                        w.to_send -= n;
                        w.buffered += n;
                        if let (Some(id), Some(send)) = (w.turn, w.send) {
                            s.sent(now, id, send, (n * 1e6) as usize);
                            if w.to_send <= 0.0 {
                                s.end_send(now, id, send);
                                w.send = None;
                            }
                        }
                    }
                    if w.asked && w.to_send <= 0.0 && w.buffered <= 1e-9 {
                        w.storing += STEP;
                        if w.storing >= self.store {
                            (w.storing, w.file) = (0.0, w.file + 1);
                            if w.file == self.files {
                                w.done = Some(secs);
                                w.turn.into_iter().for_each(|id| s.release(now, id));
                            } else {
                                w.to_send = self.mb;
                                w.send = w.turn.map(|id| s.start_send(now, id));
                            }
                        }
                    }
                }
                if ws.iter().all(|w| w.done.is_some()) {
                    assert!(s.holders.is_empty() && s.queue.is_empty());
                    let mut done: Vec<f64> = ws.iter().map(|w| w.done.unwrap()).collect();
                    done.sort_by(f64::total_cmp);
                    return done;
                }
                let want: Vec<f64> = (ws.iter().zip(&self.workers))
                    .map(|(w, speed)| match speed {
                        // On the coordinator's machine: not on the link.
                        &LOCAL => 0.0,
                        speed => w.buffered.min(speed * STEP),
                    })
                    .collect();
                for (w, speed) in ws.iter_mut().zip(&self.workers) {
                    if *speed == LOCAL {
                        w.buffered = 0.0;
                    }
                }
                for (w, n) in ws.iter_mut().zip(share(link * STEP, &want)) {
                    w.buffered -= n;
                }
            }
            panic!("not done");
        }
    }

    fn net(link: f64, workers: Vec<f64>, mb: f64) -> Net {
        Net {
            link,
            workers,
            mb,
            files: 1,
            store: 0.05,
            noise: 0.0,
            dip: 0.0..0.0,
        }
    }

    fn mean(v: &[f64]) -> f64 {
        v.iter().sum::<f64>() / v.len() as f64
    }

    /// The point of it all: two workers fill the link.
    #[test]
    fn if_two_workers_fill_the_link_the_first_ones_are_done_sooner() {
        for (name, n) in [
            ("4 on gigabit", net(118.0, vec![118.0; 4], 500.0)),
            ("8 on gigabit", net(118.0, vec![118.0; 8], 500.0)),
            ("4 on Wi-Fi", net(72.0, vec![58.0; 4], 150.0)),
            ("4 on a slow link", net(12.0, vec![118.0; 4], 100.0)),
            (
                "many files",
                Net {
                    files: 20,
                    ..net(118.0, vec![118.0; 4], 30.0)
                },
            ),
        ] {
            let (all, two) = (n.run(0), n.run(2));
            println!("{name}: {all:.1?} -> {two:.1?}");
            let last = all.len() - 1;
            assert!(two[0] < 0.65 * all[0], "{name}: first {two:?}, was {all:?}");
            assert!(two[last] < 1.05 * all[last] + 0.5, "{name}: {two:?}");
        }
    }

    /// Trying more workers in vain, or a noisy link, must not end with all of
    /// them being served at once.
    #[test]
    fn on_average_files_arrive_much_sooner_if_the_link_is_full() {
        let mut slow_first = vec![118.0; 12];
        slow_first[0] = 5.0;
        for (name, n) in [
            ("30 at 55 MB/s", net(118.0, vec![55.0; 30], 1000.0)),
            ("8 at 55 MB/s", net(118.0, vec![55.0; 8], 1000.0)),
            ("slow one first", net(118.0, slow_first, 500.0)),
            (
                "noisy gigabit",
                Net {
                    noise: 0.3,
                    ..net(118.0, vec![118.0; 8], 500.0)
                },
            ),
            (
                "noisy Wi-Fi",
                Net {
                    noise: 0.3,
                    ..net(72.0, vec![58.0; 8], 300.0)
                },
            ),
            ("5 MB/s", net(5.0, vec![118.0; 8], 50.0)),
        ] {
            let (all, two) = (mean(&n.run(0)), mean(&n.run(2)));
            println!("{name}: mean {all:.1} -> {two:.1}");
            assert!(two < 0.85 * all, "{name}: mean {two}, was {all}");
        }
    }

    /// The link has room for all, but not for a moment, maybe just when more
    /// workers are tried.
    #[test]
    fn one_bad_moment_of_the_link_does_not_decide_for_good() {
        // With 5, 8 and 12 workers, those let in by the first try are more
        // than the next one would allow.
        for (workers, limit) in [(8, 2), (5, 2), (8, 3), (12, 1)] {
            for (secs, from) in (0..24).map(|i| ([0.5, 1.0, 2.0][i % 3], i as f64 * 0.25)) {
                let n = Net {
                    dip: from..from + secs,
                    ..net(1000.0, vec![20.0; workers], 1000.0)
                };
                let (all, few) = (n.run(0)[workers - 1], n.run(limit)[workers - 1]);
                assert!(
                    few < all + TRY_AGAIN.as_secs_f64() + 5.0,
                    "{workers} workers, limit {limit}, {secs} s from {from}: {few}, was {all}"
                );
            }
        }
    }

    /// `n` workers want files all the time, over a link that two fill. Those
    /// let in to try more leave again after it, or already at its start.
    /// Returns when each try began and how long it took, in seconds.
    fn tries_on_a_full_link(n: usize, leave_early: bool) -> Vec<(f64, f64)> {
        let (mut s, t) = (State::new(2, false), Instant::now());
        let mut tickets = vec![None; n];
        let mut turns: Vec<Option<(u64, u64)>> = vec![None; n];
        let mut tries = Vec::new();
        let mut began = None;
        for step in 0..12_000 {
            let secs = step as f64 * TICK.as_secs_f64();
            let now = t + TICK * step;
            s.tick(now);
            let trying = s.allowed > 2;
            for w in 0..n {
                if turns[w].is_some() {
                    continue;
                }
                if trying && leave_early {
                    tickets[w].take().into_iter().for_each(|t| s.leave_queue(t));
                    continue;
                }
                match s.ask(now, w as u64, tickets[w]) {
                    Answer::Wait(ticket) => tickets[w] = Some(ticket),
                    Answer::Go(id) => {
                        tickets[w].take().into_iter().for_each(|t| s.leave_queue(t));
                        let id = id.unwrap();
                        turns[w] = Some((id, s.start_send(now, id)));
                    }
                }
            }
            let part = 10_000_000 / turns.iter().flatten().count();
            for (id, send) in turns.iter().flatten() {
                s.sent(now, *id, *send, part);
            }
            match began {
                None if s.allowed > 2 => began = Some(secs),
                Some(from) if s.allowed == 2 => {
                    tries.push((from, secs - from));
                    began = None;
                    for (id, send) in turns.iter_mut().skip(2).filter_map(Option::take) {
                        s.end_send(now, id, send);
                        s.release(now, id);
                    }
                }
                _ => {}
            }
        }
        assert!(began.is_none(), "{n}: still trying");
        tries
    }

    #[test]
    fn trying_again_in_vain_is_short_and_becomes_rare() {
        assert_eq!(tries_on_a_full_link(2, false), [], "nobody waits");
        for (n, leave_early) in [(3, false), (4, false), (10, false), (4, true)] {
            let tries = tries_on_a_full_link(n, leave_early);
            println!("{n} {leave_early}: {tries:.1?}");
            // In 1200 s: after 20, 40, 80, 160, 320 and 320 s.
            assert!((4..=6).contains(&tries.len()), "{n}: {tries:?}");
            for (i, (from, took)) in tries.iter().enumerate() {
                let limit = if leave_early { 10.5 } else { 3.0 };
                assert!(*took < limit, "{n}: {tries:?}");
                let pause = (TRY_AGAIN * (1 << i)).min(TRY_AGAIN_MAX).as_secs_f64();
                let before = i.checked_sub(1).map_or(0.0, |i| tries[i].0 + tries[i].1);
                assert!(from - before >= pause - 0.2, "{n}: {tries:?}");
            }
        }
    }

    /// Two workers that receive nothing at all.
    #[test]
    fn stalled_workers_do_not_block_the_others() {
        let (mut s, t) = (State::new(2, false), Instant::now());
        busy(&mut s, t, 1);
        let b = wait(s.ask(t, 2, None));
        let mut now = t;
        let mut c = None;
        let mut second = false;
        while now < t + Duration::from_secs(12) {
            now += TICK;
            if !second {
                if let Answer::Go(Some(id)) = s.ask(now, 2, Some(b)) {
                    s.leave_queue(b);
                    s.start_send(now, id);
                    second = true;
                }
            } else {
                match s.ask(now, 3, c) {
                    Answer::Wait(ticket) => c = Some(ticket),
                    Answer::Go(id) => return assert!(id.is_some()),
                }
            }
        }
        panic!("the third worker still waits: {s:?}");
    }

    /// And if they do not, nobody may pay for it.
    #[test]
    fn if_two_workers_do_not_fill_the_link_more_are_let_in() {
        let mut one_slow = vec![118.0; 5];
        one_slow[0] = 5.0;
        let mut two_slow = vec![118.0; 6];
        (two_slow[0], two_slow[1]) = (5.0, 5.0);
        let mut one_local = vec![118.0; 5];
        one_local[0] = LOCAL;
        let mut slower_later = vec![21.0; 13];
        slower_later[0] = 60.0;
        let mut slower_later_2 = vec![31.0; 14];
        (slower_later_2[0], slower_later_2[1]) = (118.0, 118.0);
        for (name, n) in [
            ("1 at 60, 12 at 21 MB/s", net(118.0, slower_later, 500.0)),
            ("2 at 118, 12 at 31 MB/s", net(118.0, slower_later_2, 500.0)),
            ("one local", net(118.0, one_local, 500.0)),
            ("10 on 100 Mbit ports", net(118.0, vec![12.0; 10], 1000.0)),
            ("6 on 100 Mbit ports", net(118.0, vec![12.0; 6], 50.0)),
            ("8 at 30 MB/s", net(118.0, vec![30.0; 8], 1000.0)),
            ("30 at 5 MB/s", net(118.0, vec![5.0; 30], 9.0)),
            ("4 at 45 MB/s", net(118.0, vec![45.0; 4], 500.0)),
            ("4 on 10 gigabit", net(1200.0, vec![400.0; 4], 500.0)),
            ("16 on 10 gigabit", net(1200.0, vec![118.0; 16], 500.0)),
            ("one slow", net(118.0, one_slow, 200.0)),
            ("two slow", net(118.0, two_slow, 200.0)),
            (
                "slow disks",
                Net {
                    store: 3.0,
                    files: 3,
                    ..net(118.0, vec![118.0; 4], 300.0)
                },
            ),
        ] {
            let (all, two) = (n.run(0), n.run(2));
            println!("{name}: {all:.1?} -> {two:.1?}");
            let last = all.len() - 1;
            // Finding out takes longest with many slow workers.
            assert!(two[last] < 1.1 * all[last] + 5.5, "{name}: {two:?}");
        }
    }
}
