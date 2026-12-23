//! project sampled downstream counters onto the existing trace vocabulary.
use super::{Event, Flow, Recorder, Selected, driver_label};
use std::{
    collections::HashMap,
    sync::atomic::Ordering::{Acquire, Relaxed},
    time::{Duration, Instant},
};
use stellio::{Admission, RelayProgress, RelayStats, host::CpuProfile};

/// only selected TCP transfers need a timer. a short relay emits its final
/// counters on completion and a stalled relay emits no empty transfers.
pub const PERIOD: Duration = Duration::from_millis(10);

/// decision captured before upstream connect. keep network identities out of storage.
#[derive(Clone, Copy, serde::Serialize)]
pub struct Steering {
    /// time from accept to obtaining a reservation, including any handshake.
    pub accept_ns: u64,
    /// worker that accepted the connection.
    pub ingress: usize,
    /// worker that adopted the stream, including local fallbacks.
    pub owner: usize,
    /// time from reservation to adoption, including queueing.
    pub dispatch_ns: Option<u64>,
}

impl Flow {
    /// preserve the v1 byte width even if a worker was descheduled for a long time.
    fn delta(&self, event: Event, mut bytes: u64) {
        while bytes != 0 {
            let chunk = bytes.min(u32::MAX.into());
            self.record(event, chunk as usize);
            bytes -= chunk;
        }
    }
}

/// lifetime of a reservation, including the drain after task cancellation.
pub struct Release {
    /// shared sampled flow, if selected.
    flow: Flow,
    /// reservation granted on the source worker.
    start: Instant,
}

impl Drop for Release {
    /// emit a separate event because release may precede or follow the result.
    fn drop(&mut self) {
        let ns = self.start.elapsed().as_nanos() as u64;
        super::memory::release(ns);
        if let Some(selected) = &self.flow.0 {
            selected.send(Point {
                flow: selected.id,
                t_ns: selected.recorder.start.elapsed().as_nanos() as u64,
                elapsed_ns: ns,
                observation: None,
            });
        }
    }
}

/// follow a connection from the handoff through upstream setup and drain.
pub struct Activity {
    /// live counters also form the snapshot sent to storage.
    observation: Observation,
    /// last periodic research record, independent of byte sampling.
    checkpoint: Instant,
    /// sampled downstream trace.
    flow: Flow,
    /// first reservation, including inbox delay.
    start: Instant,
}

impl Activity {
    /// start accounting before the client can leave the source worker.
    pub fn new(flow: Flow, steering: Steering, start: Instant) -> (Self, Release) {
        steering.admit();
        let release = Release { flow: flow.clone(), start };
        let observation = Observation {
            steering,
            stage: "handoff",
            admission: None,
            progress: None,
            state: "cancelled",
            errno: None,
            enters: None,
            buffers: None,
        };
        (Self { observation, checkpoint: start, flow, start }, release)
    }

    /// capture handoff delay independently of the upstream handshake.
    pub fn adopted(&mut self) {
        self.observation.steering.dispatch_ns =
            Some(self.start.elapsed().as_nanos() as u64);
        self.observation.stage = "connect";
    }

    /// prefix writes share the connect deadline but have their own failure stage.
    pub fn prefix(&mut self) {
        self.observation.stage = "prefix";
    }

    /// count a failure to start the relay in the same stage as a failed transfer.
    pub fn relaying(&mut self) {
        self.observation.stage = "relay";
    }

    /// record the transport's decision without changing the caller's result.
    pub fn failed(&mut self, errno: Option<i32>, peer_closed: bool) {
        self.observation.errno = errno;
        self.observation.state = if peer_closed {
            "peer_closed"
        } else if self.observation.stage == "relay" {
            "relay_failed"
        } else {
            "setup_failed"
        };
    }

    /// a progress sample and the final completion cover disjoint byte ranges.
    fn advance(&mut self, now: RelayProgress) {
        let previous = self.observation.progress.replace(now).unwrap_or_default();
        self.flow.delta(Event::Up, now.upload - previous.upload);
        self.flow.delta(Event::Down, now.download - previous.download);
        if now.up_eof && !previous.up_eof {
            self.flow.record(Event::UpEof, 0);
        }
        if now.down_eof && !previous.down_eof {
            self.flow.record(Event::DownEof, 0);
        }
    }

    /// record physical admission only for a sampled flow.
    pub fn admitted(&mut self, admission: Admission) {
        if self.flow.0.is_some() {
            self.checkpoint = Instant::now();
            let at = self.checkpoint.duration_since(self.start).as_nanos() as u64;
            self.observation.admission = Some((admission, at));
        }
    }

    /// revoking capture also disarms sampling on long-lived transfers.
    pub fn sample_interval(&self) -> Option<Duration> {
        let selected = self.flow.0.as_ref()?;
        (selected.recorder.active.load(Acquire) == selected.generation).then_some(PERIOD)
    }

    /// byte deltas and periodic research records share one cumulative sample.
    pub fn sample(&mut self, progress: Option<RelayProgress>) {
        if let Some(progress) = progress {
            self.advance(progress);
        }
        if self.checkpoint.elapsed() >= Duration::from_secs(1) {
            self.record("active");
            self.checkpoint = Instant::now();
        }
    }

    /// the final sample includes any bytes since the last checkpoint.
    pub fn completed(&mut self, report: RelayStats) {
        self.observation.state = "ok";
        if self.flow.0.is_some() {
            self.advance(report.progress);
            self.observation.enters = Some(report.enters);
            self.observation.buffers = report.buffers.map(|[a, b]| {
                [a.shots + b.shots, a.received + b.received, a.recycled + b.recycled]
            });
        }
    }

    /// only the snapshot carries the current CPU and temporary active state.
    fn record(&self, state: &'static str) {
        let Some(selected) = &self.flow.0 else { return };
        let now = Instant::now();
        // safety: sched_getcpu has no arguments or borrowed state.
        let cpu = unsafe { libc::sched_getcpu() };
        selected.send(Point {
            flow: selected.id,
            t_ns: now.duration_since(selected.recorder.start).as_nanos() as u64,
            elapsed_ns: now.duration_since(self.start).as_nanos() as u64,
            observation: Some((cpu, Observation { state, ..self.observation })),
        });
    }
}

impl Drop for Activity {
    /// account for cancellation even in the handoff queue or during connect.
    fn drop(&mut self) {
        super::memory::finish(self.observation.state);
        self.record(self.observation.state);
    }
}

impl Selected {
    /// never send a revoked observation into the next capture generation.
    fn send(&self, point: Point) {
        let r = self.recorder;
        if r.active.load(Acquire) == self.generation
            && r.points.push((self.generation, point)).is_err()
        {
            r.missed.fetch_add(1, Relaxed);
        }
    }
}

/// one event in the research stream, joined by run and flow.
pub struct Point {
    /// process-local flow identifier.
    flow: u64,
    /// time on the v1 monotonic clock.
    t_ns: u64,
    /// time since the reservation.
    elapsed_ns: u64,
    /// issuing CPU and counters, absent on physical release.
    observation: Option<(i32, Observation)>,
}

/// measurements for active checkpoints and terminal outcomes.
#[derive(Clone, Copy)]
struct Observation {
    /// original placement.
    steering: Steering,
    /// physical admission and its nanosecond offset from the reservation.
    admission: Option<(Admission, u64)>,
    /// handoff, connect, prefix or relay.
    stage: &'static str,
    /// active, ok, peer_closed, error or cancelled.
    state: &'static str,
    /// positive Linux errno for interrupted or failed transfers when available.
    errno: Option<i32>,
    /// cumulative data and congestion indicators.
    progress: Option<RelayProgress>,
    /// shared enters during the lifetime of a successfully drained relay.
    enters: Option<u64>,
    /// receive submissions, positive reads and recycled buffers across both tiers.
    buffers: Option<[u64; 3]>,
}

impl Point {
    /// resolve CPU characteristics once per logical CPU on the storage thread.
    pub fn write(
        &self,
        run: &str,
        r: &Recorder,
        epoch: u64,
        profiles: &mut HashMap<i32, CpuProfile>,
        out: &mut Vec<u8>,
    ) {
        let row = if let Some((id, o)) = &self.observation {
            let admission = o.admission.map(|(a, _)| a);
            let relay_elapsed = o.admission.map(|(_, at)| self.elapsed_ns - at);
            let cpu = profiles
                .entry(*id)
                .or_insert_with(|| CpuProfile::read(*id as usize).unwrap_or_default());
            let p = o.progress;
            serde_json::json!({
                "v":2,"kind":"relay","run":run,"start_us":epoch,"flow":self.flow,"t_ns":self.t_ns,
                "steering":o.steering,"errno":o.errno,"stage":o.stage,
                "elapsed_ns":self.elapsed_ns,"relay_elapsed_ns":relay_elapsed,"state":o.state,"relay_strategy":admission.map(|a|driver_label(a.driver)),
                "concurrency":admission.map(|a|a.concurrency),
                "policy":"capacity","sample_every":r.every.load(Relaxed),"period_ms":PERIOD.as_millis() as u64,
                "cpu":*id,"l2_kib":cpu.l2_kib,"max_khz":cpu.max_khz,
                "upload":p.map(|s|s.upload),"download":p.map(|s|s.download),
                "up_eof":p.map(|s|s.up_eof),"down_eof":p.map(|s|s.down_eof),
                "shared_enters":o.enters,"completions":p.map(|s|s.completions),
                "read_waits":p.map(|s|s.read_waits),"write_waits":p.map(|s|s.write_waits),
                "starved":p.map(|s|s.starved),"short_sends":p.map(|s|s.short_sends),"buffers":o.buffers,
                "backpressured":p.map(|s|s.backpressured),"final":o.state == "ok",
            })
        } else {
            serde_json::json!({
                "v":2, "kind":"release","run":run,"start_us":epoch,"flow":self.flow,"t_ns":self.t_ns,
                "policy":"capacity","sample_every":r.every.load(Relaxed),"occupied_ns":self.elapsed_ns,
            })
        };
        serde_json::to_writer(&mut *out, &row).unwrap();
        out.push(b'\n');
    }
}
