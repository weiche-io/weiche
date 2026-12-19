//! project sampled downstream counters onto the existing trace vocabulary.
use super::{Event, Flow, Recorder, Selected, driver_label};
use std::{
    cell::Cell,
    collections::HashMap,
    sync::atomic::Ordering::{Acquire, Relaxed},
    time::Instant,
};
use std::{io, time::Duration};
use stellio::{
    Admission, RelayPermit, RelayProgress, RelayStats, host::CpuProfile, net::TcpStream,
};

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

    /// a progress sample and the final completion cover disjoint byte ranges.
    fn advance(&self, previous: &mut RelayProgress, now: RelayProgress) {
        self.delta(Event::Up, now.upload - previous.upload);
        self.delta(Event::Down, now.download - previous.download);
        if now.up_eof && !previous.up_eof {
            self.record(Event::UpEof, 0);
        }
        if now.down_eof && !previous.down_eof {
            self.record(Event::DownEof, 0);
        }
        *previous = now;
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
    /// original admission metadata.
    pub steering: Steering,
    /// current stage, including when dropped during an await.
    pub stage: &'static str,
    /// admission to the destination ring.
    admission: Cell<Option<(Admission, Instant)>>,
    /// sampled downstream trace.
    flow: Flow,
    /// first reservation, including inbox delay.
    start: Instant,
    /// latest known cumulative counters, absent before the first observation.
    last: Cell<Option<RelayProgress>>,
    /// terminal outcome defaults to cancellation.
    state: &'static str,
    /// positive Linux errno where available.
    errno: Option<i32>,
    /// final statistics require a successful drain.
    result: Option<RelayStats>,
}

impl Activity {
    /// start accounting before the client can leave the source worker.
    pub fn new(flow: Flow, steering: Steering, start: Instant) -> (Self, Release) {
        steering.admit();
        let release = Release { flow: flow.clone(), start };
        (
            Self {
                steering,
                stage: "handoff",
                admission: Cell::new(None),
                flow,
                start,
                last: Cell::new(None),
                state: "cancelled",
                errno: None,
                result: None,
            },
            release,
        )
    }

    /// capture handoff delay independently of the upstream handshake.
    pub fn adopted(&mut self) {
        self.steering.dispatch_ns = Some(self.start.elapsed().as_nanos() as u64);
        self.stage = "connect";
    }

    /// classify a terminal error in the stage where it was observed.
    pub fn outcome(&mut self, result: io::Result<()>) -> io::Result<()> {
        match result {
            Ok(()) => {
                self.state = "ok";
                Ok(())
            }
            Err(error) => {
                self.errno = error.raw_os_error();
                if stellio::is_peer_closed(&error) {
                    self.state = "peer_closed";
                    return Ok(());
                }
                self.state =
                    if self.stage == "relay" { "relay_failed" } else { "setup_failed" };
                Err(error)
            }
        }
    }

    /// update downstream timing exactly once per observed byte.
    fn advance(&self, sample: RelayProgress) {
        let mut previous = self.last.replace(Some(sample)).unwrap_or_default();
        self.flow.advance(&mut previous, sample);
    }

    /// use the reserved slot even when tracing is disabled.
    pub async fn relay(
        &mut self,
        permit: RelayPermit,
        client: TcpStream,
        upstream: TcpStream,
    ) -> io::Result<()> {
        self.stage = "relay";
        let Some(selected) = &self.flow.0 else {
            return permit.relay(client, upstream).await.map(|_| ());
        };
        let mut checkpoint = Instant::now();
        let report = permit
            .relay_observed(
                client,
                upstream,
                PERIOD,
                |admission| self.admission.set(Some((admission, Instant::now()))),
                |sample| {
                    self.advance(sample);
                    if checkpoint.elapsed() >= Duration::from_secs(1) {
                        self.record("active");
                        checkpoint = Instant::now();
                    }
                    selected.recorder.active.load(Acquire) == selected.generation
                },
            )
            .await?;
        let mut final_sample = RelayProgress {
            upload: report.upload,
            download: report.download,
            up_eof: true,
            down_eof: true,
            completions: report.completions,
            read_waits: report.read_waits,
            write_waits: report.write_waits,
            ..Default::default()
        };
        if let Some(lanes) = &report.multishot {
            for lane in lanes {
                final_sample.starved += lane.starved;
                final_sample.short_sends += lane.short_sends;
            }
        }

        self.advance(final_sample);
        self.result = Some(report);
        Ok(())
    }

    /// keep the writer off the issuing thread.
    fn record(&self, state: &'static str) {
        let Some(selected) = &self.flow.0 else { return };
        let now = Instant::now();
        let admission = self.admission.get();
        selected.send(Point {
            flow: selected.id,
            t_ns: now.duration_since(selected.recorder.start).as_nanos() as u64,
            elapsed_ns: now.duration_since(self.start).as_nanos() as u64,
            observation: Some(Observation {
                steering: self.steering,
                admission: admission.map(|(a, _)| a),
                relay_elapsed_ns: admission
                    .map(|(_, at)| now.duration_since(at).as_nanos() as u64),
                stage: self.stage,
                state,
                errno: self.errno,
                progress: self.last.get(),
                // safety: sched_getcpu has no arguments or borrowed state.
                cpu: unsafe { libc::sched_getcpu() },
                enters: self.result.as_ref().map(|report| report.enters),
                buffers: self.result.as_ref().and_then(|r| r.multishot.as_ref()).map(
                    |[a, b]| {
                        [
                            a.shots + b.shots,
                            a.received + b.received,
                            a.recycled + b.recycled,
                        ]
                    },
                ),
            }),
        });
    }
}

impl Drop for Activity {
    /// account for cancellation even in the handoff queue or during connect.
    fn drop(&mut self) {
        super::memory::finish(self.state);
        self.record(self.state);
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
    /// absent on physical release.
    observation: Option<Observation>,
}

/// measurements for active checkpoints and terminal outcomes.
struct Observation {
    /// original placement.
    steering: Steering,
    /// physical admission if reached.
    admission: Option<Admission>,
    /// elapsed since physical admission. excludes handoff, connect and prefix.
    relay_elapsed_ns: Option<u64>,
    /// handoff, connect, prefix or relay.
    stage: &'static str,
    /// logical processor at the time of observation.
    cpu: i32,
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
        let mut row = serde_json::json!({
            "v":2, "kind":"release","run":run,"start_us":epoch,"flow":self.flow,"t_ns":self.t_ns,
            "policy":"capacity","sample_every":r.every.load(Relaxed),"occupied_ns":self.elapsed_ns,
        });
        if let Some(o) = &self.observation {
            let cpu = profiles
                .entry(o.cpu)
                .or_insert_with(|| CpuProfile::read(o.cpu as usize).unwrap_or_default());
            let p = o.progress;
            row = serde_json::json!({
                "v":2,"kind":"relay","run":run,"start_us":epoch,"flow":self.flow,"t_ns":self.t_ns,
                "steering":o.steering,"errno":o.errno,"stage":o.stage,
                "elapsed_ns":self.elapsed_ns,"relay_elapsed_ns":o.relay_elapsed_ns,"state":o.state,"relay_strategy":o.admission.map(|a|driver_label(a.driver)),
                "concurrency":o.admission.map(|a|a.concurrency),
                "policy":"capacity","sample_every":r.every.load(Relaxed),"period_ms":PERIOD.as_millis() as u64,
                "cpu":o.cpu,"l2_kib":cpu.l2_kib,"max_khz":cpu.max_khz,
                "upload":p.map(|s|s.upload),"download":p.map(|s|s.download),
                "up_eof":p.map(|s|s.up_eof),"down_eof":p.map(|s|s.down_eof),
                "shared_enters":o.enters,"completions":p.map(|s|s.completions),
                "read_waits":p.map(|s|s.read_waits),"write_waits":p.map(|s|s.write_waits),
                "starved":p.map(|s|s.starved),"short_sends":p.map(|s|s.short_sends),"buffers":o.buffers,
                "backpressured":p.map(|s|s.backpressured),"final":o.state == "ok",
            });
        }
        serde_json::to_writer(&mut *out, &row).unwrap();
        out.push(b'\n');
    }
}
