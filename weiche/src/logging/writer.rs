//! fairly drain all producer queues and batch complete JSON lines.
use super::super::proxy::http::access::Clock;
use super::{Logs, output::Output};
use std::{
    sync::atomic::Ordering::{Acquire, Relaxed, SeqCst},
    thread,
};

/// give each worker a turn before returning to a continuously full queue.
const QUANTUM: usize = 32;
/// flush early for large requests, without splitting an individual JSON record.
const BATCH: usize = 64 * 1024;

/// count only records from batches accepted in full by stdout.
#[derive(Default)]
struct Batch {
    bytes: Vec<u8>,
    operational: u64,
    access: u64,
}

impl Batch {
    /// never report errors through this sink or retry a partially written batch.
    fn flush(&mut self, logs: &Logs, stdout: &mut Output) {
        if stdout.write(&self.bytes, &logs.stopping).is_err() {
            logs.write_errors.fetch_add(1, Relaxed);
        } else {
            logs.operational_written.fetch_add(self.operational, Relaxed);
            logs.access_written.fetch_add(self.access, Relaxed);
        }
        self.operational = 0;
        self.access = 0;
        self.bytes.clear();
    }
}

/// keep a reusable output buffer and sleep only after a completely idle round.
pub fn run(logs: &Logs, mut stdout: Output) {
    let mut batch = Batch {
        bytes: Vec::with_capacity(BATCH),
        ..Batch::default()
    };
    let mut clock = Clock::default();
    loop {
        // only a full empty round after the stop request proves that all
        // records published by the joined producers have been drained.
        let stopping = logs.stopping.load(Acquire);
        let mut busy = false;
        for _ in 0..QUANTUM {
            let Some(line) = logs.operational.events.pop() else { break };
            busy = true;
            batch.bytes.extend_from_slice(&line);
            batch.operational += 1;
            if batch.bytes.len() >= BATCH {
                batch.flush(logs, &mut stdout);
            }
        }
        for queue in logs.access.iter().filter_map(|slot| slot.get()) {
            for _ in 0..QUANTUM {
                let Some(event) = queue.events.pop() else { break };
                busy = true;
                event.write(&mut clock, &mut batch.bytes);
                batch.access += 1;
                if batch.bytes.len() >= BATCH {
                    batch.flush(logs, &mut stdout);
                }
            }
        }
        if !batch.bytes.is_empty() {
            batch.flush(logs, &mut stdout);
        }
        if !busy {
            if stopping {
                return;
            }
            // publish idle before the final scan. either a producer has
            // already queued work or it will see idle and wake the writer.
            logs.idle.store(true, SeqCst);
            if !logs.stopping.load(Acquire)
                && logs.operational.events.is_empty()
                && logs
                    .access
                    .iter()
                    .filter_map(|slot| slot.get())
                    .all(|q| q.events.is_empty())
            {
                thread::park();
            }
            logs.idle.store(false, SeqCst);
        }
    }
}
