//! fairly drain all producer queues and batch complete JSON lines.
use super::super::proxy::http::access::Clock;
use super::{Logs, output::Output};
use std::{
    sync::atomic::Ordering::{Acquire, Relaxed},
    thread,
    time::Duration,
};

/// give each worker a turn before returning to a continuously full queue.
const QUANTUM: usize = 32;
/// flush early for large requests, without splitting an individual JSON record.
const BATCH: usize = 64 * 1024;

/// keep a reusable output buffer and sleep only after a completely idle round.
pub fn run(logs: &Logs, mut stdout: Output) {
    let mut batch = Vec::with_capacity(BATCH);
    let mut clock = Clock::default();
    loop {
        // only a full empty round after the stop request proves that all
        // records published by the joined producers have been drained.
        let stopping = logs.stopping.load(Acquire);
        let mut busy = false;
        for _ in 0..QUANTUM {
            let Some(line) = logs.operational.events.pop() else { break };
            busy = true;
            batch.extend_from_slice(&line);
            if batch.len() >= BATCH {
                flush(logs, &mut stdout, &mut batch);
            }
        }
        for queue in logs.access.iter().filter_map(|slot| slot.get()) {
            for _ in 0..QUANTUM {
                let Some(event) = queue.events.pop() else { break };
                busy = true;
                event.write(&mut clock, &mut batch);
                if batch.len() >= BATCH {
                    flush(logs, &mut stdout, &mut batch);
                }
            }
        }
        if !batch.is_empty() {
            flush(logs, &mut stdout, &mut batch);
        }
        if !busy {
            if stopping {
                return;
            }
            thread::park_timeout(Duration::from_millis(2));
        }
    }
}

/// never report errors through this same sink or retry a partially written batch.
fn flush(logs: &Logs, stdout: &mut Output, batch: &mut Vec<u8>) {
    if stdout.write(batch, &logs.stopping).is_err() {
        logs.write_errors.fetch_add(1, Relaxed);
    }
    batch.clear();
}
