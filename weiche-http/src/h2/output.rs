//! bounded, ordered output shared by the codec and the transport.
use super::{super::batch::Batch, Side};
use bytes::Bytes;
use std::mem;
use tokio::sync::Notify;

/// one batch owned by the transport and one staging area for the next write.
pub struct Output {
    pending: Vec<Bytes>,
    bytes: usize,
    limit: usize,
    writing: bool,
    /// count completed transport batches, independently of window updates.
    pub completed: u64,
}

impl Output {
    pub fn new(limit: usize) -> Self {
        Self {
            pending: Vec::new(),
            bytes: 0,
            limit,
            writing: false,
            completed: 0,
        }
    }

    /// charge everything emitted by the codec, including frame headers
    /// and any control bytes drained implicitly by encode_data.
    pub fn encode<T>(
        &mut self,
        dirty: &Notify,
        encode: impl FnOnce(&mut Vec<Bytes>) -> T,
    ) -> T {
        let start = self.pending.len();
        let result = encode(&mut self.pending);
        self.bytes += self.pending[start..].iter().map(Bytes::len).sum::<usize>();
        // the driver always inspects the queue before sleeping. only wake an
        // existing wait when the first frame arrives, never queue a self-wake.
        if start == 0 && !self.pending.is_empty() {
            dirty.notify_waiters();
        }
        result
    }

    /// a whole header block or a mandatory control frame can cross the
    /// watermark. stop reading more work until the driver takes this batch.
    pub fn full(&self) -> bool {
        self.bytes >= self.limit
    }

    /// responses can fill the next batch while the driver writes the previous
    /// one. keep upstream admission and uploads blocked until the write drains.
    pub fn room<S: Side>(&self) -> usize {
        if S::IS_CLIENT && self.writing {
            0
        } else {
            self.limit.saturating_sub(self.bytes)
        }
    }

    pub fn begin(&mut self, batch: &mut Batch) {
        if !self.writing && !self.pending.is_empty() {
            mem::swap(&mut self.pending, batch.parts());
            self.bytes = 0;
            self.writing = true;
        }
    }

    /// trailers can queue behind a batch already in flight.
    pub fn outstanding(&self) -> u64 {
        u64::from(self.writing) + u64::from(!self.pending.is_empty())
    }

    pub fn flushed(&mut self) {
        self.completed = self.completed.wrapping_add(1);
        self.writing = false;
    }
}
