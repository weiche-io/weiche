//! storage for an HTTP/2 receive half awaiting its consumer.
use bytes::{Bytes, BytesMut};
use hyper::body::Frame;
use std::{collections::VecDeque, mem};

/// keep large DATA slices zero-copy. pack smaller ones so a receive window
/// also bounds the number of queued allocations and pinned socket buffers.
#[derive(Default)]
pub struct Inbox {
    frames: VecDeque<Frame<Bytes>>,
    tail: BytesMut,
}

impl Inbox {
    pub fn push(&mut self, frame: Frame<Bytes>) {
        const BLOCK: usize = 4096;
        // keep an empty final DATA observable until the consumer polls it.
        // framing must not change behind a request already handed to HTTP/1.
        if let Some(data) = frame.data_ref()
            && !data.is_empty()
            && data.len() < BLOCK
        {
            self.tail.extend_from_slice(data);
            if self.tail.len() >= BLOCK {
                self.flush();
            }
        } else {
            // preserve wire order across small DATA, large DATA and trailers.
            self.flush();
            self.frames.push_back(frame);
        }
    }

    fn flush(&mut self) {
        if !self.tail.is_empty() {
            self.frames.push_back(Frame::data(mem::take(&mut self.tail).freeze()));
        }
    }

    /// a reader never waits for a partial block to fill.
    pub fn pop(&mut self) -> Option<Frame<Bytes>> {
        self.frames.pop_front().or_else(|| {
            (!self.tail.is_empty())
                .then(|| Frame::data(mem::take(&mut self.tail).freeze()))
        })
    }

    pub fn is_empty(&self) -> bool {
        self.frames.is_empty() && self.tail.is_empty()
    }

    pub fn unread(&self) -> usize {
        self.tail.len()
            + self
                .frames
                .iter()
                .filter_map(Frame::data_ref)
                .map(Bytes::len)
                .sum::<usize>()
    }
}
