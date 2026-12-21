//! a worker-local HTTP/2 connection shared by its active streams.
use super::Stream;
use bytes::Bytes;
use http_kit_h2::{
    Error, StreamId,
    proto::{ProtoConn, ProtoEvent, Side},
};
use hyper::body::Frame;
use std::{
    cell::{Cell, RefCell},
    collections::HashMap,
    mem,
    rc::{Rc, Weak},
};
use tokio::sync::Notify;

/// stream operations run synchronously on the same worker as the driver.
/// only the protocol machine owns HTTP/2 stream state and window counters.
pub struct Connection<S: Side> {
    pub proto: RefCell<ProtoConn<S>>,
    pub dirty: Notify,
    pub writable: Notify,
    pub closed: Cell<bool>,
    pub streams: RefCell<HashMap<StreamId, Weak<Stream<S>>>>,
    output: RefCell<Vec<Bytes>>,
    queued: Cell<usize>,
    control: Cell<usize>,
    limit: usize,
}

impl<S: Side> Connection<S> {
    pub fn new(proto: ProtoConn<S>, limit: usize) -> Self {
        Self {
            proto: RefCell::new(proto),
            dirty: Notify::new(),
            writable: Notify::new(),
            closed: Cell::new(false),
            streams: RefCell::default(),
            output: RefCell::default(),
            queued: Cell::default(),
            control: Cell::default(),
            limit,
        }
    }

    /// queue control frames without passing requests to an asynchronous sender.
    pub fn update<T>(&self, f: impl FnOnce(&mut ProtoConn<S>) -> T) -> T {
        let mut proto = self.proto.borrow_mut();
        let result = f(&mut proto);
        if proto.has_pending_send() {
            self.dirty.notify_one();
        }
        result
    }

    /// bound each write batch even if the peer advertises a very large window.
    pub fn data(&self, id: StreamId, data: &mut Bytes, end: bool) -> Result<bool, Error> {
        let mut proto = self.proto.borrow_mut();
        let room = self.limit - self.queued.get();
        let len = data.len().min(room).min(proto.send_window(id));
        // an empty END_STREAM consumes no flow-control credit (RFC 9113 §6.9.1).
        if len == 0 && !data.is_empty() {
            return Ok(false);
        }
        let mut chunk = data.split_to(len);
        proto.encode_data(
            id,
            &mut chunk,
            end && data.is_empty(),
            &mut self.output.borrow_mut(),
        )?;
        self.queued.set(self.queued.get() + len);
        self.dirty.notify_one();
        Ok(data.is_empty())
    }

    /// headers and control frames have no HTTP/2 window. pause socket reads
    /// if a blocked write already has another full control batch behind it.
    pub fn buffer_control(&self) -> bool {
        let mut proto = self.proto.borrow_mut();
        if proto.has_pending_send() {
            let mut out = self.output.borrow_mut();
            let start = out.len();
            proto.drain_control(&mut out);
            let added: usize = out[start..].iter().map(Bytes::len).sum();
            self.control.set(self.control.get() + added);
        }
        self.control.get() < self.limit
    }

    /// preserve wire order between HEADERS, DATA and later control frames.
    pub fn take_output(&self, out: &mut Vec<Bytes>) {
        mem::swap(out, &mut self.output.borrow_mut());
        self.control.set(0);
        self.proto.borrow_mut().drain_control(out);
        if self.queued.replace(0) != 0 {
            self.writable.notify_waiters();
        }
    }

    pub fn close(&self) {
        if self.closed.replace(true) {
            return;
        }
        for stream in self.streams.borrow().values().filter_map(Weak::upgrade) {
            stream.fail(Error::ConnectionClosed);
        }
    }

    fn stream(&self, id: StreamId) -> Option<Rc<Stream<S>>> {
        self.streams.borrow().get(&id)?.upgrade()
    }

    /// deliver codec events to the stream waiting for them.
    pub fn dispatch(&self, event: ProtoEvent) {
        use ProtoEvent::*;
        match event {
            Response { stream_id, parts, end_stream, content_length } => {
                if let Some(stream) = self.stream(stream_id) {
                    stream.response(parts, content_length, end_stream);
                }
            }
            Data { stream_id, data, end_stream } => {
                if let Some(stream) = self.stream(stream_id) {
                    stream.push(Frame::data(data), end_stream);
                } else {
                    self.proto.borrow_mut().release_recv_capacity(stream_id, data.len());
                }
            }
            Trailers { stream_id, trailers } => {
                if let Some(stream) = self.stream(stream_id) {
                    stream.push(Frame::trailers(trailers), true);
                }
            }
            StreamReset { stream_id, reason } => {
                if let Some(stream) = self.stream(stream_id) {
                    stream.fail(Error::StreamReset(reason));
                }
            }
            StreamError { stream_id, error } => {
                if let Some(stream) = self.stream(stream_id) {
                    stream.fail(error);
                }
            }
            SendWindowAvailable { .. } => self.writable.notify_waiters(),
            GoAway { rejected_streams, .. } => {
                for id in rejected_streams {
                    if let Some(stream) = self.stream(id) {
                        stream.fail(Error::RequestRejected);
                    }
                }
            }
            PrefaceComplete | Request { .. } => {}
            // continue is generated at the downstream hop before reading its upload.
            InformationalResponse { .. } => {}
        }
    }
}
