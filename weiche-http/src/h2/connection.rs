//! a worker-local HTTP/2 connection shared by its active streams.
use super::{Capacity, Side, Stream, output::Output};
use bytes::Bytes;
use http_body::Frame;
use http_kit_h2::{
    Error, StreamId,
    proto::{ProtoConn, ProtoEvent},
};
use std::{
    cell::{Cell, OnceCell, RefCell},
    collections::HashMap,
    rc::{Rc, Weak},
};
use tokio::sync::Notify;

/// stream operations run synchronously on the same worker as the driver.
/// only the protocol machine owns HTTP/2 stream state and window counters.
pub struct Connection<S: Side> {
    pub proto: RefCell<ProtoConn<S>>,
    pub dirty: Notify,
    pub writable: Notify,
    /// stop streams at once and retain the result until the driver flushes GOAWAY.
    pub terminal: OnceCell<Result<(), Error>>,
    /// capacity seen by the upstream pool on its last unsuccessful lookup.
    pub waiting: Cell<Option<Capacity>>,
    pub streams: RefCell<HashMap<StreamId, Weak<Stream<S>>>>,
    pub output: RefCell<Output>,
}

impl<S: Side> Connection<S> {
    pub fn new(proto: ProtoConn<S>, limit: usize) -> Self {
        Self {
            proto: RefCell::new(proto),
            dirty: Notify::new(),
            writable: Notify::new(),
            terminal: OnceCell::new(),
            waiting: Cell::new(None),
            streams: RefCell::default(),
            output: RefCell::new(Output::new(limit)),
        }
    }

    /// keep control frames in wire order with DATA, even when an operation
    /// fails after queuing a reset or GOAWAY.
    pub fn update<T>(&self, f: impl FnOnce(&mut ProtoConn<S>) -> T) -> T {
        let mut proto = self.proto.borrow_mut();
        let result = f(&mut proto);
        if proto.has_pending_send() {
            self.output
                .borrow_mut()
                .encode(&self.dirty, |out| proto.drain_control(out));
        }
        result
    }

    /// submit one DATA frame at a time so both the codec window and the
    /// encoded byte budget can stop a large upload.
    pub fn try_data(
        &self,
        id: StreamId,
        data: &mut Bytes,
        end: bool,
    ) -> Result<bool, Error> {
        const HEADER: usize = 9;
        let mut output = self.output.borrow_mut();
        let mut proto = self.proto.borrow_mut();
        loop {
            // an empty END_STREAM needs a frame header but no window credit.
            let room = output.room::<S>();
            if room < HEADER {
                return Ok(false);
            }
            let len = data
                .len()
                .min(room - HEADER)
                .min(proto.peer_max_frame_size())
                .min(proto.send_window(id));
            if len == 0 && !data.is_empty() {
                return Ok(false);
            }
            let mut chunk = data.split_to(len);
            output.encode(&self.dirty, |out| {
                proto.encode_data(id, &mut chunk, end && data.is_empty(), out)
            })?;
            if data.is_empty() {
                return Ok(true);
            }
        }
    }

    /// hold the last upload through its own batch, even on a retired endpoint.
    /// later streams can keep the output busy indefinitely.
    pub async fn flush_upload(&self) {
        let (start, count) = {
            let output = self.output.borrow();
            (output.completed, output.outstanding())
        };
        while self.output.borrow().completed.wrapping_sub(start) < count {
            self.writable.notified().await;
        }
    }

    pub fn flushed(&self) {
        self.output.borrow_mut().flushed();
        self.writable.notify_waiters();
    }

    pub fn close(&self, result: Result<(), Error>) {
        if self.terminal.set(result).is_err() {
            return;
        }
        for stream in self.streams.borrow().values().filter_map(Weak::upgrade) {
            stream.stop(Error::ConnectionClosed);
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
                    self.update(|proto| {
                        proto.release_recv_capacity(stream_id, data.len())
                    });
                }
            }
            Trailers { stream_id, trailers } => {
                if let Some(stream) = self.stream(stream_id) {
                    stream.push(Frame::trailers(trailers), true);
                }
            }
            StreamReset { stream_id, reason } => {
                if let Some(stream) = self.stream(stream_id) {
                    stream.stop(Error::StreamReset(reason));
                }
            }
            StreamError { stream_id, error } => {
                if let Some(stream) = self.stream(stream_id) {
                    stream.stop(error);
                }
            }
            SendWindowAvailable { stream_id: Some(id) } => {
                if let Some(stream) = self.stream(id) {
                    stream.writable.notify_waiters();
                }
            }
            SendWindowAvailable { stream_id: None } => self.writable.notify_waiters(),
            GoAway { rejected_streams, .. } => {
                for id in rejected_streams {
                    if let Some(stream) = self.stream(id) {
                        stream.stop(Error::RequestRejected);
                    }
                }
            }
            PrefaceComplete | Request { .. } => {}
            // continue is generated at the downstream hop before reading its upload.
            InformationalResponse { .. } => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{super::super::batch::Batch, *};
    use bytes::BytesMut;
    use http::{Request, Response};
    use http_kit_h2::{ClientConfig, ServerConfig};
    use std::time::Instant;

    #[test]
    fn only_responses_can_stage_bounded_data_during_a_write() {
        let now = Instant::now();
        let client =
            Connection::new(ProtoConn::new_client(&ClientConfig::default(), now), 4096);
        let request = Request::post("https://example.test/").body(()).unwrap();
        let id = client
            .update(|p| p.open_request(&request.into_parts().0, Some(1), false))
            .unwrap();
        let mut head = Batch::default();
        client.output.borrow_mut().begin(&mut head);

        // a busy upstream must block both new requests and the current upload.
        let mut upload = Bytes::from_static(b"!");
        assert!(matches!(client.capacity(), Capacity::Blocked));
        assert!(!client.try_data(id, &mut upload, true).unwrap());
        assert_eq!(upload, "!");

        let mut input = BytesMut::new();
        for part in head.parts() {
            input.extend_from_slice(part);
        }
        let mut proto = ProtoConn::new_server(&ServerConfig::default(), now);
        while proto.poll_recv(&mut input, now).unwrap().is_some() {}
        let server = Connection::new(proto, 16);
        let (response, _) = Response::new(()).into_parts();
        server
            .update(|p| p.send_response(id, &response, Some(8), false, None))
            .unwrap();
        let mut headers = Batch::default();
        server.output.borrow_mut().begin(&mut headers);

        // with HEADERS still in flight, one nine-byte frame header leaves
        // seven bytes for DATA. the eighth must wait for the next batch.
        let mut body = Bytes::from_static(b"abcdefgh");
        assert!(!server.try_data(id, &mut body, true).unwrap());
        assert_eq!(body, "h");
        server.flushed();
        let mut first = Batch::default();
        server.output.borrow_mut().begin(&mut first);
        // the final byte can now queue without modifying the in-flight frame.
        assert!(server.try_data(id, &mut body, true).unwrap());
        assert_eq!(&first.parts().concat()[9..], b"abcdefg");
    }
}
