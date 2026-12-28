//! drive the HTTP/1 codec on a worker-local socket.
mod client;
mod incoming;

use super::{
    batch::Batch,
    io::{Io, Reader, Writer},
};
use anyhow::Context as _;
use bytes::{Bytes, BytesMut};
pub(crate) use client::{Reply, Upload};
use futures::FutureExt;
use http::{HeaderMap, HeaderValue, Method, Request, Response, header};
use http_body::Body;
use http_body_util::BodyExt;
use http_kit_h1::{
    Error, Limits, ParseError,
    proto::{self, BodyDecoder, BodyEncoder, BodyKind, RequestInfo},
};
pub use incoming::Incoming;
use std::{
    cell::{Cell, RefCell},
    future::poll_fn,
    io,
    rc::Rc,
    task::{Context, Poll},
};

/// apply the worker's header limits on both sides of the proxy.
pub(crate) fn limits(max_headers: usize, max_buffer: usize) -> Limits {
    let mut limits = Limits::default();
    limits.max_headers = max_headers;
    limits.max_head_size = max_buffer;
    limits
}

/// the codec has verified that every length agrees. forward a single decimal
/// value, including for HEAD and 304 where the body does not supply a length.
fn normalize_length(headers: &mut HeaderMap) {
    let mut fields = headers.get_all(header::CONTENT_LENGTH).iter();
    let Some(first) = fields.next() else { return };
    let length = match first.to_str().expect("validated decimal length").split_once(',') {
        Some((value, _)) => {
            HeaderValue::from_str(value.trim_ascii()).expect("validated decimal length")
        }
        None if fields.next().is_some() => first.clone(),
        None => return,
    };
    headers.insert(header::CONTENT_LENGTH, length);
}

/// distinguish a failed socket write from an invalid or abandoned upload.
#[derive(Debug)]
struct WriteFailure;

impl std::fmt::Display for WriteFailure {
    fn fmt(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        fmt.write_str("HTTP/1 body write failed")
    }
}

/// one reader and one writer can make progress independently on a duplex exchange.
pub struct Socket {
    /// input shared with the current message body.
    input: Rc<RefCell<Input>>,
    /// output can outlive the request head during a duplex upload.
    writer: Rc<Output>,
}

/// share the last write's state with the response reader without borrowing the upload.
struct Output {
    io: Writer,
    finishing: Cell<bool>,
}

/// preserve read-ahead across message boundaries and protocol switches.
struct Input {
    reader: Reader,
    buf: BytesMut,
    limits: Limits,
    decoder: BodyDecoder,
}

impl Input {
    /// read into the codec's buffer without holding a borrow across a yield.
    fn poll_more(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
        self.reader.receive(cx, &mut self.buf, 8192)
    }
}

impl Socket {
    pub fn new(io: Io, limits: Limits) -> Self {
        Self {
            input: Rc::new(RefCell::new(Input {
                reader: io.reader,
                buf: BytesMut::new(),
                limits,
                decoder: BodyDecoder::new(BodyKind::Empty),
            })),
            writer: Rc::new(Output { io: io.writer, finishing: Cell::new(false) }),
        }
    }

    /// a dropped, partially consumed message cannot be followed by another head.
    pub fn finished(&self) -> bool {
        self.input.borrow().decoder.is_done()
    }

    /// keep the next bytes for the parser, including pipelined data.
    pub async fn prefetch(&self) -> io::Result<bool> {
        poll_fn(|cx| self.poll_prefetch(cx)).await
    }

    /// an idle watcher and the next exchange resume the same receive.
    pub(crate) fn poll_prefetch(&self, cx: &mut Context<'_>) -> Poll<io::Result<bool>> {
        let mut input = self.input.borrow_mut();
        if !input.buf.is_empty() {
            return Poll::Ready(Ok(true));
        }
        input.poll_more(cx).map_ok(|n| n != 0)
    }

    async fn more(&self) -> io::Result<usize> {
        poll_fn(|cx| self.input.borrow_mut().poll_more(cx)).await
    }

    /// stage teardown after an early reply (RFC 9112 §9.6). dropping a TCP
    /// socket with unread uploads can reset the connection before the client
    /// receives the response. never compete with a live body for reads.
    pub async fn close(mut self) -> io::Result<()> {
        self.writer.io.shutdown().await?;
        if !self.finished() && Rc::get_mut(&mut self.input).is_some() {
            loop {
                self.input.borrow_mut().buf.clear();
                if self.more().await? == 0 {
                    break;
                }
            }
        }
        Ok(())
    }

    /// reject malformed heads before exposing anything to routing.
    pub async fn request(
        &mut self,
    ) -> io::Result<Option<(RequestInfo, Request<Incoming>)>> {
        loop {
            let parsed = {
                let Input { buf, limits, .. } = &mut *self.input.borrow_mut();
                proto::parse_request_head(buf, limits)
            };
            match parsed {
                Ok(Some(mut head)) => {
                    normalize_length(&mut head.parts.headers);
                    let info = head.info();
                    let body = self.incoming(head.body);
                    if head.expect_continue
                        && !body.is_end_stream()
                        && self.input.borrow().buf.is_empty()
                    {
                        self.writer
                            .write_bytes(Bytes::from_static(
                                b"HTTP/1.1 100 Continue\r\n\r\n",
                            ))
                            .await?;
                    }
                    return Ok(Some((info, Request::from_parts(head.parts, body))));
                }
                Ok(None) if self.more().await? != 0 => {}
                Ok(None) => return Ok(None),
                Err(error) => {
                    self.reject(error).await?;
                    return Ok(None);
                }
            }
        }
    }

    /// a framing error invalidates all subsequent bytes on this connection.
    async fn reject(&mut self, error: ParseError) -> io::Result<()> {
        if let Some(status) = error.status() {
            let response = format!(
                "HTTP/1.1 {status}\r\nconnection: close\r\ncontent-length: 0\r\n\r\n"
            );
            self.writer.write_bytes(response.into()).await?;
        }
        Ok(())
    }

    /// send one response and report whether the next request can be read.
    pub async fn respond<B>(
        &mut self,
        info: &RequestInfo,
        response: Response<B>,
        close: bool,
    ) -> anyhow::Result<bool>
    where
        B: Body<Data = Bytes> + Unpin,
        B::Error: Into<anyhow::Error>,
    {
        let (head, body) = response.into_parts();
        // the empty body of a HEAD response says nothing about the GET length.
        let length =
            if info.method == Method::HEAD { None } else { body.size_hint().exact() };
        let mut buf = BytesMut::new();
        let plan = proto::encode_response_head(
            info,
            &head,
            length,
            close || !self.finished(),
            None,
            &mut buf,
        )?;
        self.writer.write_body(plan.encoder, body, Some(buf.freeze())).await?;
        Ok(plan.keep_alive)
    }

    /// forward read-ahead first and propagate the source FIN in this direction.
    pub(crate) async fn forward(&self, destination: &Self) -> io::Result<()> {
        while self.prefetch().await? {
            let bytes = self.input.borrow_mut().buf.split().freeze();
            destination.writer.write_bytes(bytes).await?;
        }
        destination.writer.io.shutdown().await
    }
}

impl Output {
    /// keep at most one body frame in flight. the encoder supplies framing slices.
    async fn write_body<B>(
        &self,
        mut encoder: BodyEncoder,
        mut body: B,
        response_head: Option<Bytes>,
    ) -> anyhow::Result<()>
    where
        B: Body<Data = Bytes> + Unpin,
        B::Error: Into<anyhow::Error>,
    {
        if !encoder.sends_body() {
            if let Some(head) = response_head {
                self.write_bytes(head).await?;
            }
            return Ok(());
        }
        let mut batch = Batch::default();
        if let Some(head) = response_head {
            batch.parts().push(head);
        }
        while !body.is_end_stream() {
            // gather ready DATA with the response head. a streaming peer may
            // need the head before it can make the first body frame available.
            let next = if batch.is_empty() {
                body.frame().await
            } else if let Some(frame) = body.frame().now_or_never() {
                frame
            } else {
                self.write_batch(&mut batch).await?;
                body.frame().await
            };
            let Some(frame) = next else { break };
            match frame.map_err(Into::into)?.into_data() {
                Ok(data) => encoder.data(data, batch.parts())?,
                Err(frame) => {
                    if let Ok(mut trailers) = frame.into_trailers() {
                        super::wire::strip_hop_headers(&mut trailers);
                        match encoder.trailers(&trailers) {
                            Ok(bytes) => batch.parts().push(bytes),
                            // only chunked HTTP/1 bodies can carry a trailer section.
                            Err(Error::TrailersNotChunked) => {}
                            Err(error) => return Err(error.into()),
                        }
                    }
                    break;
                }
            }
            // keep the final frame with any terminating chunk. once framed, the
            // last write can complete without polling the body for more input.
            if body.is_end_stream() {
                break;
            }
            self.write_batch(&mut batch).await.context(WriteFailure)?;
        }
        batch.parts().extend(encoder.finish()?);
        if !batch.is_empty() {
            self.finishing.set(true);
            let result = self.write_batch(&mut batch).await;
            self.finishing.set(false);
            result.context(WriteFailure)?;
        }
        Ok(())
    }

    /// keep the batch alive until its final completion.
    async fn write_batch(&self, batch: &mut Batch) -> io::Result<()> {
        poll_fn(|cx| batch.poll_write(cx, &self.io)).await
    }

    /// complete one encoded head or one block of upgraded protocol data.
    async fn write_bytes(&self, bytes: Bytes) -> io::Result<()> {
        let mut batch = Batch::default();
        batch.parts().push(bytes);
        self.write_batch(&mut batch).await
    }
}
