//! drive the HTTP/1 codec on a worker-local socket.
mod client;
mod incoming;

use super::{
    super::{config::RuntimeConfig, io::Io},
    batch::Batch,
};
use anyhow::Context as _;
use bytes::{Buf, Bytes, BytesMut};
pub use client::Reply;
use http::{HeaderMap, HeaderValue, Method, Request, Response, header};
use http_body::Body;
use http_body_util::BodyExt;
use http_kit_h1::{
    Error, Limits, ParseError,
    proto::{self, BodyDecoder, BodyEncoder, BodyKind, RequestInfo},
};
pub use incoming::Incoming;
use std::{
    cell::RefCell,
    future::poll_fn,
    io::{self, IoSlice},
    pin::{Pin, pin},
    rc::Rc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

/// apply the worker's header limits on both sides of the proxy.
pub fn limits(config: &RuntimeConfig) -> Limits {
    let mut limits = Limits::default();
    limits.max_headers = config.http_max_headers;
    limits.max_head_size = config.http_max_buffer;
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
#[derive(Clone)]
pub struct Socket(Rc<RefCell<State>>);

/// preserve read-ahead across message boundaries and protocol switches.
struct State {
    io: Io,
    buf: BytesMut,
    limits: Limits,
    decoder: BodyDecoder,
}

impl State {
    /// read into the codec's buffer without holding a borrow across a yield.
    fn poll_more(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<usize>> {
        self.buf.reserve(8192);
        pin!(self.io.read_buf(&mut self.buf)).poll(cx)
    }
}

impl Socket {
    pub fn new(io: Io, limits: Limits) -> Self {
        Self(Rc::new(RefCell::new(State {
            io,
            buf: BytesMut::new(),
            limits,
            decoder: BodyDecoder::new(BodyKind::Empty),
        })))
    }

    /// a dropped, partially consumed message cannot be followed by another head.
    pub fn finished(&self) -> bool {
        self.0.borrow().decoder.is_done()
    }

    /// wait for the first byte of a message, including pipelined data.
    pub async fn readable(&self) -> io::Result<bool> {
        if !self.0.borrow().buf.is_empty() {
            return Ok(true);
        }
        Ok(self.more().await? != 0)
    }

    async fn more(&self) -> io::Result<usize> {
        poll_fn(|cx| self.0.borrow_mut().poll_more(cx)).await
    }

    /// stage teardown after an early reply (RFC 9112 §9.6). dropping a TCP
    /// socket with unread uploads can reset the connection before the client
    /// receives the response. never compete with a live body for reads.
    pub async fn close(mut self, grace: Duration) -> io::Result<()> {
        self.shutdown().await?;
        if !self.finished() && Rc::get_mut(&mut self.0).is_some() {
            let mut sink = tokio::io::sink();
            let _ = stellio::time::timeout(grace, tokio::io::copy(&mut self, &mut sink))
                .await;
        }
        Ok(())
    }

    /// reject malformed heads before exposing anything to routing.
    pub async fn request(
        &mut self,
    ) -> io::Result<Option<(RequestInfo, Request<Incoming>)>> {
        loop {
            let parsed = {
                let State { buf, limits, .. } = &mut *self.0.borrow_mut();
                proto::parse_request_head(buf, limits)
            };
            match parsed {
                Ok(Some(mut head)) => {
                    normalize_length(&mut head.parts.headers);
                    let info = head.info();
                    let body = self.incoming(head.body);
                    if head.expect_continue
                        && !body.is_end_stream()
                        && self.0.borrow().buf.is_empty()
                    {
                        self.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await?;
                        self.flush().await?;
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
            self.write_all(response.as_bytes()).await?;
            self.flush().await?;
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
        self.write_all(&buf).await?;
        self.flush().await?;
        self.write_body(plan.encoder, body).await?;
        Ok(plan.keep_alive)
    }

    /// keep at most one body frame in flight. the encoder supplies framing slices.
    pub async fn write_body<B>(
        &mut self,
        mut encoder: BodyEncoder,
        mut body: B,
    ) -> anyhow::Result<()>
    where
        B: Body<Data = Bytes> + Unpin,
        B::Error: Into<anyhow::Error>,
    {
        if !encoder.sends_body() {
            return Ok(());
        }
        let mut batch = Batch::default();
        while !body.is_end_stream() {
            let Some(frame) = body.frame().await else { break };
            match frame.map_err(Into::into)?.into_data() {
                Ok(data) => encoder.data(data, &mut batch.parts)?,
                Err(frame) => {
                    if let Ok(mut trailers) = frame.into_trailers() {
                        super::wire::strip_hop_headers(&mut trailers);
                        match encoder.trailers(&trailers) {
                            Ok(bytes) => batch.parts.push(bytes),
                            // only chunked HTTP/1 bodies can carry a trailer section.
                            Err(Error::TrailersNotChunked) => {}
                            Err(error) => return Err(error.into()),
                        }
                    }
                    break;
                }
            }
            batch.write(self).await.context(WriteFailure)?;
        }
        batch.parts.extend(encoder.finish()?);
        if !batch.is_empty() {
            batch.write(self).await.context(WriteFailure)?;
        }
        Ok(())
    }
}

impl AsyncRead for Socket {
    /// a tunnel owns all bytes beyond the HTTP handshake.
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        dst: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let mut state = self.0.borrow_mut();
        if state.buf.is_empty() {
            return Pin::new(&mut state.io).poll_read(cx, dst);
        }
        let n = dst.remaining().min(state.buf.len());
        dst.put_slice(&state.buf[..n]);
        state.buf.advance(n);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Socket {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0.borrow_mut().io).poll_write(cx, data)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0.borrow_mut().io).poll_write_vectored(cx, data)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.borrow().io.is_write_vectored()
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0.borrow_mut().io).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0.borrow_mut().io).poll_shutdown(cx)
    }
}
