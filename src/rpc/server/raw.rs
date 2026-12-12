//! Raw server side of a connection: the mirror of [`crate::rpc::raw`].
//!
//! [`ServerBuilder::handshake_raw`] answers a client's negotiation over any
//! `AsyncRead`/`AsyncWrite` pair and returns the two directions as frames:
//! [`RawRequests`] (`Stream` of every request, in arrival order) and
//! [`RawReplies`] (`Sink` of responses). There is no handler table, no
//! admission and no streams: the caller decides what to answer and when.
//! An exception reply carries the request's `msg_id` negated, with
//! [`RemoteException::encode`](crate::rpc::RemoteException::encode) as its
//! payload. The [`Server`](super::Server) is built on these two halves.

use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_util::{Sink, Stream};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::time::Instant;
use tokio_util::codec::{FramedRead, FramedWrite};

use crate::rpc::write_timeout::WriteTimeout;

use crate::rpc::codec::compress::{Compression, CompressionCodec};
use crate::rpc::codec::frame::{
    FrameLayout, RequestCodec, RequestFrame, ResponseCodec, ResponseFrame,
};
use crate::rpc::codec::negotiation::{Features, read_negotiation, write_negotiation};
use crate::rpc::error::{Error, Result};
use crate::rpc::server::ServerBuilder;

/// A negotiated connection, server side, split into its two directions.
/// Take it apart with
/// `let RawServerConnection { requests, replies, features, .. } = conn;`.
#[derive(Debug)]
#[non_exhaustive]
pub struct RawServerConnection<R, W> {
    /// Reads incoming requests.
    pub requests: RawRequests<R>,
    /// Writes replies.
    pub replies: RawReplies<W>,
    /// What the client offered.
    pub offer: Features,
    /// What the server replied: the features in use on this connection.
    pub features: Features,
}

/// Read half: a `Stream` of every request frame. Ends on clean EOF.
#[derive(Debug)]
pub struct RawRequests<R> {
    inner: FramedRead<R, CompressionCodec<RequestCodec>>,
}

impl<R: AsyncRead + Unpin> RawRequests<R> {
    pub(crate) fn new(read: R, layout: FrameLayout, compression: Option<Compression>) -> Self {
        let codec = CompressionCodec::new(RequestCodec::new(layout), layout, compression);

        RawRequests {
            inner: FramedRead::new(read, codec),
        }
    }
}

impl<R: AsyncRead + Unpin> Stream for RawRequests<R> {
    type Item = Result<RequestFrame>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

/// Write half: a `Sink` of response frames.
#[derive(Debug)]
pub struct RawReplies<W> {
    inner: FramedWrite<WriteTimeout<W>, CompressionCodec<ResponseCodec>>,
}

impl<W: AsyncWrite + Unpin> RawReplies<W> {
    /// `write_timeout` fails a write the peer makes no room for in time.
    pub(crate) fn new(
        write: W,
        layout: FrameLayout,
        compression: Option<Compression>,
        write_timeout: Option<Duration>,
    ) -> Self {
        let codec = CompressionCodec::new(ResponseCodec::new(layout), layout, compression);

        RawReplies {
            inner: FramedWrite::new(WriteTimeout::new(write, write_timeout), codec),
        }
    }
}

impl<W: AsyncWrite + Unpin> Sink<ResponseFrame> for RawReplies<W> {
    type Error = Error;

    fn poll_ready(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        Pin::new(&mut self.inner).poll_ready(cx)
    }

    fn start_send(mut self: Pin<&mut Self>, item: ResponseFrame) -> Result<()> {
        Pin::new(&mut self.inner).start_send(item)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_close(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Result<()>> {
        Pin::new(&mut self.inner).poll_close(cx)
    }
}

impl ServerBuilder {
    /// When the negotiation of a connection accepted now must be done by.
    pub(super) fn negotiation_deadline(&self) -> Option<Instant> {
        self.negotiation_timeout.map(|t| Instant::now() + t)
    }

    /// Answer a client's negotiation over an already-open transport and
    /// return the raw halves. Uses the builder's feature settings,
    /// `max_frame_size`, `negotiation_timeout` and `write_timeout` (for the
    /// negotiation reply and every reply after it); its handlers, memory
    /// limit and reply queue are for a [`Server`](super::Server) only. No
    /// `CONNECTION_ID` is sent, since there is no stream registry.
    ///
    /// # Errors
    ///
    /// [`Error::Protocol`] or [`Error::Closed`] if the negotiation frame is
    /// broken or missing, an I/O error, [`Error::Timeout`] if the
    /// negotiation timeout passes (it covers both the read and the reply),
    /// or [`Error::Unsupported`] for a stream connection (`STREAM_PARENT`),
    /// which is closed unanswered.
    pub async fn handshake_raw<R, W>(
        &self,
        mut read: R,
        mut write: W,
    ) -> Result<RawServerConnection<R, W>>
    where
        R: AsyncRead + Unpin,
        W: AsyncWrite + Unpin,
    {
        let deadline = self.negotiation_deadline();
        let offer = by_deadline(deadline, read_negotiation(&mut read)).await?;

        if offer.stream_parent.is_some() {
            return Err(Error::Unsupported(
                "stream connections need a Server, not the raw layer",
            ));
        }

        let (features, compression) = self.negotiate(&offer, None);

        by_deadline(
            deadline,
            write_negotiation(
                &mut WriteTimeout::new(&mut write, self.write_timeout),
                &features,
            ),
        )
        .await?;

        let layout = FrameLayout::new(&features, self.max_frame_size);

        Ok(RawServerConnection {
            requests: RawRequests::new(read, layout, compression),
            replies: RawReplies::new(write, layout, compression, self.write_timeout),
            offer,
            features,
        })
    }
}

/// Run a negotiation step (the read or the reply write) until `deadline`,
/// so both share one `negotiation_timeout`.
pub(super) async fn by_deadline<T>(
    deadline: Option<Instant>,
    step: impl Future<Output = Result<T>>,
) -> Result<T> {
    match deadline {
        Some(d) => tokio::time::timeout_at(d, step)
            .await
            .map_err(|_| Error::Timeout)?,
        None => step.await,
    }
}
