//! A writer that fails a write the peer doesn't make room for in time.
//!
//! The timer runs only while a write, flush or shutdown is blocked, and
//! restarts on the next blocked call after any progress, so a slow peer that
//! keeps reading never trips it, however large the write. A peer that stops
//! reading does, and the caller then drops the connection instead of waiting
//! on it forever (which also pins whatever the waiting tasks hold).

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use tokio::io::AsyncWrite;
use tokio::time::{Instant, Sleep};

#[derive(Debug)]
pub(crate) struct WriteTimeout<W> {
    inner: W,
    timeout: Option<Duration>,
    /// Created on the first blocked write, then reset: one allocation per
    /// connection, and none at all without a timeout or if nothing blocks.
    sleep: Option<Pin<Box<Sleep>>>,
    /// Whether `sleep` is counting down for the write blocked now.
    armed: bool,
}

impl<W> WriteTimeout<W> {
    /// `None` passes every call straight through.
    pub(crate) fn new(inner: W, timeout: Option<Duration>) -> Self {
        Self {
            inner,
            timeout,
            sleep: None,
            armed: false,
        }
    }

    /// Change the timeout; takes effect from the next blocked write.
    pub(crate) fn set_timeout(&mut self, timeout: Option<Duration>) {
        self.timeout = timeout;
        self.armed = false;
    }

    /// Account for one poll of the inner writer: disarm on progress, arm on
    /// the first `Pending`, and fail once the timer runs out.
    ///
    /// The timer measures how long the peer has not made room, not how long
    /// one write future waited. A caller that abandons a blocked write (a
    /// `select!` that picked another branch) and writes again later keeps
    /// the deadline from the first block, on purpose: if the peer had read
    /// meanwhile, the new write would get through and disarm the timer. Only
    /// a peer that is still not reading reaches the old deadline.
    fn check<T>(&mut self, cx: &mut Context<'_>, poll: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        let Some(timeout) = self.timeout else {
            return poll;
        };

        if poll.is_ready() {
            self.armed = false;
            return poll;
        }

        let deadline = Instant::now() + timeout;
        let sleep = self
            .sleep
            .get_or_insert_with(|| Box::pin(tokio::time::sleep_until(deadline)));

        if !self.armed {
            sleep.as_mut().reset(deadline);
            self.armed = true;
        }

        ready!(sleep.as_mut().poll(cx));

        self.armed = false;
        Poll::Ready(Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "peer did not read for the write timeout",
        )))
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for WriteTimeout<W> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let poll = Pin::new(&mut self.inner).poll_write(cx, buf);
        self.check(cx, poll)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let poll = Pin::new(&mut self.inner).poll_write_vectored(cx, bufs);
        self.check(cx, poll)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let poll = Pin::new(&mut self.inner).poll_flush(cx);
        self.check(cx, poll)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let poll = Pin::new(&mut self.inner).poll_shutdown(cx);
        self.check(cx, poll)
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncWriteExt;

    use super::*;

    #[tokio::test]
    async fn blocked_write_times_out() {
        // A pipe with a tiny buffer whose reader never reads.
        let (w, _r) = tokio::io::duplex(16);
        let mut w = WriteTimeout::new(w, Some(Duration::from_millis(50)));

        let err = w.write_all(&[0; 64]).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
    }

    #[tokio::test]
    async fn abandoned_write_does_not_fail_a_later_one_after_peer_reads() {
        use tokio::io::AsyncReadExt;

        let (w, mut r) = tokio::io::duplex(16);
        let mut w = WriteTimeout::new(w, Some(Duration::from_millis(50)));

        // Blocks with the timer armed, then the caller gives up on it.
        let abandoned = tokio::time::timeout(Duration::from_millis(10), w.write_all(&[0; 64]));
        assert!(abandoned.await.is_err());

        // Past the old deadline, the peer drains the pipe: the next write
        // goes through instead of failing on the stale timer.
        tokio::time::sleep(Duration::from_millis(100)).await;
        let mut buf = [0; 16];
        r.read_exact(&mut buf).await.unwrap();

        w.write_all(&[0; 8]).await.unwrap();
    }

    #[tokio::test]
    async fn slow_reader_that_keeps_reading_does_not() {
        use tokio::io::AsyncReadExt;

        let (w, mut r) = tokio::io::duplex(16);
        let mut w = WriteTimeout::new(w, Some(Duration::from_millis(50)));

        // Drains 16 bytes every 30 ms: the whole write takes far longer than
        // the timeout, but no single wait does.
        let reader = tokio::spawn(async move {
            let mut buf = [0; 16];
            let mut total = 0;
            while total < 256 {
                tokio::time::sleep(Duration::from_millis(30)).await;
                total += r.read(&mut buf).await.unwrap();
            }
        });

        w.write_all(&[0; 256]).await.unwrap();
        reader.await.unwrap();
    }
}
