//! Accepts connections, and closes those whose client never finishes the headers of a request.
//!
//! The timeout of hyper would also end connections between two requests. Load balancers keep such
//! connections open and use them at any time.

use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll, ready};
use std::time::Duration;

use axum::extract::connect_info::Connected;
use axum::serve::IncomingStream;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Instant, Sleep};

/// Time from the first byte of a request to the end of its headers.
const HEADERS: Duration = Duration::from_secs(30);

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    /// The next byte belongs to a new request.
    Idle,
    /// The headers of a request have begun to arrive.
    Headers(Instant),
    /// A request is handled.
    Request,
    /// HTTP/2 mixes several requests. Unfinished headers do not hold anything there.
    Http2,
}

/// What a connection is doing.
#[derive(Clone)]
pub struct Connection(Arc<Mutex<State>>);

/// A request whose headers have arrived.
pub struct Handling(Connection);

impl Connection {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(State::Idle)))
    }

    fn state(&self) -> State {
        *self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn change(&self, next: State) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if *state != State::Http2 {
            *state = next;
        }
    }

    /// Has to be called when a request arrives. The result has to be dropped before the response
    /// is sent.
    pub fn handle(&self, is_http2: bool) -> Handling {
        self.change(if is_http2 {
            State::Http2
        } else {
            State::Request
        });
        Handling(self.clone())
    }
}

impl Drop for Handling {
    fn drop(&mut self) {
        self.0.change(State::Idle);
    }
}

/// A connection with a time limit for headers.
pub struct Stream<S> {
    inner: S,
    connection: Connection,
    timer: Pin<Box<Sleep>>,
}

impl<S> Stream<S> {
    fn new(inner: S) -> Self {
        Self {
            inner,
            connection: Connection::new(),
            timer: Box::pin(tokio::time::sleep(HEADERS)),
        }
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for Stream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        buffer: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buffer.filled().len();
        if let Poll::Ready(result) = Pin::new(&mut self.inner).poll_read(context, buffer) {
            let has_begun = buffer.filled().len() > before;
            if has_begun && self.connection.state() == State::Idle {
                self.connection.change(State::Headers(Instant::now()));
            }
            return Poll::Ready(result);
        }
        let State::Headers(since) = self.connection.state() else {
            return Poll::Pending;
        };
        if self.timer.deadline() != since + HEADERS {
            self.timer.as_mut().reset(since + HEADERS);
        }
        ready!(self.timer.as_mut().poll(context));
        Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Stream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(context, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(context)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, context: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(context)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        context: &mut Context<'_>,
        parts: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write_vectored(context, parts)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

/// Accepts connections of clients.
pub struct Listener(pub TcpListener);

impl axum::serve::Listener for Listener {
    type Io = Stream<TcpStream>;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let (stream, address) = axum::serve::Listener::accept(&mut self.0).await;
        let _ = stream.set_nodelay(true);
        (Stream::new(stream), address)
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.0.local_addr()
    }
}

impl Connected<IncomingStream<'_, Listener>> for Connection {
    fn connect_info(stream: IncomingStream<'_, Listener>) -> Self {
        stream.io().connection.clone()
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    const LONG: Duration = Duration::from_hours(1);

    #[tokio::test(start_paused = true)]
    async fn only_unfinished_headers_have_a_time_limit() {
        let (mut client, server) = tokio::io::duplex(1_000);
        let mut server = Stream::new(server);
        let connection = server.connection.clone();
        let mut buffer = [0; 1_000];
        // Nothing has arrived yet.
        let idle = tokio::time::timeout(LONG, server.read(&mut buffer));
        assert!(idle.await.is_err());
        client.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        assert_ne!(server.read(&mut buffer).await.unwrap(), 0);
        // The request is handled, and afterwards the client keeps the connection.
        let handling = connection.handle(false);
        let waits = tokio::time::timeout(LONG, server.read(&mut buffer));
        assert!(waits.await.is_err());
        drop(handling);
        let idle = tokio::time::timeout(LONG, server.read(&mut buffer));
        assert!(idle.await.is_err());
        // The next request never ends, although something arrives now and then.
        let started = Instant::now();
        tokio::spawn(async move {
            loop {
                client.write_all(b"a").await.unwrap();
                tokio::time::sleep(Duration::from_secs(7)).await;
            }
        });
        let error = loop {
            if let Err(error) = server.read(&mut buffer).await {
                break error;
            }
        };
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert_eq!(started.elapsed().as_secs(), HEADERS.as_secs());
    }
}
