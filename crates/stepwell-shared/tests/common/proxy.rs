//! A proxy in front of a database that counts what passes through it and can lose an answer.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Time in which further data of the client belongs to the same round trip.
const COLLECT: Duration = Duration::from_millis(5);

#[derive(Default)]
struct Counts {
    received: AtomicU64,
    round_trips: AtomicU64,
    /// Round trip whose answer is lost, or zero.
    lost: AtomicU64,
}

/// Counts for all connections through the proxy.
#[derive(Clone)]
pub struct Proxy {
    /// Address of the server, with the port of the proxy.
    pub url: String,
    counts: Arc<Counts>,
}

/// What has passed since the last call.
#[derive(Clone, Copy, Debug, Default)]
pub struct Passed {
    /// Bytes that the database has sent.
    pub received: u64,
    /// How often the client has sent something and waited for the answer.
    pub round_trips: u64,
}

impl Proxy {
    /// Listens on a free port. `url` is the address of a server, such as `mysql://root@host:3306`.
    pub async fn start(url: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (front, host) = url.rsplit_once('@').unwrap();
        let counts = Arc::new(Counts::default());
        let proxy = Self {
            url: format!("{front}@127.0.0.1:{port}"),
            counts: counts.clone(),
        };
        let host = host.trim_end_matches('/').to_owned();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = TcpStream::connect(&host).await.unwrap();
                tokio::spawn(forward(client, server, counts.clone()));
            }
        });
        proxy
    }

    /// Returns the counts and starts again from zero.
    pub fn take(&self) -> Passed {
        self.counts.lost.store(0, Ordering::SeqCst);
        Passed {
            received: self.counts.received.swap(0, Ordering::SeqCst),
            round_trips: self.counts.round_trips.swap(0, Ordering::SeqCst),
        }
    }

    /// Starts to count from zero, and closes the connection instead of returning the answer of the
    /// round trip with this number.
    pub fn lose(&self, round_trip: u64) {
        self.take();
        self.counts.lost.store(round_trip, Ordering::SeqCst);
    }
}

async fn forward(mut client: TcpStream, mut server: TcpStream, counts: Arc<Counts>) {
    client.set_nodelay(true).unwrap();
    server.set_nodelay(true).unwrap();
    let (mut question, mut answer) = (vec![0; 1 << 16], vec![0; 1 << 16]);
    let mut is_answered = true;
    let mut trip = 0;
    loop {
        tokio::select! {
            read = client.read(&mut question) => {
                let Ok(count @ 1..) = read else { return };
                let mut data = question[..count].to_vec();
                // A client can send the statements of one round trip in several parts.
                while let Ok(Ok(count @ 1..)) =
                    tokio::time::timeout(COLLECT, client.read(&mut question)).await
                {
                    data.extend_from_slice(&question[..count]);
                }
                if std::mem::replace(&mut is_answered, false) {
                    trip = counts.round_trips.fetch_add(1, Ordering::SeqCst) + 1;
                }
                if server.write_all(&data).await.is_err() {
                    return;
                }
            }
            read = server.read(&mut answer) => {
                let Ok(count @ 1..) = read else { return };
                is_answered = true;
                counts.received.fetch_add(count as u64, Ordering::SeqCst);
                if trip == counts.lost.load(Ordering::SeqCst) && trip > 0 {
                    return;
                }
                if client.write_all(&answer[..count]).await.is_err() {
                    return;
                }
            }
        }
    }
}
