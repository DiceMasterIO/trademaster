//! A proxy that understands enough of the PostgreSQL protocol to count round trips and to
//! break connections at an exact point.

use std::io;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

#[derive(Default)]
struct Orders {
    /// Requests that make the server answer.
    round_trips: AtomicUsize,
    /// Close the connection after the next COMMIT succeeded, without passing on the answer.
    lose_next_commit: AtomicBool,
    /// Close new connections at once, like a port forwarder without a server behind it.
    close_early: AtomicBool,
    /// From now on nothing passes on existing connections, and nobody is told.
    epoch: AtomicUsize,
}

pub struct Wire {
    /// Connection URL going through the proxy.
    pub url: String,
    orders: Arc<Orders>,
    cut: watch::Sender<()>,
}

impl Wire {
    pub async fn start(url: &str) -> Self {
        let (prefix, rest) = url.rsplit_once('@').unwrap();
        let (upstream, database) = rest.split_once('/').unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let orders = Arc::new(Orders::default());
        let (cut, _) = watch::channel(());
        let (upstream, accept, cuts) = (upstream.to_string(), orders.clone(), cut.clone());
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                if accept.close_early.load(Ordering::SeqCst) {
                    continue;
                }
                let server = TcpStream::connect(&upstream).await.unwrap();
                tokio::spawn(relay(client, server, accept.clone(), cuts.subscribe()));
            }
        });
        Self {
            url: format!("{prefix}@{address}/{database}"),
            orders,
            cut,
        }
    }

    pub fn round_trips(&self) -> usize {
        self.orders.round_trips.load(Ordering::SeqCst)
    }

    /// Closes all current connections.
    pub fn cut(&self) {
        self.cut.send(()).unwrap();
    }

    /// Starts or stops closing new connections at once.
    pub fn close_early(&self, closing: bool) {
        self.orders.close_early.store(closing, Ordering::SeqCst);
    }

    /// Lets the next COMMIT succeed on the server and closes the connection instead of saying so.
    pub fn lose_next_commit(&self) {
        self.orders.lose_next_commit.store(true, Ordering::SeqCst);
    }

    /// Makes all current connections go silent, as when a machine loses power. New ones work.
    pub fn silence(&self) {
        self.orders.epoch.fetch_add(1, Ordering::SeqCst);
    }
}

async fn relay(
    client: TcpStream,
    server: TcpStream,
    orders: Arc<Orders>,
    mut cut: watch::Receiver<()>,
) {
    client.set_nodelay(true).unwrap();
    server.set_nodelay(true).unwrap();
    let epoch = orders.epoch.load(Ordering::SeqCst);
    let (from_client, to_client) = client.into_split();
    let (from_server, to_server) = server.into_split();
    let losing = Arc::new(AtomicBool::new(false));
    tokio::select! {
        _ = requests(from_client, to_server, &orders, epoch, &losing) => {}
        _ = answers(from_server, to_client, &orders, epoch, &losing) => {}
        _ = cut.changed() => {}
    }
}

async fn silenced(orders: &Orders, epoch: usize) {
    if orders.epoch.load(Ordering::SeqCst) != epoch {
        std::future::pending::<()>().await;
    }
}

async fn requests(
    mut client: OwnedReadHalf,
    mut server: OwnedWriteHalf,
    orders: &Orders,
    epoch: usize,
    losing: &AtomicBool,
) -> io::Result<()> {
    // Start-up packets have no type byte; the first one that is not a request for encryption
    // is the last of them.
    loop {
        let len = client.read_u32().await?;
        let mut body = vec![0; len as usize - 4];
        client.read_exact(&mut body).await?;
        server.write_all(&len.to_be_bytes()).await?;
        server.write_all(&body).await?;
        if body.starts_with(&196_608u32.to_be_bytes()) {
            break;
        }
    }
    loop {
        let kind = client.read_u8().await?;
        let len = client.read_u32().await?;
        let mut body = vec![0; len as usize - 4];
        client.read_exact(&mut body).await?;
        silenced(orders, epoch).await;
        if kind == b'S' || kind == b'Q' {
            orders.round_trips.fetch_add(1, Ordering::SeqCst);
        }
        if kind == b'Q'
            && body.starts_with(b"COMMIT")
            && orders.lose_next_commit.swap(false, Ordering::SeqCst)
        {
            losing.store(true, Ordering::SeqCst);
        }
        server.write_u8(kind).await?;
        server.write_all(&len.to_be_bytes()).await?;
        server.write_all(&body).await?;
    }
}

async fn answers(
    mut server: OwnedReadHalf,
    mut client: OwnedWriteHalf,
    orders: &Orders,
    epoch: usize,
    losing: &AtomicBool,
) -> io::Result<()> {
    let mut buffer = vec![0; 16 * 1024];
    loop {
        let n = server.read(&mut buffer).await?;
        silenced(orders, epoch).await;
        if n == 0 || losing.load(Ordering::SeqCst) {
            return Ok(());
        }
        client.write_all(&buffer[..n]).await?;
    }
}
