//! Minimal transaction pooler with PgBouncer's semantics: a server connection belongs to a
//! client only until the server reports it is outside a transaction.
//!
//! Server connections rotate first-in first-out, so two consecutive transactions of one
//! client always land on different servers when there is more than one. Anything that relies
//! on session state, or splits one statement over two syncs, fails on the first try.

use std::collections::{BTreeSet, VecDeque};
use std::io;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex as AsyncMutex, Semaphore};

const SSL_REQUEST: u32 = 80_877_103;
const GSS_REQUEST: u32 = 80_877_104;

pub struct Pooler {
    /// Connection URL going through the pooler.
    pub url: String,
    shared: Arc<Shared>,
}

struct Shared {
    upstream: String,
    size: usize,
    idle: Mutex<VecDeque<TcpStream>>,
    permits: Semaphore,
    /// Number of server connections opened, and the greeting later clients are shown.
    opened: AsyncMutex<(usize, Vec<u8>)>,
    named_statements: AtomicUsize,
    startup_params: Mutex<BTreeSet<String>>,
}

impl Pooler {
    /// Starts a pooler with `size` server connections to the database in `url`.
    pub async fn start(url: &str, size: usize) -> Self {
        let (prefix, rest) = url.rsplit_once('@').unwrap();
        let (upstream, database) = rest.split_once('/').unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let shared = Arc::new(Shared {
            upstream: upstream.to_string(),
            size,
            idle: Mutex::new(VecDeque::new()),
            permits: Semaphore::new(0),
            opened: AsyncMutex::new((0, Vec::new())),
            named_statements: AtomicUsize::new(0),
            startup_params: Mutex::new(BTreeSet::new()),
        });
        let accept = shared.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let shared = accept.clone();
                tokio::spawn(async move {
                    let _ = shared.serve(client).await;
                });
            }
        });
        Self {
            url: format!("{prefix}@{address}/{database}"),
            shared,
        }
    }

    /// Named prepared statements clients tried to create so far.
    pub fn named_statements(&self) -> usize {
        self.shared.named_statements.load(Ordering::SeqCst)
    }

    /// Startup parameters clients sent so far.
    pub fn startup_params(&self) -> BTreeSet<String> {
        self.shared.startup_params.lock().unwrap().clone()
    }
}

async fn read_message(stream: &mut TcpStream) -> io::Result<(u8, Vec<u8>)> {
    let mut head = [0u8; 5];
    stream.read_exact(&mut head).await?;
    let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
    let mut raw = head.to_vec();
    raw.resize(len + 1, 0);
    stream.read_exact(&mut raw[5..]).await?;
    Ok((head[0], raw))
}

impl Shared {
    async fn serve(&self, mut client: TcpStream) -> io::Result<()> {
        client.set_nodelay(true)?;
        let startup = loop {
            let mut head = [0u8; 8];
            client.read_exact(&mut head).await?;
            let len = u32::from_be_bytes([head[0], head[1], head[2], head[3]]) as usize;
            let code = u32::from_be_bytes([head[4], head[5], head[6], head[7]]);
            if code == SSL_REQUEST || code == GSS_REQUEST {
                client.write_all(b"N").await?;
                continue;
            }
            let mut raw = head.to_vec();
            raw.resize(len, 0);
            client.read_exact(&mut raw[8..]).await?;
            break raw;
        };
        let words: Vec<String> = startup[8..]
            .split(|b| *b == 0)
            .map(|w| String::from_utf8_lossy(w).into_owned())
            .collect();
        self.startup_params
            .lock()
            .unwrap()
            .extend(words.iter().step_by(2).filter(|w| !w.is_empty()).cloned());

        self.greet(&mut client, &startup).await?;

        let mut server: Option<TcpStream> = None;
        let result = self.pump(&mut client, &mut server).await;
        if let Some(mut server) = server {
            // The client left in the middle of a transaction.
            server.write_all(b"Q\0\0\0\x0dROLLBACK\0").await?;
            while read_message(&mut server).await?.0 != b'Z' {}
            self.release(server);
        }
        result
    }

    /// Logs the client in, opening a server connection with its credentials while there are
    /// fewer than `size`.
    async fn greet(&self, client: &mut TcpStream, startup: &[u8]) -> io::Result<()> {
        let mut opened = self.opened.lock().await;
        if opened.0 == self.size {
            return client.write_all(&opened.1).await;
        }
        let mut server = TcpStream::connect(&self.upstream).await?;
        server.set_nodelay(true)?;
        server.write_all(startup).await?;
        let mut greeting = b"R\0\0\0\x08\0\0\0\0".to_vec();
        loop {
            let (kind, raw) = read_message(&mut server).await?;
            client.write_all(&raw).await?;
            match kind {
                b'R' => {
                    let step = u32::from_be_bytes([raw[5], raw[6], raw[7], raw[8]]);
                    // 0 is success and 12 the final server signature; the rest need an answer.
                    if step != 0 && step != 12 {
                        let (_, answer) = read_message(client).await?;
                        server.write_all(&answer).await?;
                    }
                }
                b'E' => return Err(io::Error::other("server refused login")),
                b'Z' => {
                    greeting.extend(raw);
                    break;
                }
                _ => greeting.extend(raw),
            }
        }
        *opened = (opened.0 + 1, greeting);
        self.release(server);
        Ok(())
    }

    fn release(&self, server: TcpStream) {
        self.idle.lock().unwrap().push_back(server);
        self.permits.add_permits(1);
    }

    async fn pump(&self, client: &mut TcpStream, slot: &mut Option<TcpStream>) -> io::Result<()> {
        loop {
            let (kind, raw) = read_message(client).await?;
            if kind == b'X' {
                return Ok(());
            }
            if kind == b'P' && raw[5] != 0 {
                self.named_statements.fetch_add(1, Ordering::SeqCst);
            }
            if slot.is_none() {
                self.permits.acquire().await.unwrap().forget();
                *slot = self.idle.lock().unwrap().pop_front();
            }
            let server = slot.as_mut().unwrap();
            server.write_all(&raw).await?;
            if kind != b'S' && kind != b'Q' {
                continue;
            }
            let idle = loop {
                let (kind, raw) = read_message(server).await?;
                client.write_all(&raw).await?;
                if kind == b'Z' {
                    break raw[5] == b'I';
                }
            };
            if idle {
                self.release(slot.take().unwrap());
            }
        }
    }
}
