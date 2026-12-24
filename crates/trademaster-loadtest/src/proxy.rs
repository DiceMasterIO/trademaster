//! A TCP proxy between the pods and Postgres that can break their connections.

use anyhow::{Context, Result};
use std::net::SocketAddr;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::watch;

#[derive(Clone, Copy, PartialEq, Eq)]
enum Fault {
    None,
    /// Both sides see the connection close.
    Cut,
    /// Nothing arrives any more and nobody is told, as when a machine loses power.
    Silence,
}

/// Forwards connections to one upstream address.
pub struct Proxy {
    address: SocketAddr,
    faults: watch::Sender<(u64, Fault)>,
}

impl Proxy {
    /// Starts forwarding to `upstream` (`host:port`) from a free local port.
    pub async fn start(upstream: String) -> Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let address = listener.local_addr()?;
        let (faults, _) = watch::channel((0, Fault::None));
        let sender = faults.clone();
        tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                tokio::spawn(forward(client, upstream.clone(), sender.subscribe()));
            }
        });
        Ok(Self { address, faults })
    }

    /// `url` with the host replaced by this proxy.
    pub fn url_through(&self, url: &str) -> Result<String> {
        let (_, prefix, rest) = split(url)?;
        Ok(format!("{prefix}{}{rest}", self.address))
    }

    /// Closes every connection. New ones work.
    pub fn cut(&self) {
        self.inject(Fault::Cut);
    }

    /// Makes every connection go silent without closing it. New ones work.
    pub fn silence(&self) {
        self.inject(Fault::Silence);
    }

    fn inject(&self, fault: Fault) {
        self.faults.send_modify(|(count, current)| {
            *count += 1;
            *current = fault;
        });
    }
}

/// Splits a database URL into `host:port`, what comes before, and what comes after.
fn split(url: &str) -> Result<(String, &str, &str)> {
    let start = url
        .rfind('@')
        .map(|at| at + 1)
        .or_else(|| url.find("://").map(|at| at + 3))
        .context("the database URL has no host")?;
    let end = url[start..]
        .find(['/', '?'])
        .map_or(url.len(), |at| start + at);
    let host = &url[start..end];
    let host = if host.contains(':') {
        host.to_string()
    } else {
        format!("{host}:5432")
    };
    Ok((host, &url[..start], &url[end..]))
}

/// `host:port` of a database URL.
pub fn upstream(url: &str) -> Result<String> {
    split(url).map(|(host, _, _)| host)
}

async fn forward(
    mut client: TcpStream,
    upstream: String,
    mut faults: watch::Receiver<(u64, Fault)>,
) {
    let Ok(mut server) = TcpStream::connect(&upstream).await else {
        return;
    };
    let _ = (client.set_nodelay(true), server.set_nodelay(true));
    let fault = tokio::select! {
        _ = copy_bidirectional(&mut client, &mut server) => return,
        changed = faults.changed() => match changed {
            Ok(()) => faults.borrow_and_update().1,
            Err(_) => return,
        },
    };
    if fault == Fault::Silence {
        // Holding both sockets open, unread, is what makes the peers wait.
        std::future::pending::<()>().await;
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn urls_are_split_around_the_host() {
        assert_eq!(
            split("postgres://u:p@db.example:6000/x?a=b").unwrap(),
            ("db.example:6000".to_string(), "postgres://u:p@", "/x?a=b")
        );
        assert_eq!(
            upstream("postgres://localhost/x").unwrap(),
            "localhost:5432"
        );
    }
}
