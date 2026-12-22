//! A small HTTP endpoint for probes and scrapes: `GET /livez`, `/readyz` and `/metrics`.
//!
//! Every connection is bounded in size, time and number, is answered once and closed.

use super::state::State;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Semaphore;

const MAX_CONNECTIONS: usize = 32;
const MAX_REQUEST_BYTES: usize = 8 * 1024;
const CONNECTION_DEADLINE: Duration = Duration::from_secs(5);

/// Serves until the task is dropped.
pub(crate) async fn serve(listener: TcpListener, state: Arc<State>) {
    let slots = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    loop {
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => {
                // Typically out of file descriptors; accepting again at once would spin.
                tracing::warn!(%error, "health endpoint could not accept a connection");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let Ok(slot) = Arc::clone(&slots).try_acquire_owned() else {
            continue;
        };
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            let _slot = slot;
            let _ = tokio::time::timeout(CONNECTION_DEADLINE, answer(stream, &state)).await;
        });
    }
}

async fn answer(mut stream: TcpStream, state: &State) -> std::io::Result<()> {
    let mut request = Vec::new();
    let mut chunk = [0u8; 1024];
    let complete = loop {
        let read = stream.read(&mut chunk).await?;
        if read == 0 {
            break false;
        }
        request.extend_from_slice(&chunk[..read]);
        if request.windows(4).any(|w| w == b"\r\n\r\n") || request.windows(2).any(|w| w == b"\n\n")
        {
            break true;
        }
        if request.len() >= MAX_REQUEST_BYTES {
            break false;
        }
    };
    let (status, body, head_only) = if complete {
        respond(&request, state)
    } else if request.len() >= MAX_REQUEST_BYTES {
        ("431 Request Header Fields Too Large", String::new(), false)
    } else {
        ("400 Bad Request", String::new(), false)
    };
    let header = format!(
        "HTTP/1.1 {status}\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\n\
         Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    if !head_only {
        stream.write_all(body.as_bytes()).await?;
    }
    stream.shutdown().await?;
    // Closing with unread input resets the connection, which can discard the response.
    let mut drained = 0;
    while drained < 64 * MAX_REQUEST_BYTES {
        match stream.read(&mut chunk).await? {
            0 => break,
            read => drained += read,
        }
    }
    Ok(())
}

/// Status line, body, and whether the body is left out.
fn respond(request: &[u8], state: &State) -> (&'static str, String, bool) {
    let line = request.split(|&b| b == b'\n').next().unwrap_or_default();
    let mut parts = std::str::from_utf8(line)
        .unwrap_or_default()
        .trim_end_matches('\r')
        .split(' ');
    let (Some(method), Some(target), Some(version), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return ("400 Bad Request", String::new(), false);
    };
    if !version.starts_with("HTTP/1.") {
        return ("400 Bad Request", String::new(), false);
    }
    let head_only = method == "HEAD";
    if !head_only && method != "GET" {
        return ("405 Method Not Allowed", String::new(), false);
    }
    let path = target.split('?').next().unwrap_or_default();
    let (status, body) = match path {
        "/livez" => match state.stuck_job() {
            None => ("200 OK", "ok\n".to_string()),
            Some(job) => ("503 Service Unavailable", format!("stuck: {job}\n")),
        },
        "/readyz" => match state.not_ready() {
            None => ("200 OK", "ok\n".to_string()),
            Some(why) => ("503 Service Unavailable", format!("{why}\n")),
        },
        "/metrics" => ("200 OK", state.metrics()),
        _ => ("404 Not Found", String::new()),
    };
    (status, body, head_only)
}
