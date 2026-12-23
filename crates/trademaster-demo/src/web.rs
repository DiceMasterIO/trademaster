//! A small HTTP server for the page, on the loopback interface only.

use crate::log::Log;
use anyhow::{Context, Result, bail};
use serde_json::{Map, Value, json};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast::error::RecvError, mpsc};

/// Largest accepted request body: one uncompressed frame and some room.
const MAX_BODY: usize = 64 << 20;

/// Files of the page, built into the program.
const FILES: [(&str, &str, &[u8]); 15] = [
    (
        "/",
        "text/html; charset=utf-8",
        include_bytes!("../web/index.html"),
    ),
    (
        "/live.js",
        "text/javascript",
        include_bytes!("../web/live.js"),
    ),
    (
        "/world.js",
        "text/javascript",
        include_bytes!("../web/world.js"),
    ),
    (
        "/data.js",
        "text/javascript",
        include_bytes!("../web/data.js"),
    ),
    (
        "/draw.js",
        "text/javascript",
        include_bytes!("../web/draw.js"),
    ),
    (
        "/stage.js",
        "text/javascript",
        include_bytes!("../web/stage.js"),
    ),
    (
        "/scenes.js",
        "text/javascript",
        include_bytes!("../web/scenes.js"),
    ),
    (
        "/voice.js",
        "text/javascript",
        include_bytes!("../web/voice.js"),
    ),
    (
        "/more.js",
        "text/javascript",
        include_bytes!("../web/more.js"),
    ),
    (
        "/main.js",
        "text/javascript",
        include_bytes!("../web/main.js"),
    ),
    (
        "/fonts/text.ttf",
        "font/ttf",
        include_bytes!("../web/fonts/FiraSans-Regular.ttf"),
    ),
    (
        "/fonts/text-medium.ttf",
        "font/ttf",
        include_bytes!("../web/fonts/FiraSans-Medium.ttf"),
    ),
    (
        "/fonts/display.ttf",
        "font/ttf",
        include_bytes!("../web/fonts/FiraSansCondensed-Medium.ttf"),
    ),
    (
        "/fonts/code.ttf",
        "font/ttf",
        include_bytes!("../web/fonts/code.ttf"),
    ),
    (
        "/mark.svg",
        "image/svg+xml",
        include_bytes!("../../../assets/mark-dark.svg"),
    ),
];

/// Where the page gets its events from.
pub enum Source {
    /// A run in progress.
    Live(Arc<Log>),
    /// The saved log of an earlier run.
    Saved(Arc<Vec<u8>>),
}

/// What the page sends while a film is made.
pub enum Post {
    /// One frame: RGBA, bottom row first.
    Frame(Vec<u8>),
    /// Sounds and their times.
    Cues(Value),
    /// A sentence of the voice that this run does not bear out.
    Doubt(String),
    /// The film is complete, or the page failed with this message.
    Done(Option<String>),
}

/// The server's settings.
pub struct Site {
    /// Where events come from.
    pub source: Source,
    /// Told to the page as `/state`.
    pub state: Value,
    /// Receives the names of chapters to run, or `None` when there is nothing to control.
    pub chapters: Option<mpsc::UnboundedSender<String>>,
    /// Receives frames.
    pub posts: Option<mpsc::Sender<Post>>,
    /// Serves the page from this directory instead of the built-in files, for working on it.
    pub dir: Option<PathBuf>,
}

/// Code between `// film: NAME` and `// cut` in the sources of this program.
pub fn snippets() -> Value {
    let mut all = Map::new();
    for source in [
        include_str!("story.rs"),
        include_str!("chapters.rs"),
        include_str!("attack.rs"),
        include_str!("naive.rs"),
    ] {
        let mut current: Option<(String, Vec<&str>)> = None;
        let mut skipping = false;
        for line in source.lines() {
            match (line.trim(), &mut current) {
                (text, None) => {
                    if let Some(name) = text.strip_prefix("// film: ") {
                        current = Some((name.to_string(), Vec::new()));
                        skipping = false;
                    }
                }
                ("// cut", Some(_)) => {
                    if let Some((name, lines)) = current.take() {
                        all.insert(name, tidy(&lines).into());
                    }
                }
                ("// skip", _) => skipping = true,
                ("// back", _) => skipping = false,
                (_, Some((_, lines))) if !skipping => lines.push(line),
                _ => {}
            }
        }
    }
    all.into()
}

/// Removes the common indentation.
fn tidy(lines: &[&str]) -> String {
    let indent = lines
        .iter()
        .filter(|l| !l.trim().is_empty())
        .map(|l| l.len() - l.trim_start().len())
        .min()
        .unwrap_or(0);
    let lines: Vec<&str> = lines
        .iter()
        .map(|l| l.get(indent..).unwrap_or(""))
        .collect();
    lines.join("\n")
}

/// Serves `site` until the task is aborted. Returns the address first.
pub async fn serve(site: Site, port: u16) -> Result<(u16, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind(("127.0.0.1", port)).await?;
    let port = listener.local_addr()?.port();
    let site = Arc::new(site);
    let task = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let site = site.clone();
            // An error means the browser went away.
            tokio::spawn(async move { connection(stream, &site, port).await.ok() });
        }
    });
    Ok((port, task))
}

struct Request {
    method: String,
    path: String,
    body: Vec<u8>,
    /// Sent by the page itself: right host, and a header other sites cannot set.
    trusted: bool,
}

async fn read_request(stream: &mut BufReader<TcpStream>, port: u16) -> Result<Option<Request>> {
    let mut line = String::new();
    if stream.read_line(&mut line).await? == 0 {
        return Ok(None);
    }
    let mut parts = line.split_whitespace();
    let method = parts.next().context("no method")?.to_string();
    let path = parts.next().context("no path")?.to_string();
    let (mut length, mut host, mut marked) = (0, false, false);
    for _ in 0..100 {
        line.clear();
        stream.read_line(&mut line).await?;
        let Some((name, value)) = line.trim_end().split_once(':') else {
            break;
        };
        let value = value.trim();
        match name.to_ascii_lowercase().as_str() {
            "content-length" => length = value.parse()?,
            "host" => {
                host = value == format!("127.0.0.1:{port}") || value == format!("localhost:{port}");
            }
            "x-demo" => marked = true,
            _ => {}
        }
    }
    if length > MAX_BODY {
        bail!("request too large");
    }
    let mut body = vec![0; length];
    stream.read_exact(&mut body).await?;
    Ok(Some(Request {
        method,
        path,
        body,
        trusted: host && marked,
    }))
}

async fn answer(
    stream: &mut BufReader<TcpStream>,
    status: &str,
    kind: &str,
    body: &[u8],
) -> Result<()> {
    let head = format!(
        "HTTP/1.1 {status}\r\ncontent-type: {kind}\r\ncontent-length: {}\r\n\
         cache-control: no-store\r\nx-content-type-options: nosniff\r\n\r\n",
        body.len()
    );
    stream.write_all(head.as_bytes()).await?;
    stream.write_all(body).await?;
    stream.flush().await?;
    Ok(())
}

async fn connection(stream: TcpStream, site: &Site, port: u16) -> Result<()> {
    stream.set_nodelay(true)?;
    let mut stream = BufReader::with_capacity(1 << 20, stream);
    while let Some(request) = read_request(&mut stream, port).await? {
        if request.method == "POST" {
            if !request.trusted {
                answer(&mut stream, "403 Forbidden", "text/plain", b"").await?;
                continue;
            }
            let ok = accept(site, &request.path, request.body).await;
            let status = if ok {
                "204 No Content"
            } else {
                "404 Not Found"
            };
            answer(&mut stream, status, "text/plain", b"").await?;
            continue;
        }
        let path = request.path.split('?').next().unwrap_or("/");
        match path {
            "/state" => json_answer(&mut stream, &site.state).await?,
            "/snippets" => json_answer(&mut stream, &snippets()).await?,
            "/log" => {
                let text = match &site.source {
                    Source::Saved(text) => text.clone(),
                    Source::Live(log) => {
                        let mut text = log.follow().0.join("\n");
                        text.push('\n');
                        Arc::new(text.into_bytes())
                    }
                };
                answer(&mut stream, "200 OK", "application/x-ndjson", &text).await?;
            }
            "/events" => return stream_events(stream, site).await,
            _ => match FILES.iter().find(|(name, _, _)| *name == path) {
                Some((name, kind, content)) => {
                    let file = if *name == "/" { "/index.html" } else { name };
                    let fresh = match &site.dir {
                        Some(dir) => tokio::fs::read(dir.join(&file[1..])).await.ok(),
                        None => None,
                    };
                    let content = fresh.as_deref().unwrap_or(content);
                    answer(&mut stream, "200 OK", kind, content).await?;
                }
                None => answer(&mut stream, "404 Not Found", "text/plain", b"").await?,
            },
        }
    }
    Ok(())
}

async fn json_answer(stream: &mut BufReader<TcpStream>, value: &Value) -> Result<()> {
    answer(
        stream,
        "200 OK",
        "application/json",
        value.to_string().as_bytes(),
    )
    .await
}

async fn accept(site: &Site, path: &str, body: Vec<u8>) -> bool {
    if let (Some(name), Some(chapters)) = (path.strip_prefix("/chapter/"), &site.chapters) {
        return chapters.send(name.to_string()).is_ok();
    }
    let Some(posts) = &site.posts else {
        return false;
    };
    let post = match path {
        "/frame" => Post::Frame(body),
        "/cues" => Post::Cues(serde_json::from_slice(&body).unwrap_or(json!([]))),
        "/doubt" => Post::Doubt(String::from_utf8_lossy(&body).into_owned()),
        "/done" => Post::Done(None),
        "/failed" => Post::Done(Some(String::from_utf8_lossy(&body).into_owned())),
        _ => return false,
    };
    posts.send(post).await.is_ok()
}

/// Sends everything that happened and then everything that happens, several entries at a time.
async fn stream_events(mut stream: BufReader<TcpStream>, site: &Site) -> Result<()> {
    let Source::Live(log) = &site.source else {
        return answer(&mut stream, "404 Not Found", "text/plain", b"").await;
    };
    stream
        .write_all(
            b"HTTP/1.1 200 OK\r\ncontent-type: text/event-stream\r\ncache-control: no-store\r\n\r\n",
        )
        .await?;
    let (past, mut live) = log.follow();
    for part in past.chunks(500) {
        stream
            .write_all(format!("data: [{}]\n\n", part.join(",")).as_bytes())
            .await?;
    }
    stream.flush().await?;
    loop {
        tokio::time::sleep(std::time::Duration::from_millis(30)).await;
        let mut part = match live.recv().await {
            Ok(line) => vec![line],
            Err(RecvError::Lagged(_)) => continue,
            Err(RecvError::Closed) => return Ok(()),
        };
        while part.len() < 2_000 {
            match live.try_recv() {
                Ok(line) => part.push(line),
                Err(_) => break,
            }
        }
        stream
            .write_all(format!("data: [{}]\n\n", part.join(",")).as_bytes())
            .await?;
        stream.flush().await?;
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    #[test]
    fn the_code_on_screen_is_cut_from_the_sources() {
        let all = super::snippets();
        let gift = all["engine.give"].as_str().unwrap();
        assert!(
            gift.starts_with("let gift = player.transfer_item("),
            "{gift}"
        );
        assert!(!all["naive.give"].as_str().unwrap().contains("unix_us"));
        let page = [
            include_str!("../web/scenes.js"),
            include_str!("../web/more.js"),
        ]
        .concat();
        for name in all.as_object().unwrap().keys() {
            let used = page.contains(&format!("'{name}'"));
            let by_part = name
                .split_once('.')
                .is_none_or(|(_, part)| page.contains(part));
            assert!(used || by_part, "`{name}` is marked but never shown");
        }
    }

    /// The Python and Node.js calls on screen are those of the quick starts, which CI runs.
    #[test]
    fn code_of_other_languages_matches_the_readme() {
        let squeeze = |text: &str| text.split_whitespace().collect::<String>();
        let readme = squeeze(include_str!("../../../README.md"));
        let page = squeeze(include_str!("../web/more.js"));
        for call in [
            r#"econ.commit_trade(realm, "alice", trade["trade_id"], trade["revision"], "py_commit")"#,
            "await econ.commitTrade(realm, 'alice', trade.trade_id, trade.revision, 'js_commit');",
        ] {
            assert!(readme.contains(&squeeze(call)), "not in the README: {call}");
            assert!(page.contains(&squeeze(call)), "not on the page: {call}");
        }
    }
}
