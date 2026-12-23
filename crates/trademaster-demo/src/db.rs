//! The PostgreSQL server of the demo, in a container of its own.

use crate::log::lock;
use anyhow::{Context, Result, ensure};
use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const PASSWORD: &str = "trademaster_dev_password";

/// Server settings that matter for the numbers. Durability is on: every confirmed trade is on
/// disk before the player hears of it.
const SETTINGS: [&str; 9] = [
    "shared_buffers=1GB",
    "effective_cache_size=2GB",
    "max_connections=300",
    "max_wal_size=4GB",
    "random_page_cost=1.1",
    "jit=off",
    "fsync=on",
    "synchronous_commit=on",
    "full_page_writes=on",
];

/// First process of the container. It takes orders on its standard input and ends, together
/// with the container, when that is closed.
///
/// Like any supervisor it starts the server again when it ends by itself. That matters after a
/// kill: PostgreSQL refuses to start while a process of the old server is still there.
///
/// `docker kill`, `docker exec` and `docker start` are not used for this: each of them was seen
/// to take minutes on a busy Docker Desktop.
const KEEPER: &str = r#"
serve() {
  touch /tmp/up
  while [ -e /tmp/up ]; do docker-entrypoint.sh postgres "$@"; sleep 0.1; done
}
servers() {
  for p in /proc/[0-9]*; do
    { read -r name < "$p/comm"; } 2>/dev/null && [ "$name" = postgres ] && echo "${p#/proc/}"
  done
}
serve "$@" & keeper=$!
while read -r order; do
  case $order in
    kill)
      rm -f /tmp/up
      while all=$(servers); [ -n "$all" ]; do kill -9 $all 2>/dev/null; sleep 0.01; done
      wait $keeper
      echo "keeper: killed" ;;
    start) serve "$@" & keeper=$! ;;
  esac
done
rm -f /tmp/up
kill -INT $(servers) 2>/dev/null
wait $keeper"#;

/// A running container, removed when dropped.
pub struct Database {
    name: String,
    port: u16,
    docker: Child,
    orders: Option<ChildStdin>,
    /// What the server and the keeper wrote.
    lines: Arc<Mutex<Vec<String>>>,
}

fn collect(from: impl Read + Send + 'static, lines: Arc<Mutex<Vec<String>>>) {
    std::thread::spawn(move || {
        for line in BufReader::new(from).lines().map_while(Result::ok) {
            lock(&lines).push(line);
        }
    });
}

impl Database {
    /// Starts a server on a free port of the loopback interface.
    pub async fn start() -> Result<Self> {
        let port = std::net::TcpListener::bind("127.0.0.1:0")?
            .local_addr()?
            .port();
        let name = format!("tm-demo-{}", std::process::id());
        let mut docker = Command::new("docker");
        docker
            .args(["run", "--rm", "-i", "--name", &name])
            .args(["--shm-size", "1g", "-m", "4g"])
            .args(["-p", &format!("127.0.0.1:{port}:5432")])
            .args(["-e", "POSTGRES_USER=trademaster"])
            .args(["-e", &format!("POSTGRES_PASSWORD={PASSWORD}")])
            .args([
                "--entrypoint",
                "bash",
                "postgres:18",
                "-c",
                KEEPER,
                "keeper",
            ]);
        for setting in SETTINGS {
            docker.args(["-c", setting]);
        }
        let mut docker = docker
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("cannot run docker")?;
        let lines = Arc::new(Mutex::new(Vec::new()));
        collect(docker.stdout.take().context("no stdout")?, lines.clone());
        collect(docker.stderr.take().context("no stderr")?, lines.clone());
        let mut db = Self {
            name,
            port,
            orders: docker.stdin.take(),
            docker,
            lines,
        };
        // The image first starts a temporary server, which does not listen on TCP.
        let began = Instant::now();
        while crate::ledger::connect(&db.url()).await.is_err() {
            let ended = db.docker.try_wait()?;
            ensure!(
                ended.is_none() && began.elapsed() < Duration::from_secs(180),
                "PostgreSQL did not start: {}",
                lock(&db.lines).join("\n")
            );
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
        Ok(db)
    }

    /// Where to connect.
    pub fn url(&self) -> String {
        format!(
            "postgres://trademaster:{PASSWORD}@127.0.0.1:{}/trademaster",
            self.port
        )
    }

    fn order(&mut self, order: &str) -> Result<()> {
        let orders = self.orders.as_mut().context("the container has ended")?;
        writeln!(orders, "{order}")?;
        orders.flush()?;
        Ok(())
    }

    /// SIGKILL to every process of the server, the first one first. Returns when all are dead.
    pub async fn kill(&mut self) -> Result<()> {
        let killed = |db: &Self| {
            let lines = lock(&db.lines);
            lines.iter().filter(|l| *l == "keeper: killed").count()
        };
        let before = killed(self);
        self.order("kill")?;
        let began = Instant::now();
        while killed(self) == before {
            ensure!(
                began.elapsed() < Duration::from_secs(60),
                "the database did not die"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(())
    }

    /// Starts it again on the data it left behind.
    pub fn revive(&mut self) -> Result<()> {
        self.order("start")
    }

    /// What the server wrote about its last recovery.
    pub fn recovery_log(&self) -> Vec<String> {
        let lines = lock(&self.lines);
        let start = lines.iter().rposition(|l| l == "keeper: killed");
        lines
            .iter()
            .skip(start.unwrap_or(0))
            .filter(|l| {
                ["not properly shut down", "redo done", "ready to accept"]
                    .iter()
                    .any(|part| l.contains(part))
            })
            .filter_map(|l| {
                l.split_once("LOG:")
                    .map(|(_, text)| text.trim().to_string())
            })
            .collect()
    }
}

impl Drop for Database {
    fn drop(&mut self) {
        // Ends the keeper and with it the container. Removing it by name as well covers a
        // Docker that no longer listens to its client; failures have nobody to go to here.
        self.orders = None;
        let _ = Command::new("docker")
            .args(["rm", "-fv", &self.name])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
        let _ = self.docker.kill();
        let _ = self.docker.wait();
    }
}
