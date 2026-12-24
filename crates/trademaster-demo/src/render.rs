//! Makes a film from a saved log.
//!
//! Headless Chromium draws one frame after the other, however long each takes, and sends the
//! pixels here; ffmpeg encodes them. No frame can be dropped, because nothing runs against a
//! clock.

use crate::narration::{self, Line, Measured};
use crate::score;
use crate::web::{self, Post, Site, Source};
use anyhow::{Context, Result, ensure};
use clap::Args;
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::process::Command;
use tokio::sync::mpsc;

/// Arguments of a film.
#[derive(Debug, Clone, Args)]
pub struct RenderArgs {
    /// Log of a run.
    #[arg(long)]
    pub log: PathBuf,
    /// Which cut: `full`, `short`, or a comma-separated list of scenes.
    #[arg(long, default_value = "full")]
    pub cut: String,
    /// Film to write. `NAME-silent.mp4`, `NAME.cues.json`, and with a voice `NAME.srt` are
    /// written next to it.
    #[arg(long)]
    pub out: PathBuf,
    /// Frames per second.
    #[arg(long, default_value_t = 60)]
    pub fps: u32,
    /// Only this part, `FROM:TO` in seconds or, with a script, as its first and last line
    /// (`08-01:08-10`).
    #[arg(long)]
    pub part: Option<String>,
    /// Write single frames at these seconds as PNG into the directory `out` instead of a film.
    #[arg(long, value_delimiter = ',')]
    pub stills: Vec<f64>,
    /// Make the film although a sentence of the voice does not hold in this run. It is reported,
    /// and every frame is marked as a draft.
    #[arg(long)]
    pub draft: bool,
    /// With a script: write one frame per spoken line, taken at this fraction of the line, into
    /// the directory `out` instead of a film.
    #[arg(long)]
    pub each_line: Option<f64>,
    /// 1 draws 1920x1080, 2 draws 3840x2160. Everything is drawn at that size, not enlarged.
    #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u32).range(1..=2))]
    pub scale: u32,
    /// Quality of the video, lower is better.
    #[arg(long, default_value_t = 16)]
    pub crf: u32,
    /// Follow the voice: the script with every spoken line. Without it, the film explains itself
    /// in writing.
    #[arg(long)]
    pub script: Option<PathBuf>,
    /// Where the recordings of the voice are; `audio` next to the script by default. Missing
    /// ones are silent, and their length is estimated.
    #[arg(long)]
    pub audio: Option<PathBuf>,
    /// Results of the load test that chapter 15 quotes; `scale-results.json` next to the script
    /// by default. Without it, a film with that chapter is refused.
    #[arg(long)]
    pub measured: Option<PathBuf>,
    /// Take the page from this directory.
    #[arg(long)]
    pub web_dir: Option<PathBuf>,
}

/// Size of a frame at scale 1.
const SIZE: (u32, u32) = (1_920, 1_080);

impl RenderArgs {
    /// Width and height as ffmpeg wants them.
    fn size(&self) -> String {
        format!("{}x{}", SIZE.0 * self.scale, SIZE.1 * self.scale)
    }

    fn check(&self, frame: &[u8]) -> Result<()> {
        let expected = SIZE.0 as usize * SIZE.1 as usize * 4 * (self.scale as usize).pow(2);
        ensure!(frame.len() == expected, "a frame has {} bytes", frame.len());
        Ok(())
    }
}

fn chromium() -> Result<PathBuf> {
    if let Some(path) = std::env::var_os("CHROMIUM") {
        return Ok(path.into());
    }
    [
        "chromium",
        "chromium-browser",
        "google-chrome-stable",
        "google-chrome",
    ]
    .iter()
    .flat_map(|name| {
        let dirs = std::env::var_os("PATH").unwrap_or_default();
        std::env::split_paths(&dirs)
            .map(|dir| dir.join(name))
            .collect::<Vec<_>>()
    })
    .find(|path| path.is_file())
    .context("no Chromium found; set CHROMIUM to its path")
}

fn encoder(args: &RenderArgs, out: &Path) -> Command {
    let mut ffmpeg = Command::new("ffmpeg");
    ffmpeg
        .args([
            "-y",
            "-loglevel",
            "error",
            "-f",
            "rawvideo",
            "-pix_fmt",
            "rgba",
        ])
        .args(["-s", &args.size(), "-r", &args.fps.to_string()])
        .args([
            "-i",
            "pipe:0",
            "-vf",
            "vflip,scale=out_color_matrix=bt709:out_range=tv",
        ])
        .args([
            "-c:v",
            "libx264",
            "-preset",
            "medium",
            "-crf",
            &args.crf.to_string(),
        ])
        // More bits for dark, smooth areas, where bands would show.
        .args(["-x264-params", "aq-mode=3:deblock=-1,-1"])
        .args([
            "-pix_fmt",
            "yuv420p",
            "-colorspace",
            "bt709",
            "-color_primaries",
            "bt709",
        ])
        .args(["-color_trc", "bt709", "-movflags", "+faststart"])
        .arg(out)
        .stdin(Stdio::piped())
        .kill_on_drop(true);
    ffmpeg
}

/// Draws, encodes, and adds the sound.
pub async fn run(args: RenderArgs) -> Result<()> {
    let log =
        std::fs::read(&args.log).with_context(|| format!("cannot read {}", args.log.display()))?;
    let voice = match &args.script {
        Some(script) => {
            let audio = args
                .audio
                .clone()
                .unwrap_or_else(|| script.with_file_name("audio"));
            Some(narration::load(script, &audio)?)
        }
        None => None,
    };
    let measured = match &args.script {
        Some(script) => {
            let beside = || script.with_file_name("scale-results.json");
            Measured::read(&args.measured.clone().unwrap_or_else(beside))?
        }
        None => None,
    };
    let (posts, mut inbox) = mpsc::channel(4);
    let still = !args.stills.is_empty() || args.each_line.is_some();
    let state = json!({ "mode": if still { "stills" } else { "film" }, "cut": args.cut,
                        "fps": args.fps, "part": args.part, "stills": args.stills, "eachLine": args.each_line, "draft": args.draft, "scale": args.scale, "measured": measured,
                        "voice": &voice });
    let site = Site {
        source: Source::Saved(Arc::new(log)),
        state,
        chapters: None,
        posts: Some(posts),
        dir: args.web_dir.clone(),
    };
    let (port, server) = web::serve(site, 0).await?;
    let profile = std::env::temp_dir().join(format!("tm-demo-browser-{}", std::process::id()));
    let mut browser = Command::new(chromium()?)
        .args([
            "--headless=new",
            "--no-first-run",
            "--hide-scrollbars",
            "--mute-audio",
        ])
        .args([
            "--enable-gpu",
            "--ignore-gpu-blocklist",
            "--disable-background-networking",
        ])
        .args(["--disable-component-update", "--disable-sync"])
        .args(["--window-size=1920,1080", "--force-device-scale-factor=1"])
        .args(["--js-flags=--max-old-space-size=8192"])
        .arg(format!("--user-data-dir={}", profile.display()))
        .arg(format!("http://127.0.0.1:{port}/"))
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .context("cannot start Chromium")?;
    let result = if still {
        std::fs::create_dir_all(&args.out)?;
        stills(&args, &mut inbox, voice.as_deref()).await
    } else {
        film(&args, &mut inbox, voice.as_deref()).await
    };
    server.abort();
    browser.kill().await?;
    // Its helper processes may still be writing for a moment.
    for _ in 0..50 {
        if std::fs::remove_dir_all(&profile).is_ok() || !profile.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    result
}

async fn next(inbox: &mut mpsc::Receiver<Post>) -> Result<Post> {
    tokio::time::timeout(Duration::from_secs(180), inbox.recv())
        .await
        .context("the browser stopped drawing")?
        .context("the page is gone")
}

async fn stills(
    args: &RenderArgs,
    inbox: &mut mpsc::Receiver<Post>,
    voice: Option<&[Line]>,
) -> Result<()> {
    let mut names: std::vec::IntoIter<String> = match (args.each_line, voice) {
        (Some(_), Some(voice)) => {
            let ids: Vec<String> = voice.iter().map(|l| l.id.clone()).collect();
            ids.into_iter()
        }
        (Some(_), None) => anyhow::bail!("--each-line needs --script"),
        _ => {
            let cut = args.cut.replace([',', ':'], "_");
            let times = args.stills.iter().map(|at| format!("{cut}-{at:07.2}"));
            times.collect::<Vec<_>>().into_iter()
        }
    };
    loop {
        match next(inbox).await? {
            Post::Frame(frame) => {
                args.check(&frame)?;
                let name = names.next().context("more frames than asked for")?;
                let path = args.out.join(format!("{name}.png"));
                let mut ffmpeg = Command::new("ffmpeg")
                    .args([
                        "-y",
                        "-loglevel",
                        "error",
                        "-f",
                        "rawvideo",
                        "-pix_fmt",
                        "rgba",
                    ])
                    .args(["-s", &args.size(), "-i", "pipe:0"])
                    .args(["-vf", "vflip", "-frames:v", "1", "-pix_fmt", "rgb24"])
                    .arg(&path)
                    .stdin(Stdio::piped())
                    .spawn()?;
                let mut pipe = ffmpeg.stdin.take().context("no pipe to ffmpeg")?;
                pipe.write_all(&frame).await?;
                drop(pipe);
                ensure!(ffmpeg.wait().await?.success(), "ffmpeg failed");
                println!("{}", path.display());
            }
            Post::Cues(_) => {}
            Post::Doubt(what) => eprintln!("DRAFT: {what}"),
            Post::Done(None) => return Ok(()),
            Post::Done(Some(error)) => anyhow::bail!("the page failed: {error}"),
        }
    }
}

async fn film(
    args: &RenderArgs,
    inbox: &mut mpsc::Receiver<Post>,
    voice: Option<&[Line]>,
) -> Result<()> {
    let stem = args.out.with_extension("");
    let silent = PathBuf::from(format!("{}-silent.mp4", stem.display()));
    let mut ffmpeg = encoder(args, &silent)
        .spawn()
        .context("cannot start ffmpeg")?;
    let mut pipe = ffmpeg.stdin.take().context("no pipe to ffmpeg")?;
    let (mut frames, mut cues, began) = (0u32, Value::Null, Instant::now());
    loop {
        match next(inbox).await? {
            Post::Frame(frame) => {
                args.check(&frame)?;
                pipe.write_all(&frame).await?;
                frames += 1;
                if frames.is_multiple_of(args.fps * 10) {
                    eprintln!(
                        "{} s of film after {} s",
                        frames / args.fps,
                        began.elapsed().as_secs()
                    );
                }
            }
            Post::Cues(list) => cues = list,
            Post::Doubt(what) => eprintln!("DRAFT: {what}"),
            Post::Done(None) => break,
            Post::Done(Some(error)) => anyhow::bail!("the page failed: {error}"),
        }
    }
    drop(pipe);
    ensure!(ffmpeg.wait().await?.success(), "ffmpeg failed");
    std::fs::write(
        format!("{}.cues.json", stem.display()),
        serde_json::to_string_pretty(&cues)?,
    )?;
    let secs = f64::from(frames) / f64::from(args.fps);
    let wav = PathBuf::from(format!("{}.wav", stem.display()));
    let starts: BTreeMap<String, f64> = cues["lines"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|l| Some((l["id"].as_str()?.to_string(), l["t"].as_f64()?)))
        .collect();
    let mut spoken = Vec::new();
    if let Some(voice) = voice {
        for line in voice.iter().filter(|l| !l.sound.is_empty()) {
            if let Some(at) = starts.get(&line.id) {
                #[allow(clippy::cast_possible_truncation)]
                spoken.push((*at as f32, line.sound.as_slice()));
            }
        }
        std::fs::write(
            format!("{}.srt", stem.display()),
            narration::subtitles(voice, &starts)?,
        )?;
    }
    score::write(&wav, &cues["sounds"], secs, &spoken)?;
    let status = Command::new("ffmpeg")
        .args(["-y", "-loglevel", "error", "-i"])
        .arg(&silent)
        .arg("-i")
        .arg(&wav)
        .args([
            "-map", "0:v", "-map", "1:a", "-c:v", "copy", "-c:a", "aac", "-b:a", "256k",
        ])
        .args(["-movflags", "+faststart", "-shortest"])
        .arg(&args.out)
        .status()
        .await?;
    ensure!(status.success(), "ffmpeg could not add the sound");
    std::fs::remove_file(&wav)?;
    println!(
        "{} and {}: {secs:.1} s, {frames} frames",
        args.out.display(),
        silent.display()
    );
    Ok(())
}
