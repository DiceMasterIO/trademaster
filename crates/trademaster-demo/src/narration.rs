//! The voice: the script, and one recording for every line of it.
//!
//! The film follows the voice. Without a recording the length of a line is estimated from its
//! text, so that a silent film can be made and checked.

use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::process::Command;

/// Samples per second of the voice, mono.
pub const RATE: usize = 48_000;
/// Speed used while a recording is missing, in units of [`weight`] per second.
const USUAL_SPEED: f64 = 15.5;
/// Quieter than this is silence: -45 dB.
const SILENCE: f32 = 0.0056;

/// One spoken line.
#[derive(Debug, Clone, Serialize)]
pub struct Line {
    /// Such as `04-02`.
    pub id: String,
    /// Such as `04-the-trade`.
    pub chapter: String,
    /// Heading of the chapter.
    pub title: String,
    /// What is said.
    pub text: String,
    /// How long that takes, without silence before and after it.
    pub secs: f64,
    /// Seconds from the start of the speech to each word, if `words.json` has them.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub words: Option<Vec<f64>>,
    /// The recording is known to be of an older text and must be replaced.
    pub outdated: bool,
    /// The speech; empty while the recording is missing.
    #[serde(skip)]
    pub sound: Vec<f32>,
}

/// How long a text takes to say, in characters: letters and spaces count one, and punctuation
/// as much as the pause it causes. The page uses the same measure to find words in a line.
fn weight(text: &str) -> f64 {
    text.chars()
        .map(|c| match c {
            ',' | ':' => 4.0,
            '.' | '?' | '!' => 7.0,
            _ => 1.0,
        })
        .sum()
}

/// Reads the tables of `script.md`.
fn parse(script: &str) -> Result<Vec<Line>> {
    let (mut chapter, mut title) = (String::new(), String::new());
    let mut lines = Vec::new();
    for row in script.lines() {
        if let Some((name, heading)) = row.strip_prefix("## ").and_then(|h| h.split_once(": ")) {
            (chapter, title) = (name.to_string(), heading.to_string());
        }
        let cells: Vec<&str> = row.split('|').map(str::trim).collect();
        let [_, id, text, _, _] = cells.as_slice() else {
            continue;
        };
        let is_id = id.len() == 5
            && id
                .split_once('-')
                .is_some_and(|(a, b)| a.parse::<u8>().is_ok() && b.parse::<u8>().is_ok());
        if !is_id {
            continue;
        }
        ensure!(
            chapter.starts_with(&id[..2]),
            "line {id} is in chapter {chapter}"
        );
        lines.push(Line {
            id: (*id).to_string(),
            chapter: chapter.clone(),
            title: title.clone(),
            text: (*text).to_string(),
            secs: weight(text) / USUAL_SPEED,
            words: None,
            outdated: false,
            sound: Vec::new(),
        });
    }
    ensure!(!lines.is_empty(), "the script has no lines");
    Ok(lines)
}

/// Decodes a recording.
fn decode(path: &Path) -> Result<Vec<f32>> {
    let output = Command::new("ffmpeg")
        .args(["-loglevel", "error", "-i"])
        .arg(path)
        .args(["-ac", "1", "-ar", &RATE.to_string(), "-f", "f32le", "-"])
        .output()
        .context("cannot run ffmpeg")?;
    ensure!(
        output.status.success(),
        "cannot read {}: {}",
        path.display(),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(output
        .stdout
        .as_chunks::<4>()
        .0
        .iter()
        .map(|b| f32::from_le_bytes(*b))
        .collect())
}

/// Cuts the silence off both ends, leaving a little so that no breath is lost. Returns the
/// speech and how many seconds were cut off before it.
#[allow(clippy::cast_precision_loss)]
fn trim(sound: &[f32]) -> Option<(Vec<f32>, f64)> {
    const FRAME: usize = RATE / 100;
    let loud = |c: &[f32]| (c.iter().map(|v| v * v).sum::<f32>() / c.len() as f32).sqrt() > SILENCE;
    let frames: Vec<bool> = sound.chunks(FRAME).map(loud).collect();
    let first = frames.iter().position(|l| *l)?.saturating_sub(3) * FRAME;
    let last = (frames.iter().rposition(|l| *l)? + 9) * FRAME;
    let speech = sound[first..last.min(sound.len())].to_vec();
    Some((speech, first as f64 / RATE as f64))
}

/// Reads the script and the recordings `01-01.mp3` and so on from `audio`, as far as they
/// exist.
///
/// `words.json` in the same directory may have the start of every word, in seconds from the
/// start of the clip: `{"01-01": [0.0, 0.31, ..]}`, one number per word of the script.
///
/// `outdated-clips.json` next to the script lists recordings of an older text by their SHA-256.
/// A film with one of them is refused until the file has been replaced.
pub fn load(script: &Path, audio: &Path) -> Result<Vec<Line>> {
    let text = std::fs::read_to_string(script)
        .with_context(|| format!("cannot read {}", script.display()))?;
    let mut lines = parse(&text)?;
    let words: BTreeMap<String, Vec<f64>> = match std::fs::read_to_string(audio.join("words.json"))
    {
        Ok(text) => serde_json::from_str(&text).context("cannot read words.json")?,
        Err(_) => BTreeMap::new(),
    };
    let outdated: BTreeMap<String, String> =
        match std::fs::read_to_string(script.with_file_name("outdated-clips.json")) {
            Ok(text) => serde_json::from_str(&text).context("cannot read outdated-clips.json")?,
            Err(_) => BTreeMap::new(),
        };
    let mut missing = Vec::new();
    for line in &mut lines {
        let path = ["mp3", "wav"]
            .iter()
            .map(|kind| audio.join(format!("{}.{kind}", line.id)))
            .find(|path| path.is_file());
        let Some(path) = path else {
            missing.push(line.id.as_str());
            continue;
        };
        let (speech, before) =
            trim(&decode(&path)?).with_context(|| format!("{} is silent", path.display()))?;
        #[allow(clippy::cast_precision_loss)]
        let secs = speech.len() as f64 / RATE as f64;
        let hash = hex::encode(Sha256::digest(std::fs::read(&path)?));
        line.outdated = outdated.get(&line.id).is_some_and(|old| *old == hash);
        line.secs = secs;
        line.sound = speech;
        if let Some(starts) = words.get(&line.id) {
            let count = line.text.split_whitespace().count();
            ensure!(
                starts.len() == count,
                "words.json has {} words for {}, the script has {count}",
                starts.len(),
                line.id
            );
            line.words = Some(starts.iter().map(|at| (at - before).max(0.0)).collect());
        }
    }
    if !missing.is_empty() {
        eprintln!("no recording for {}; silent there", missing.join(", "));
    }
    Ok(lines)
}

/// The separate load test that chapter 15 quotes. Written by whoever ran it, never by this
/// program. Every field is needed; `docs/demo.md` explains them.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Measured {
    /// Processor.
    pub machine: String,
    /// What the numbers depend on: what shared the machine, and durability.
    pub settings: String,
    /// Day of the measurement.
    pub date: String,
    /// Players in the scaling test, who do not pause between two calls.
    pub scaling_players: u32,
    /// The same players on more and more servers.
    pub scaling: Vec<Scaling>,
    /// Players with pauses, as many as were online at once. One to three results.
    pub players: Vec<Online>,
    /// The long run with faults.
    pub endurance: Endurance,
}

/// One step of the scaling test.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scaling {
    /// Game server processes.
    pub pods: u32,
    /// Calls answered per second, all servers together.
    pub calls_per_second: f64,
}

/// One result with a number of players online at once.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Online {
    /// Players online at once.
    pub players: u32,
    /// Game server processes.
    pub pods: u32,
    /// Calls answered per second, all servers together.
    pub calls_per_second: f64,
    /// 99th percentile of the latency of all calls in milliseconds.
    pub p99_ms: f64,
    /// A few words on what this result is.
    pub note: String,
}

/// The long run with faults.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Endurance {
    /// Length in minutes.
    pub minutes: u32,
    /// Players online at once.
    pub players: u32,
    /// Servers killed with SIGKILL.
    pub servers_killed: u32,
    /// Times all database connections were cut or went silent.
    pub connections_cut: u32,
    /// Times every server was replaced.
    pub rolling_updates: u32,
    /// Restarts and kills of the database.
    pub database_faults: u32,
    /// Changes the players were told had happened, all compared with the database.
    pub confirmed_changes: u64,
    /// Coins missing at the end.
    pub lost: u64,
    /// Items that existed more often than they were made.
    pub duplicated: u64,
}

impl Measured {
    /// Reads the file; an absent one is `None`, an incomplete or impossible one an error.
    pub fn read(path: &Path) -> Result<Option<Self>> {
        let Ok(text) = std::fs::read_to_string(path) else {
            return Ok(None);
        };
        let read = || -> Result<Self> {
            let m: Self = serde_json::from_str(&text)?;
            m.check()?;
            Ok(m)
        };
        read()
            .map(Some)
            .with_context(|| format!("cannot use {}", path.display()))
    }

    fn check(&self) -> Result<()> {
        let texts = [&self.machine, &self.settings, &self.date];
        let mut texts = texts
            .into_iter()
            .chain(self.players.iter().map(|p| &p.note));
        ensure!(texts.all(|t| !t.trim().is_empty()), "a text is empty");
        ensure!(
            self.scaling_players > 0
                && self.scaling.len() >= 2
                && self.scaling.iter().all(|s| s.calls_per_second > 0.0)
                && self.scaling.iter().all(|s| s.pods > 0)
                && self.scaling.is_sorted_by(|a, b| a.pods < b.pods),
            "`scaling` needs at least two steps with more and more pods, and no zeros"
        );
        ensure!(
            (1..=3).contains(&self.players.len())
                && self.players.iter().all(|p| p.players > 0 && p.pods > 0)
                && self
                    .players
                    .iter()
                    .all(|p| p.calls_per_second > 0.0 && p.p99_ms > 0.0),
            "`players` needs one to three results without zeros"
        );
        // Zeros among the faults are possible, and so is a loss: the film shows what is here.
        let e = &self.endurance;
        ensure!(
            e.minutes > 0 && e.players > 0 && e.confirmed_changes > 0,
            "`endurance` needs its length, players and confirmed changes"
        );
        Ok(())
    }
}

/// Subtitles for lines at the given start times.
pub fn subtitles(lines: &[Line], starts: &BTreeMap<String, f64>) -> Result<String> {
    #[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
    let clock = |secs: f64| {
        let ms = (secs * 1_000.0).round() as u64;
        format!(
            "{:02}:{:02}:{:02},{:03}",
            ms / 3_600_000,
            ms / 60_000 % 60,
            ms / 1_000 % 60,
            ms % 1_000
        )
    };
    let mut out = String::new();
    let mut n = 0;
    for line in lines {
        let Some(start) = starts.get(&line.id) else {
            continue;
        };
        // At most two rows of 42 characters at a time.
        let mut parts: Vec<String> = vec![String::new()];
        for word in line.text.split_whitespace() {
            let Some(last) = parts.last_mut() else {
                bail!("no text");
            };
            if last.len() + word.len() + 1 > 84 {
                parts.push(word.to_string());
            } else {
                if !last.is_empty() {
                    last.push(' ');
                }
                last.push_str(word);
            }
        }
        #[allow(clippy::cast_precision_loss)]
        let share = |part: &str| part.len() as f64 / line.text.len().max(1) as f64 * line.secs;
        let mut at = *start;
        for part in &parts {
            n += 1;
            let end = at + share(part);
            let middle = part.len() / 2;
            let text = match part.char_indices().filter(|(_, c)| *c == ' ') {
                spaces if part.len() > 42 => spaces
                    .min_by_key(|(i, _)| i.abs_diff(middle))
                    .map_or(part.clone(), |(i, _)| {
                        format!("{}\n{}", &part[..i], &part[i + 1..])
                    }),
                _ => part.clone(),
            };
            writeln!(out, "{n}\n{} --> {}\n{text}\n", clock(at), clock(end))?;
            at = end;
        }
    }
    Ok(out)
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    const SCRIPT: &str = include_str!("../../../demo/voiceover/script.md");

    #[test]
    fn the_script_is_complete() {
        assert_eq!(parse(SCRIPT).unwrap().len(), 93);
    }

    #[test]
    fn silence_around_the_speech_is_cut_off() {
        let mut sound = vec![0.0; RATE / 2];
        sound.extend((0..RATE).map(|i| if i % 2 == 0 { 0.2 } else { -0.2 }));
        sound.extend(vec![0.001; RATE]);
        let (speech, before) = trim(&sound).unwrap();
        assert!((before - 0.47).abs() < 0.011, "{before}");
        assert_eq!(speech.len(), RATE * 111 / 100);
        assert!(trim(&[0.001; RATE]).is_none());
    }

    /// Obviously invented numbers. Real ones belong into `demo/voiceover/scale-results.json`.
    fn invented() -> serde_json::Value {
        serde_json::json!({
            "machine": "Abacus with 7 beads", "settings": "all in one drawer", "date": "1111-11-11",
            "scaling_players": 11,
            "scaling": [{ "pods": 1, "calls_per_second": 11.1 }, { "pods": 2, "calls_per_second": 22.2 }],
            "players": [{ "players": 33, "pods": 3, "calls_per_second": 3.3, "p99_ms": 333.0,
                          "note": "invented" }],
            "endurance": { "minutes": 1, "players": 11, "servers_killed": 0, "connections_cut": 1,
                           "rolling_updates": 1, "database_faults": 1, "confirmed_changes": 111,
                           "lost": 0, "duplicated": 0 }
        })
    }

    #[test]
    fn measured_numbers_must_be_complete() {
        let path = std::env::temp_dir().join(format!("tm-scale-{}.json", uuid::Uuid::new_v4()));
        assert!(Measured::read(&path).unwrap().is_none());
        let read = |value: &serde_json::Value| {
            std::fs::write(&path, value.to_string()).unwrap();
            Measured::read(&path)
        };
        assert_eq!(read(&invented()).unwrap().unwrap().scaling.len(), 2);

        // Without any one field, at every level, the file is refused.
        for place in ["", "/scaling/0", "/players/0", "/endurance"] {
            let fields = invented().pointer(place).unwrap().clone();
            for name in fields.as_object().unwrap().keys() {
                let mut value = invented();
                let object = value.pointer_mut(place).unwrap().as_object_mut().unwrap();
                object.remove(name);
                assert!(read(&value).is_err(), "accepted without {place}/{name}");
            }
        }
        let cases = [
            ("/machine", serde_json::json!(" ")),
            ("/players", serde_json::json!([])),
            ("/players/0/p99_ms", serde_json::json!(0.0)),
            ("/scaling/1/pods", serde_json::json!(1)),
            ("/endurance/confirmed_changes", serde_json::json!(0)),
        ];
        for (place, wrong) in cases {
            let mut value = invented();
            *value.pointer_mut(place).unwrap() = wrong;
            assert!(read(&value).is_err(), "accepted a wrong {place}");
        }
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn subtitles_are_timed_and_short() {
        let mut lines = parse(SCRIPT).unwrap();
        lines.truncate(4);
        let starts = BTreeMap::from([("01-04".to_string(), 61.5)]);
        let text = subtitles(&lines, &starts).unwrap();
        assert!(text.starts_with("1\n00:01:01,500 --> 00:01:"), "{text}");
        assert!(text.lines().all(|l| l.chars().count() <= 60), "{text}");
    }
}
