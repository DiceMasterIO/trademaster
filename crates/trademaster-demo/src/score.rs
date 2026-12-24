//! The sound of the film, computed from its cue sheet. No samples, no recordings.
//!
//! A quiet bed of slow chords, water, and plucked notes, and a sound for every cue.

use anyhow::Result;
use serde_json::Value;
use std::f32::consts::TAU;
use std::io::Write;
use std::path::Path;

const RATE: u32 = 48_000;
#[allow(clippy::cast_precision_loss)]
const FR: f32 = RATE as f32;

/// Chords of the bed as MIDI notes, one after the other.
const CHORDS: [[f32; 5]; 6] = [
    [38.0, 50.0, 57.0, 60.0, 65.0],
    [34.0, 46.0, 53.0, 57.0, 62.0],
    [41.0, 48.0, 53.0, 57.0, 64.0],
    [36.0, 48.0, 55.0, 60.0, 64.0],
    [38.0, 50.0, 57.0, 62.0, 65.0],
    [33.0, 45.0, 52.0, 57.0, 62.0],
];
const CHORD_SECS: f32 = 7.0;
/// Loudness of the music alone, chords and plucked notes: 3 dB below what the parts are written
/// at. Water, effects and voice are not affected.
const MUSIC: f32 = 0.708;
/// Notes the plucked line may use.
const SCALE: [f32; 9] = [62.0, 65.0, 67.0, 69.0, 72.0, 74.0, 77.0, 79.0, 81.0];

/// A small random number generator, so that the same film always sounds the same.
struct Dice(u32);

impl Dice {
    /// A number from -1 to 1.
    #[allow(clippy::cast_precision_loss)]
    fn roll(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 17;
        self.0 ^= self.0 << 5;
        self.0 as f32 / u32::MAX as f32 * 2.0 - 1.0
    }
    /// A number from 0 to 1.
    fn chance(&mut self) -> f32 {
        self.roll().abs()
    }
}

fn hertz(note: f32) -> f32 {
    440.0 * 2f32.powf((note - 69.0) / 12.0)
}

#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)]
fn frame(secs: f32) -> usize {
    (secs.max(0.0) * FR) as usize
}

/// Stereo sound: what is heard directly, and what goes to the reverb.
struct Mix {
    dry: Vec<[f32; 2]>,
    wet: Vec<[f32; 2]>,
}

/// One tone.
#[derive(Clone, Copy)]
struct Tone {
    /// Start in seconds.
    at: f32,
    hertz: f32,
    /// Loudness.
    gain: f32,
    /// Seconds until it has faded to a third.
    decay: f32,
    /// From -1 left to 1 right.
    pan: f32,
    /// Share that goes to the reverb.
    echo: f32,
}

impl Mix {
    #[allow(clippy::cast_precision_loss)]
    fn add(&mut self, at: f32, secs: f32, pan: f32, echo: f32, mut wave: impl FnMut(f32) -> f32) {
        let (left, right) = ((1.0 - pan).min(1.0), (1.0 + pan).min(1.0));
        let first = frame(at);
        for i in 0..frame(secs) {
            let Some(dry) = self.dry.get_mut(first + i) else {
                return;
            };
            let v = wave(i as f32 / FR);
            let wet = &mut self.wet[first + i];
            for (side, k) in [left, right].into_iter().enumerate() {
                dry[side] += v * k;
                wet[side] += v * k * echo;
            }
        }
    }

    /// A struck or plucked tone: `parts` are overtones as (multiple, loudness, relative decay).
    fn strike(&mut self, t: Tone, parts: &[(f32, f32, f32)]) {
        for (multiple, loud, shorter) in parts {
            let (f, d) = (t.hertz * multiple, t.decay * shorter);
            if f > 15_000.0 {
                continue;
            }
            self.add(t.at, d * 5.0, t.pan, t.echo, |s| {
                (TAU * f * s).sin() * (-s / d).exp() * (s / 0.003).min(1.0) * loud * t.gain
            });
        }
    }

    /// Filtered noise: a low-pass at `cut` hertz and a high-pass at `floor`.
    fn noise(&mut self, dice: &mut Dice, at: f32, gain: f32, decay: f32, cut: f32, floor: f32) {
        let (a, b) = (
            1.0 - (-TAU * cut / FR).exp(),
            1.0 - (-TAU * floor / FR).exp(),
        );
        let (mut low, mut base) = (0.0, 0.0);
        self.add(at, decay * 5.0, 0.0, 0.35, |s| {
            low += a * (dice.roll() - low);
            base += b * (low - base);
            (low - base) * (-s / decay).exp() * (s / 0.002).min(1.0) * gain
        });
    }

    /// A tone whose pitch slides from one frequency to another.
    fn slide(&mut self, at: f32, from: f32, to: f32, secs: f32, gain: f32) {
        let mut phase = 0.0;
        self.add(at, secs * 3.0, 0.0, 0.4, |s| {
            phase += TAU * (to + (from - to) * (-s / (secs * 0.25)).exp()) / FR;
            phase.sin() * (-s / secs).exp() * (s / 0.004).min(1.0) * gain
        });
    }
}

const BELL: [(f32, f32, f32); 5] = [
    (1.0, 1.0, 1.0),
    (2.0, 0.45, 0.7),
    (2.76, 0.3, 0.5),
    (5.4, 0.16, 0.28),
    (8.9, 0.07, 0.15),
];
const PLUCK: [(f32, f32, f32); 4] = [
    (1.0, 1.0, 1.0),
    (2.0, 0.35, 0.5),
    (3.0, 0.12, 0.3),
    (4.02, 0.06, 0.2),
];
const METAL: [(f32, f32, f32); 6] = [
    (1.0, 0.5, 1.0),
    (1.51, 0.6, 0.9),
    (2.43, 0.5, 0.75),
    (3.87, 0.4, 0.5),
    (5.31, 0.25, 0.35),
    (7.7, 0.18, 0.2),
];

#[allow(clippy::too_many_lines)]
fn cue(mix: &mut Mix, dice: &mut Dice, name: &str, at: f32, power: f32) {
    let tone = |at: f32, note: f32, gain: f32, decay: f32, pan: f32| Tone {
        at,
        hertz: hertz(note),
        gain: gain * power,
        decay,
        pan,
        echo: 0.5,
    };
    match name {
        "soft" => mix.strike(tone(at, 74.0, 0.07, 0.8, 0.2), &PLUCK),
        "swell" | "dawn" => {
            for (i, note) in [50.0, 57.0, 62.0, 65.0, 69.0].into_iter().enumerate() {
                let f = hertz(note);
                #[allow(clippy::cast_precision_loss)]
                let pan = (i as f32 - 2.0) * 0.3;
                mix.add(at, 5.0, pan, 0.9, |s| {
                    ((TAU * f * s).sin() + 0.3 * (TAU * f * 2.003 * s).sin())
                        * (s / 1.6).min(1.0)
                        * ((5.0 - s) / 3.0).clamp(0.0, 1.0)
                        * 0.032
                        * power
                });
            }
        }
        "chime" => {
            for (i, note) in [74.0, 77.0, 81.0, 86.0].into_iter().enumerate() {
                #[allow(clippy::cast_precision_loss)]
                let i = i as f32;
                mix.strike(
                    tone(at + i * 0.085, note, 0.085, 1.4, i * 0.3 - 0.45),
                    &BELL,
                );
            }
        }
        "coin" => {
            for (late, note) in [(0.0, 93.0), (0.07, 98.0), (0.16, 95.0)] {
                mix.strike(tone(at + late, note, 0.05, 0.18, 0.25), &METAL);
            }
        }
        "steel" => {
            mix.strike(tone(at, 81.0, 0.075, 0.9, -0.1), &METAL);
            mix.noise(dice, at, 0.10 * power, 0.10, 9_000.0, 3_000.0);
        }
        "paper" => mix.noise(dice, at, 0.16 * power, 0.07, 5_200.0, 900.0),
        "stamp" => {
            mix.slide(at, 190.0, 70.0, 0.12, 0.34 * power);
            mix.noise(dice, at, 0.16 * power, 0.03, 2_600.0, 200.0);
        }
        "gavel" => {
            for late in [0.0, 0.24] {
                mix.slide(at + late, 320.0, 130.0, 0.07, 0.36 * power);
                mix.noise(dice, at + late, 0.22 * power, 0.022, 3_500.0, 300.0);
            }
        }
        "tick" => mix.strike(tone(at, 96.0, 0.05, 0.035, 0.0), &PLUCK),
        "refuse" => {
            mix.strike(tone(at, 50.0, 0.17, 0.35, -0.1), &PLUCK);
            mix.strike(tone(at + 0.13, 44.0, 0.17, 0.5, 0.1), &PLUCK);
        }
        "crack" => {
            for _ in 0..7 {
                let late = dice.chance() * 0.16;
                mix.noise(dice, at + late, 0.20 * power, 0.012, 7_500.0, 1_200.0);
            }
            mix.slide(at, 240.0, 90.0, 0.10, 0.2 * power);
        }
        "low" => {
            mix.slide(at, 74.0, 36.0, 1.5, 0.42 * power);
            mix.noise(dice, at, 0.10 * power, 0.5, 420.0, 40.0);
        }
        // Tension that rises until something happens.
        "hold" => {
            for f in [146.8, 155.6, 220.4] {
                mix.add(at, 4.1, 0.0, 0.7, |s| {
                    (TAU * f * s + 1.5 * (TAU * 5.1 * s).sin()).sin()
                        * (s / 3.8).min(1.0).powi(2)
                        * ((4.1 - s) / 0.12).min(1.0)
                        * 0.055
                        * power
                });
            }
        }
        "break" => {
            mix.slide(at, 150.0, 38.0, 0.9, 0.5 * power);
            mix.strike(tone(at, 76.0, 0.09, 1.2, -0.5), &METAL);
            mix.strike(tone(at + 0.03, 77.0, 0.09, 1.2, 0.5), &METAL);
            mix.noise(dice, at, 0.26 * power, 0.09, 6_500.0, 500.0);
        }
        "rattle" => {
            for i in 0u8..64 {
                let i = f32::from(i) / 64.0;
                let note = 84.0 + (dice.chance() * 10.0).floor();
                mix.strike(
                    tone(at + 0.4 + i * 3.8, note, 0.022, 0.05, dice.roll() * 0.7),
                    &METAL,
                );
            }
        }
        // A machine dies.
        "kill" => {
            mix.slide(at, 420.0, 28.0, 1.1, 0.6 * power);
            mix.noise(dice, at, 0.36 * power, 0.16, 3_800.0, 60.0);
            mix.noise(dice, at + 0.04, 0.16 * power, 0.9, 700.0, 30.0);
        }
        // And comes back.
        "revive" => {
            let mut phase = 0.0;
            mix.add(at, 1.7, 0.0, 0.6, |s| {
                phase += TAU * (70.0 + 300.0 * (s / 1.5).powi(2)) / FR;
                phase.sin() * (s / 1.4).min(1.0) * ((1.7 - s) / 0.25).min(1.0) * 0.13 * power
            });
            cue(mix, dice, "chime", at + 1.45, power);
        }
        "whoosh" => {
            let (mut low, mut base) = (0.0, 0.0);
            mix.add(at, 1.8, 0.0, 0.5, |s| {
                let k = (s / 1.8 * std::f32::consts::PI).sin();
                low += (0.02 + 0.10 * k) * (dice.roll() - low);
                base += 0.012 * (low - base);
                (low - base) * k * 0.42 * power
            });
        }
        _ => {}
    }
}

/// How loud the bed is: quieter while a cue wants silence around it.
fn bed_level(cues: &[(f32, String, f32)], t: f32) -> f32 {
    let mut level = 1.0f32;
    for (at, name, _) in cues {
        let (depth, secs) = match name.as_str() {
            "hold" => (0.15, 4.2),
            "kill" => (0.0, 3.4),
            "break" => (0.35, 2.2),
            _ => continue,
        };
        let s = t - at;
        if (-0.3..secs + 2.0).contains(&s) {
            let k = ((s + 0.3) / 0.3).clamp(0.0, 1.0) * (1.0 - ((s - secs) / 2.0).clamp(0.0, 1.0));
            level = level.min(1.0 - k * (1.0 - depth));
        }
    }
    level
}

#[allow(clippy::cast_precision_loss)]
fn bed(mix: &mut Mix, dice: &mut Dice, cues: &[(f32, String, f32)], secs: f32) {
    let levels: Vec<f32> = (0..=frame(secs) / 480)
        .map(|i| bed_level(cues, i as f32 * 480.0 / FR))
        .collect();
    let level = |t: f32| levels.get(frame(t) / 480).copied().unwrap_or(0.0);
    let mut start = 0.0;
    let mut n = 0usize;
    while start < secs {
        for (voice, note) in CHORDS[n % CHORDS.len()].into_iter().enumerate() {
            let pan = voice as f32 * 0.35 - 0.7;
            let loud = MUSIC * if voice == 0 { 0.034 } else { 0.0125 };
            for (detune, side) in [(0.9985, -0.25), (1.0015, 0.25)] {
                let f = hertz(note) * detune;
                let (length, from) = (CHORD_SECS + 3.0, start);
                let pan = (pan + side).clamp(-0.9, 0.9);
                mix.add(start, length, pan, 0.7, |s| {
                    let shape = (s / 3.0).min(1.0) * ((length - s) / 3.0).clamp(0.0, 1.0);
                    let w = TAU * f * s;
                    (w.sin() + 0.42 * (2.0 * w).sin() + 0.16 * (3.0 * w).sin())
                        * shape
                        * loud
                        * level(from + s)
                });
            }
        }
        start += CHORD_SECS;
        n += 1;
    }
    // Plucked notes, now and then.
    let mut t = 3.0;
    let mut place = 3usize;
    while t < secs - 3.0 {
        if dice.chance() < 0.62 {
            let step = if dice.roll() > 0.0 {
                1
            } else {
                SCALE.len() - 1
            };
            place = (place + step) % SCALE.len();
            let tone = Tone {
                at: t,
                hertz: hertz(SCALE[place]),
                gain: MUSIC * 0.032 * level(t),
                decay: 1.1,
                pan: dice.roll() * 0.6,
                echo: 0.9,
            };
            mix.strike(tone, &PLUCK);
        }
        t += if dice.chance() < 0.3 { 0.4375 } else { 0.875 };
    }
    // Water.
    let (mut l, mut r) = (0.0, 0.0);
    for (i, out) in mix.dry.iter_mut().enumerate() {
        let t = i as f32 / FR;
        let wave = 0.55 + 0.45 * (TAU * t / 9.3).sin() * (TAU * t / 23.0).cos();
        l += 0.028 * (dice.roll() - l);
        r += 0.028 * (dice.roll() - r);
        let gain = 0.085 * wave * (0.4 + 0.6 * level(t));
        out[0] += l * gain;
        out[1] += r * gain;
    }
}

/// Four crossed delay lines with damping: a simple, smooth hall.
fn hall(wet: &[[f32; 2]], dry: &mut [[f32; 2]]) {
    const LENGTHS: [usize; 4] = [2_393, 3_169, 4_057, 5_003];
    let mut lines = LENGTHS.map(|n| vec![0.0f32; n]);
    let mut damp = [0.0f32; 4];
    for (i, (input, out)) in wet.iter().zip(dry).enumerate() {
        let mut heard = [0.0; 4];
        for (k, line) in lines.iter().enumerate() {
            damp[k] += 0.38 * (line[i % LENGTHS[k]] - damp[k]);
            heard[k] = damp[k];
        }
        let half = heard.iter().sum::<f32>() * 0.5;
        for (k, line) in lines.iter_mut().enumerate() {
            line[i % LENGTHS[k]] = input[k % 2] * 0.5 + (heard[k] - half) * 0.86;
        }
        out[0] += (heard[0] + heard[2]) * 0.62;
        out[1] += (heard[1] + heard[3]) * 0.62;
    }
}

/// Loudness every line is brought to, as the root mean square of its spoken parts.
const VOICE_LEVEL: f32 = 0.115;

/// What to multiply a line with, so that all are equally loud. At most a factor of three, so
/// that a clip with little speech does not become noise.
#[allow(clippy::cast_precision_loss, clippy::cast_possible_truncation)]
fn levelled(sound: &[f32]) -> f32 {
    let loud = sound.iter().filter(|v| v.abs() > 0.01);
    let (sum, n) = loud.fold((0.0f64, 0u64), |(sum, n), v| {
        (sum + f64::from(v * v), n + 1)
    });
    if n == 0 {
        return 0.0;
    }
    (VOICE_LEVEL / (sum / n as f64).sqrt() as f32).clamp(0.33, 3.0)
}

/// Lowers everything else while somebody speaks, and lays the voice over it.
#[allow(clippy::cast_precision_loss)]
fn speak(mix: &mut [[f32; 2]], spoken: &[(f32, &[f32])]) {
    let speaking = |t: f32| {
        spoken
            .iter()
            .map(|(at, s)| {
                let end = at + s.len() as f32 / FR;
                ((t - at + 0.25) / 0.25).clamp(0.0, 1.0) * ((end + 0.55 - t) / 0.55).clamp(0.0, 1.0)
            })
            .fold(0.0f32, f32::max)
    };
    for (block, frames) in mix.chunks_mut(240).enumerate() {
        let quiet = 1.0 - 0.72 * speaking(block as f32 * 240.0 / FR);
        for out in frames {
            *out = out.map(|v| v * quiet);
        }
    }
    for (at, s) in spoken {
        let (first, fade, gain) = (frame(*at), 400.0, levelled(s));
        for (i, v) in s.iter().enumerate() {
            let Some(out) = mix.get_mut(first + i) else {
                break;
            };
            let edge = (i.min(s.len() - i) as f32 / fade).min(1.0);
            *out = out.map(|o| o + v * gain * edge);
        }
    }
}

/// Writes the sound of a film of `secs` seconds as a WAV file. `spoken` has the lines of the
/// voice with their start in seconds.
#[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
pub fn write(path: &Path, cues: &Value, secs: f64, spoken: &[(f32, &[f32])]) -> Result<()> {
    let secs = secs as f32;
    let mut dice = Dice(0x7a3d_19c5);
    let n = frame(secs);
    let mut mix = Mix {
        dry: vec![[0.0; 2]; n],
        wet: vec![[0.0; 2]; n],
    };
    let cues: Vec<(f32, String, f32)> = cues
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| {
            Some((
                c["t"].as_f64()? as f32,
                c["name"].as_str()?.to_string(),
                c["power"].as_f64().unwrap_or(1.0) as f32,
            ))
        })
        .collect();
    bed(&mut mix, &mut dice, &cues, secs);
    for (at, name, power) in &cues {
        cue(&mut mix, &mut dice, name, *at, *power);
    }
    hall(&mix.wet, &mut mix.dry);
    let samples = &mut mix.dry;
    for (i, s) in samples.iter_mut().enumerate() {
        let t = i as f32 / FR;
        let fade = (t / 1.5).min(1.0) * ((secs - t) / 2.0).clamp(0.0, 1.0);
        *s = s.map(|v| v * 1.9 * fade);
    }
    speak(samples, spoken);
    // A soft ceiling instead of clipping.
    for s in samples.iter_mut() {
        *s = s.map(|v| {
            if v.abs() < 0.6 {
                v
            } else {
                v.signum() * (0.6 + 0.33 * ((v.abs() - 0.6) / 0.33).tanh())
            }
        });
    }
    let bytes = u32::try_from(n * 4)?;
    let mut out = std::io::BufWriter::new(std::fs::File::create(path)?);
    out.write_all(b"RIFF")?;
    out.write_all(&(36 + bytes).to_le_bytes())?;
    out.write_all(b"WAVEfmt ")?;
    out.write_all(&16u32.to_le_bytes())?;
    out.write_all(&[1, 0, 2, 0])?;
    out.write_all(&RATE.to_le_bytes())?;
    out.write_all(&(RATE * 4).to_le_bytes())?;
    out.write_all(&[4, 0, 16, 0])?;
    out.write_all(b"data")?;
    out.write_all(&bytes.to_le_bytes())?;
    for side in samples.iter().flatten() {
        out.write_all(&((side * 32_767.0) as i16).to_le_bytes())?;
    }
    out.flush()?;
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use serde_json::json;

    #[test]
    fn a_cue_is_heard_and_nothing_clips() {
        let path = std::env::temp_dir().join(format!("tm-score-{}.wav", uuid::Uuid::new_v4()));
        let cues = json!([{ "t": 1.0, "name": "kill" }, { "t": 1.5, "name": "break" }]);
        let voice = vec![0.02f32; 48_000];
        super::write(&path, &cues, 3.0, &[(2.0, &voice)]).unwrap();
        let data = std::fs::read(&path).unwrap();
        std::fs::remove_file(&path).unwrap();
        assert_eq!(data.len(), 44 + 3 * 48_000 * 4);
        let peak = data[44..]
            .chunks(2)
            .map(|b| i32::from(i16::from_le_bytes([b[0], b[1]])).abs())
            .max()
            .unwrap();
        assert!((3_000..32_000).contains(&peak), "peak {peak}");
    }
}
