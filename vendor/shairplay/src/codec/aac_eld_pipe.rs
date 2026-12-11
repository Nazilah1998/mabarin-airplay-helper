//! FFmpeg-backed low-delay AAC-ELD / AAC-LC decoder pipe for AirPlay type 96 mirroring audio.
//!
//! Wraps decrypted raw AAC access units inside a lightweight streaming Matroska (`A_AAC`)
//! container with `AudioSpecificConfig` so FFmpeg decodes ER-AAC-ELD (`ct=8`) and AAC-LC (`ct=4`)
//! directly to stereo 48kHz PCM in real time.

use std::collections::VecDeque;
use std::io::{Read, Write};
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use tracing::{info, warn};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AacProfile {
    Lc,
    Eld,
}

#[derive(Debug, Clone, Copy)]
pub(crate) struct AacPipeConfig {
    pub(crate) profile: AacProfile,
    pub(crate) sample_rate: u32,
    pub(crate) frame_length: u32,
    pub(crate) channels: u8,
}

impl AacPipeConfig {
    pub(crate) fn audio_specific_config(&self) -> Vec<u8> {
        let freq_idx: u8 = match self.sample_rate {
            96_000 => 0,
            88_200 => 1,
            64_000 => 2,
            48_000 => 3,
            44_100 => 4,
            32_000 => 5,
            24_000 => 6,
            22_050 => 7,
            16_000 => 8,
            _ => 4,
        };
        let ch = self.channels.clamp(1, 2);
        match self.profile {
            AacProfile::Eld => {
                // AOT 39 (escape 31 + ext 7), 4-bit freq_idx, 4-bit ch, frameLengthFlag=(spf==480)
                let frame_flag: u8 = if self.frame_length <= 480 { 1 } else { 0 };
                let b0 = 0xF8u8;
                let b1 = 0xE0u8 | ((freq_idx & 0x0F) << 1) | ((ch >> 3) & 0x01);
                let b2 = ((ch & 0x07) << 5) | (frame_flag << 4);
                vec![b0, b1, b2, 0x00]
            }
            AacProfile::Lc => {
                // AOT 2 (5 bits) | freq_idx (4 bits) | ch (4 bits) | 000
                let b0 = (2u8 << 3) | ((freq_idx >> 1) & 0x07);
                let b1 = ((freq_idx & 0x01) << 7) | ((ch & 0x0F) << 3);
                vec![b0, b1]
            }
        }
    }
}

fn ebml_vint(n: usize) -> Vec<u8> {
    if n < 0x7F {
        vec![0x80 | (n as u8)]
    } else if n < 0x3FFF {
        vec![0x40 | ((n >> 8) as u8), (n & 0xFF) as u8]
    } else {
        vec![
            0x20 | ((n >> 16) as u8),
            ((n >> 8) & 0xFF) as u8,
            (n & 0xFF) as u8,
        ]
    }
}

fn ebml_elem(id: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(id.len() + 3 + payload.len());
    out.extend_from_slice(id);
    out.extend_from_slice(&ebml_vint(payload.len()));
    out.extend_from_slice(payload);
    out
}

fn build_matroska_header(cfg: &AacPipeConfig) -> Vec<u8> {
    let ebml_body = [
        ebml_elem(&[0x42, 0x86], &[1]),
        ebml_elem(&[0x42, 0xF7], &[1]),
        ebml_elem(&[0x42, 0xF2], &[4]),
        ebml_elem(&[0x42, 0xF3], &[8]),
        ebml_elem(&[0x42, 0x82], b"matroska"),
        ebml_elem(&[0x42, 0x87], &[4]),
        ebml_elem(&[0x42, 0x85], &[2]),
    ]
    .concat();
    let ebml = ebml_elem(&[0x1A, 0x45, 0xDF, 0xA3], &ebml_body);

    let sr_f64 = f64::from(cfg.sample_rate).to_be_bytes();
    let audio_el = [
        ebml_elem(&[0xB5], &sr_f64),
        ebml_elem(&[0x9F], &[cfg.channels.clamp(1, 2)]),
    ]
    .concat();
    let asc = cfg.audio_specific_config();
    let track_entry_body = [
        ebml_elem(&[0xD7], &[1]),
        ebml_elem(&[0x73, 0xC5], &[1]),
        ebml_elem(&[0x83], &[2]),
        ebml_elem(&[0x86], b"A_AAC"),
        ebml_elem(&[0x63, 0xA2], &asc),
        ebml_elem(&[0xE1], &audio_el),
    ]
    .concat();
    let track_entry = ebml_elem(&[0xAE], &track_entry_body);
    let tracks = ebml_elem(&[0x16, 0x54, 0xAE, 0x6B], &track_entry);
    let info = ebml_elem(
        &[0x15, 0x49, 0xA9, 0x66],
        &ebml_elem(&[0x2A, 0xD7, 0xB1], &[0x0F, 0x42, 0x40]),
    );

    let mut out = Vec::with_capacity(ebml.len() + 12 + info.len() + tracks.len());
    out.extend_from_slice(&ebml);
    out.extend_from_slice(&[
        0x18, 0x53, 0x80, 0x67, 0x01, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF,
    ]);
    out.extend_from_slice(&info);
    out.extend_from_slice(&tracks);
    out
}

pub(crate) struct FfmpegAacPipe {
    child: Child,
    stdin: Option<ChildStdin>,
    decoded_chunks: Arc<Mutex<VecDeque<Vec<f32>>>>,
    reader_thread: Option<JoinHandle<()>>,
    err_thread: Option<JoinHandle<()>>,
    timecode_ms: u64,
    frame_step_ms: u64,
    out_sr: u32,
}

impl FfmpegAacPipe {
    pub(crate) fn spawn(cfg: AacPipeConfig, output_sample_rate: Option<u32>) -> Option<Self> {
        let out_sr = output_sample_rate.unwrap_or(cfg.sample_rate).max(8000);
        let ch = cfg.channels.clamp(1, 2);
        let mut cmd = Command::new("ffmpeg");
        cmd.args([
            "-hide_banner",
            "-loglevel",
            "error",
            "-flags",
            "low_delay",
            "-probesize",
            "2048",
            "-analyzeduration",
            "0",
            "-f",
            "matroska",
            "-i",
            "pipe:0",
            "-f",
            "s16le",
            "-ar",
            &out_sr.to_string(),
            "-ac",
            &ch.to_string(),
            "pipe:1",
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
        #[cfg(target_os = "windows")]
        {
            use std::os::windows::process::CommandExt;
            cmd.creation_flags(0x0800_0000);
        }

        let mut child = match cmd.spawn() {
            Ok(c) => c,
            Err(err) => {
                warn!("[AIRPLAY-AUDIO] failed to spawn ffmpeg for {:?}: {err}", cfg.profile);
                return None;
            }
        };

        let mut stdin = child.stdin.take()?;
        let mut stdout = child.stdout.take()?;
        let stderr = child.stderr.take();

        let header = build_matroska_header(&cfg);
        if stdin.write_all(&header).is_err() || stdin.flush().is_err() {
            let _ = child.kill();
            return None;
        }

        let decoded_chunks = Arc::new(Mutex::new(VecDeque::with_capacity(64)));
        let queue_ref = Arc::clone(&decoded_chunks);
        let frame_bytes = (cfg.frame_length as usize)
            .saturating_mul(usize::from(ch))
            .saturating_mul(2)
            .max(1920);
        let reader_thread = std::thread::Builder::new()
            .name("shairplay-aac-out".to_owned())
            .spawn(move || {
                let mut buf = vec![0u8; frame_bytes * 2];
                let mut carry = Vec::<u8>::with_capacity(4);
                loop {
                    match stdout.read(&mut buf) {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            carry.extend_from_slice(&buf[..n]);
                            let aligned = (carry.len() / 4) * 4;
                            if aligned == 0 {
                                continue;
                            }
                            let mut samples = Vec::with_capacity(aligned / 2);
                            for pair in carry[..aligned].chunks_exact(2) {
                                let s16 = i16::from_le_bytes([pair[0], pair[1]]);
                                samples.push(f32::from(s16) / 32768.0);
                            }
                            carry.drain(..aligned);
                            if let Ok(mut guard) = queue_ref.lock() {
                                if guard.len() > 256 {
                                    guard.pop_front();
                                }
                                guard.push_back(samples);
                            }
                        }
                    }
                }
            })
            .ok();

        let err_thread = stderr.and_then(|mut err_io| {
            std::thread::Builder::new()
                .name("shairplay-aac-err".to_owned())
                .spawn(move || {
                    let mut text = String::new();
                    let _ = err_io.read_to_string(&mut text);
                    for line in text.lines() {
                        let trimmed = line.trim();
                        if !trimmed.is_empty() {
                            warn!("[AIRPLAY-AUDIO-FFMPEG] {trimmed}");
                        }
                    }
                })
                .ok()
        });

        let step_ms = ((u64::from(cfg.frame_length) * 1000) / u64::from(cfg.sample_rate.max(1))).max(1);
        info!(
            "[AIRPLAY-AUDIO] FFmpeg {:?} pipe ready ({}Hz -> {}Hz, {}ch, spf={})",
            cfg.profile, cfg.sample_rate, out_sr, ch, cfg.frame_length
        );

        Some(Self {
            child,
            stdin: Some(stdin),
            decoded_chunks,
            reader_thread,
            err_thread,
            timecode_ms: 0,
            frame_step_ms: step_ms,
            out_sr,
        })
    }

    pub(crate) fn output_sample_rate(&self) -> u32 {
        self.out_sr
    }

    pub(crate) fn write_frame(&mut self, raw_aac: &[u8]) {
        if raw_aac.is_empty() {
            return;
        }
        let Some(ref mut stdin) = self.stdin else {
            return;
        };
        let tc_be = (self.timecode_ms as u32).to_be_bytes();
        self.timecode_ms = self.timecode_ms.saturating_add(self.frame_step_ms);

        let mut simple_block = Vec::with_capacity(4 + raw_aac.len());
        simple_block.extend_from_slice(&[0x81, 0x00, 0x00, 0x80]);
        simple_block.extend_from_slice(raw_aac);

        let mut cluster_body = Vec::with_capacity(16 + simple_block.len());
        cluster_body.extend_from_slice(&ebml_elem(&[0xE7], &tc_be));
        cluster_body.extend_from_slice(&ebml_elem(&[0xA3], &simple_block));
        let cluster = ebml_elem(&[0x1F, 0x43, 0xB6, 0x75], &cluster_body);

        if stdin.write_all(&cluster).is_err() || stdin.flush().is_err() {
            self.stdin = None;
        }
    }

    pub(crate) fn drain_samples(&self) -> Vec<Vec<f32>> {
        let Ok(mut guard) = self.decoded_chunks.lock() else {
            return Vec::new();
        };
        guard.drain(..).collect()
    }
}

impl Drop for FfmpegAacPipe {
    fn drop(&mut self) {
        self.stdin.take();
        let _ = self.child.kill();
        let _ = self.child.wait();
        if let Some(t) = self.reader_thread.take() {
            let _ = t.join();
        }
        if let Some(t) = self.err_thread.take() {
            let _ = t.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_expected_audio_specific_configs() {
        let eld_44 = AacPipeConfig {
            profile: AacProfile::Eld,
            sample_rate: 44_100,
            frame_length: 480,
            channels: 2,
        };
        assert_eq!(eld_44.audio_specific_config(), vec![0xF8, 0xE8, 0x50, 0x00]);

        let eld_48 = AacPipeConfig {
            profile: AacProfile::Eld,
            sample_rate: 48_000,
            frame_length: 480,
            channels: 2,
        };
        assert_eq!(eld_48.audio_specific_config(), vec![0xF8, 0xE6, 0x50, 0x00]);

        let lc_44 = AacPipeConfig {
            profile: AacProfile::Lc,
            sample_rate: 44_100,
            frame_length: 1024,
            channels: 2,
        };
        assert_eq!(lc_44.audio_specific_config(), vec![0x12, 0x10]);
    }
}
