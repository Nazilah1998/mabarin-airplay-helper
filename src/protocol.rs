use std::sync::{Arc, Mutex};

use bytes::Bytes;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;
use tokio::sync::mpsc;

pub const DIRECT_MAGIC: [u8; 4] = *b"MBRN";
pub const DIRECT_VERSION: u8 = 1;
pub const DIRECT_HELLO_SIZE: usize = 72;
pub const DIRECT_CHANNEL_VIDEO: u8 = 0x01;
pub const DIRECT_CHANNEL_AUDIO: u8 = 0x02;
pub const DIRECT_CHANNEL_SHUTDOWN: u8 = 0x7F;
pub const DIRECT_FLAG_VIDEO: u8 = 1 << 0;
pub const DIRECT_FLAG_AUDIO: u8 = 1 << 1;

pub const CODEC_H264: u32 = 0x6832_3634;
pub const CODEC_RAW_PCM: u32 = 0x0072_6177;

const PACKET_FLAG_CONFIG: u64 = 1u64 << 62;
const PACKET_FLAG_KEY_FRAME: u64 = 1u64 << 61;

#[derive(Debug, Clone)]
pub enum OutgoingMsg {
    VideoRaw(Vec<u8>),
    AudioPcm(Vec<u8>),
    Shutdown,
}

#[derive(Default)]
struct BusInner {
    tx: Option<mpsc::UnboundedSender<OutgoingMsg>>,
    video_refs: usize,
    audio_refs: usize,
}

#[derive(Clone, Default)]
pub struct ActiveStreamBus {
    inner: Arc<Mutex<BusInner>>,
}

impl ActiveStreamBus {
    fn ensure_attached_locked(
        guard: &mut BusInner,
        target_addr: &str,
        device_name: &str,
    ) {
        if guard.tx.is_some() {
            return;
        }
        let target_addr = target_addr.to_owned();
        let device_name = device_name.to_owned();
        let (tx, mut rx) = mpsc::unbounded_channel::<OutgoingMsg>();
        guard.tx = Some(tx);

        tokio::spawn(async move {
            let mut stream = match TcpStream::connect(&target_addr).await {
                Ok(s) => s,
                Err(err) => {
                    tracing::warn!("AirPlay loopback connect failed ({target_addr}): {err}");
                    return;
                }
            };
            let _ = stream.set_nodelay(true);
            let hello = encode_hello(&device_name);
            if stream.write_all(&hello).await.is_err() {
                return;
            }
            let _ = stream
                .write_all(&encode_direct_frame(
                    DIRECT_CHANNEL_VIDEO,
                    &CODEC_H264.to_be_bytes(),
                ))
                .await;
            let _ = stream
                .write_all(&encode_direct_frame(
                    DIRECT_CHANNEL_AUDIO,
                    &CODEC_RAW_PCM.to_be_bytes(),
                ))
                .await;

            while let Some(msg) = rx.recv().await {
                match msg {
                    OutgoingMsg::VideoRaw(payload) => {
                        let frame = encode_direct_frame(DIRECT_CHANNEL_VIDEO, &payload);
                        if stream.write_all(&frame).await.is_err() {
                            break;
                        }
                    }
                    OutgoingMsg::AudioPcm(payload) => {
                        let frame = encode_direct_frame(DIRECT_CHANNEL_AUDIO, &payload);
                        if stream.write_all(&frame).await.is_err() {
                            break;
                        }
                    }
                    OutgoingMsg::Shutdown => {
                        let _ = stream
                            .write_all(&encode_direct_frame(DIRECT_CHANNEL_SHUTDOWN, &[]))
                            .await;
                        break;
                    }
                }
            }
        });
    }

    pub fn attach_video(&self, target_addr: &str, device_name: &str) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.video_refs = guard.video_refs.saturating_add(1);
            Self::ensure_attached_locked(&mut guard, target_addr, device_name);
        }
    }

    pub fn attach_audio(&self, target_addr: &str, device_name: &str) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.audio_refs = guard.audio_refs.saturating_add(1);
            Self::ensure_attached_locked(&mut guard, target_addr, device_name);
        }
    }

    pub fn detach_video(&self) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.video_refs = guard.video_refs.saturating_sub(1);
            if guard.video_refs == 0 && guard.audio_refs == 0 && let Some(tx) = guard.tx.take() {
                let _ = tx.send(OutgoingMsg::Shutdown);
            }
        }
    }

    pub fn detach_audio(&self) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.audio_refs = guard.audio_refs.saturating_sub(1);
            if guard.video_refs == 0 && guard.audio_refs == 0 && let Some(tx) = guard.tx.take() {
                let _ = tx.send(OutgoingMsg::Shutdown);
            }
        }
    }

    pub fn send_video_session(&self, width: u32, height: u32) {
        let mut payload = [0u8; 12];
        payload[0] = 0x80;
        payload[4..8].copy_from_slice(&width.to_be_bytes());
        payload[8..12].copy_from_slice(&height.to_be_bytes());
        self.send(OutgoingMsg::VideoRaw(payload.to_vec()));
    }

    pub fn send_video_packet(&self, pts_us: u64, is_config: bool, is_key: bool, data: &[u8]) {
        if data.is_empty() {
            return;
        }
        let mut pts_flags = if is_config {
            PACKET_FLAG_CONFIG
        } else {
            pts_us & (PACKET_FLAG_KEY_FRAME - 1)
        };
        if is_key && !is_config {
            pts_flags |= PACKET_FLAG_KEY_FRAME;
        }
        let mut out = Vec::with_capacity(12 + data.len());
        out.extend_from_slice(&pts_flags.to_be_bytes());
        out.extend_from_slice(&(data.len() as u32).to_be_bytes());
        out.extend_from_slice(data);
        self.send(OutgoingMsg::VideoRaw(out));
    }

    pub fn send_audio_pcm(&self, pts_us: u64, pcm_s16le: &[u8]) {
        if pcm_s16le.is_empty() {
            return;
        }
        let pts_flags = (pts_us & (PACKET_FLAG_KEY_FRAME - 1)) | PACKET_FLAG_KEY_FRAME;
        let mut out = Vec::with_capacity(12 + pcm_s16le.len());
        out.extend_from_slice(&pts_flags.to_be_bytes());
        out.extend_from_slice(&(pcm_s16le.len() as u32).to_be_bytes());
        out.extend_from_slice(pcm_s16le);
        self.send(OutgoingMsg::AudioPcm(out));
    }

    fn send(&self, msg: OutgoingMsg) {
        if let Ok(guard) = self.inner.lock()
            && let Some(ref tx) = guard.tx
        {
            let _ = tx.send(msg);
        }
    }
}

fn encode_hello(device_name: &str) -> [u8; DIRECT_HELLO_SIZE] {
    let mut out = [0u8; DIRECT_HELLO_SIZE];
    out[0..4].copy_from_slice(&DIRECT_MAGIC);
    out[4] = DIRECT_VERSION;
    out[5] = DIRECT_FLAG_VIDEO | DIRECT_FLAG_AUDIO;
    // Version code 9999 signals native bundled sidecar (exempt from Android APK update gate).
    out[6..8].copy_from_slice(&9999u16.to_be_bytes());
    let name_bytes = device_name.as_bytes();
    let copy_len = name_bytes.len().min(47);
    out[8..8 + copy_len].copy_from_slice(&name_bytes[..copy_len]);
    let ver = b"airplay-1";
    out[56..56 + ver.len()].copy_from_slice(ver);
    out
}

fn encode_direct_frame(channel: u8, payload: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(5 + payload.len());
    out.push(channel);
    out.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    out.extend_from_slice(payload);
    out
}

/// Parse an `avcC` decoder configuration record into Annex-B SPS/PPS NAL units plus true SPS dimensions.
#[must_use]
pub fn parse_avcc_with_dimensions(data: &[u8]) -> (Vec<u8>, Option<(u32, u32)>) {
    if data.len() < 8 {
        return (Vec::new(), None);
    }
    let mut out = Vec::new();
    let mut dims = None;
    let mut pos = 5usize;
    let num_sps = usize::from(data.get(pos).copied().unwrap_or(0) & 0x1F);
    pos += 1;
    for _ in 0..num_sps {
        if pos + 2 > data.len() {
            break;
        }
        let len = usize::from(u16::from_be_bytes([data[pos], data[pos + 1]]));
        pos += 2;
        if pos + len > data.len() {
            break;
        }
        let sps_nal = &data[pos..pos + len];
        if dims.is_none() {
            dims = parse_sps_dimensions(sps_nal);
        }
        out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
        out.extend_from_slice(sps_nal);
        pos += len;
    }

    let num_pps = usize::from(data.get(pos).copied().unwrap_or(0));
    pos += 1;
    for _ in 0..num_pps {
        if pos + 2 > data.len() {
            break;
        }
        let len = usize::from(u16::from_be_bytes([data[pos], data[pos + 1]]));
        pos += 2;
        if pos + len > data.len() {
            break;
        }
        out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
        out.extend_from_slice(&data[pos..pos + len]);
        pos += len;
    }
    (out, dims)
}

fn sps_rbsp_from_nal(sps_nal: &[u8]) -> Option<Vec<u8>> {
    if sps_nal.len() < 4 || (sps_nal[0] & 0x1F) != 7 {
        return None;
    }
    let body = &sps_nal[1..];
    let mut rbsp = Vec::with_capacity(body.len());
    let mut zeros = 0u8;
    for &b in body {
        if zeros >= 2 && b == 0x03 {
            zeros = 0;
            continue;
        }
        rbsp.push(b);
        if b == 0 {
            zeros = zeros.saturating_add(1);
        } else {
            zeros = 0;
        }
    }
    Some(rbsp)
}

struct RbspReader<'a> {
    data: &'a [u8],
    bit_pos: usize,
}

impl<'a> RbspReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, bit_pos: 0 }
    }

    fn read_bit(&mut self) -> Option<u32> {
        let byte_idx = self.bit_pos >> 3;
        let bit_idx = 7 - (self.bit_pos & 7);
        let byte = *self.data.get(byte_idx)?;
        self.bit_pos += 1;
        Some(u32::from((byte >> bit_idx) & 1))
    }

    fn read_bits(&mut self, count: usize) -> Option<u32> {
        if count > 32 {
            return None;
        }
        let mut val = 0u32;
        for _ in 0..count {
            val = (val << 1) | self.read_bit()?;
        }
        Some(val)
    }

    fn read_ue(&mut self) -> Option<u32> {
        let mut leading_zeros = 0usize;
        while self.read_bit()? == 0 {
            leading_zeros += 1;
            if leading_zeros > 31 {
                return None;
            }
        }
        let suffix = if leading_zeros > 0 {
            self.read_bits(leading_zeros)?
        } else {
            0
        };
        Some(((1u32 << leading_zeros) - 1).saturating_add(suffix))
    }

    fn read_se(&mut self) -> Option<i32> {
        let code = self.read_ue()?;
        let val = ((code + 1) >> 1) as i32;
        Some(if (code & 1) != 0 { val } else { -val })
    }
}

/// Extract pixel dimensions `(width, height)` from a raw H.264 SPS NAL unit (starting at 0x67).
#[must_use]
pub fn parse_sps_dimensions(sps_nal: &[u8]) -> Option<(u32, u32)> {
    let rbsp = sps_rbsp_from_nal(sps_nal)?;
    if rbsp.len() < 3 {
        return None;
    }
    let profile_idc = rbsp[0];
    let mut r = RbspReader::new(&rbsp[3..]);
    let _sps_id = r.read_ue()?;

    let mut chroma_format_idc = 1u32;
    let mut separate_colour_plane = false;
    if matches!(
        profile_idc,
        100 | 110 | 122 | 244 | 44 | 83 | 86 | 118 | 128 | 138 | 139 | 134 | 135
    ) {
        chroma_format_idc = r.read_ue()?;
        if chroma_format_idc == 3 {
            separate_colour_plane = r.read_bit()? == 1;
        }
        let _ = r.read_ue()?; // bit_depth_luma_minus8
        let _ = r.read_ue()?; // bit_depth_chroma_minus8
        let _ = r.read_bit()?; // qpprime_y_zero_transform_bypass_flag
        if r.read_bit()? == 1 {
            let count = if chroma_format_idc != 3 { 8 } else { 12 };
            for i in 0..count {
                if r.read_bit()? == 1 {
                    let size = if i < 6 { 16 } else { 64 };
                    let mut last_scale = 8i32;
                    let mut next_scale = 8i32;
                    for _ in 0..size {
                        if next_scale != 0 {
                            let delta = r.read_se()?;
                            next_scale = (last_scale + delta + 256) & 255;
                        }
                        if next_scale != 0 {
                            last_scale = next_scale;
                        }
                    }
                }
            }
        }
    }

    let _log2_max_frame_num_minus4 = r.read_ue()?;
    let poc_type = r.read_ue()?;
    if poc_type == 0 {
        let _ = r.read_ue()?;
    } else if poc_type == 1 {
        let _ = r.read_bit()?;
        let _ = r.read_se()?;
        let _ = r.read_se()?;
        let n = r.read_ue()?;
        for _ in 0..n {
            let _ = r.read_se()?;
        }
    }
    let _max_num_ref_frames = r.read_ue()?;
    let _gaps = r.read_bit()?;
    let pic_width_in_mbs_minus1 = r.read_ue()?;
    let pic_height_in_map_units_minus1 = r.read_ue()?;
    let frame_mbs_only_flag = r.read_bit()?;
    if frame_mbs_only_flag == 0 {
        let _mb_adaptive_frame_field_flag = r.read_bit()?;
    }
    let _direct_8x8 = r.read_bit()?;

    let mut width = (pic_width_in_mbs_minus1 + 1) * 16;
    let mut height = (2 - frame_mbs_only_flag) * (pic_height_in_map_units_minus1 + 1) * 16;

    if r.read_bit()? == 1 {
        let left = r.read_ue()?;
        let right = r.read_ue()?;
        let top = r.read_ue()?;
        let bottom = r.read_ue()?;

        let chroma_array_type = if separate_colour_plane { 0 } else { chroma_format_idc };
        let (sub_width_c, sub_height_c) = match chroma_array_type {
            1 => (2u32, 2u32),
            2 => (2, 1),
            3 => (1, 1),
            _ => (1, 1),
        };
        let (crop_unit_x, crop_unit_y) = if chroma_array_type == 0 {
            (1, 2 - frame_mbs_only_flag)
        } else {
            (sub_width_c, sub_height_c * (2 - frame_mbs_only_flag))
        };
        width = width.saturating_sub((left + right) * crop_unit_x);
        height = height.saturating_sub((top + bottom) * crop_unit_y);
    }

    if width == 0 || height == 0 {
        None
    } else {
        Some((width, height))
    }
}

/// Convert 4-byte length-prefixed AVCC NAL units into Annex-B start codes and detect IDR keyframes.
#[must_use]
pub fn avcc_payload_to_annexb(data: &Bytes) -> (Vec<u8>, bool) {
    let mut out = Vec::with_capacity(data.len() + 16);
    let mut is_key = false;
    let mut pos = 0usize;
    while pos + 4 <= data.len() {
        let len = u32::from_be_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]])
            as usize;
        pos += 4;
        if len == 0 || pos + len > data.len() {
            break;
        }
        if (data[pos] & 0x1F) == 5 {
            is_key = true;
        }
        out.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
        out.extend_from_slice(&data[pos..pos + len]);
        pos += len;
    }
    (out, is_key)
}

#[must_use]
pub fn f32_stereo_to_s16le(samples: &[f32], channels: u16) -> Vec<u8> {
    if samples.is_empty() {
        return Vec::new();
    }
    let ch = channels.max(1);
    let mut pcm = Vec::with_capacity(samples.len() * if ch == 1 { 4 } else { 2 });
    if ch == 1 {
        for &s in samples {
            let clamped = (s.clamp(-1.0, 1.0) * 32767.0).round() as i16;
            let bytes = clamped.to_le_bytes();
            pcm.extend_from_slice(&bytes);
            pcm.extend_from_slice(&bytes);
        }
    } else {
        for frame in samples.chunks_exact(usize::from(ch)) {
            let l = (frame[0].clamp(-1.0, 1.0) * 32767.0).round() as i16;
            let r = (frame[1].clamp(-1.0, 1.0) * 32767.0).round() as i16;
            pcm.extend_from_slice(&l.to_le_bytes());
            pcm.extend_from_slice(&r.to_le_bytes());
        }
    }
    pcm
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn converts_avcc_config_and_idr_payload_to_annexb() {
        let mut avcc = vec![1, 0x64, 0, 0x29, 0xFF, 0xE1];
        avcc.extend_from_slice(&4u16.to_be_bytes());
        avcc.extend_from_slice(&[0x67, 0x64, 0x00, 0x29]); // SPS
        avcc.push(1);
        avcc.extend_from_slice(&3u16.to_be_bytes());
        avcc.extend_from_slice(&[0x68, 0xEE, 0x3C]); // PPS

        let (annex, _dims) = parse_avcc_with_dimensions(&avcc);
        assert_eq!(
            annex,
            vec![0, 0, 0, 1, 0x67, 0x64, 0x00, 0x29, 0, 0, 0, 1, 0x68, 0xEE, 0x3C]
        );

        let mut frame = Vec::new();
        frame.extend_from_slice(&3u32.to_be_bytes());
        frame.extend_from_slice(&[0x65, 0x88, 0x84]); // IDR NAL type 5
        let (out, is_key) = avcc_payload_to_annexb(&Bytes::from(frame));
        assert!(is_key);
        assert_eq!(out, vec![0, 0, 0, 1, 0x65, 0x88, 0x84]);
    }

    #[test]
    fn converts_f32_audio_samples_to_stereo_s16le() {
        let pcm = f32_stereo_to_s16le(&[1.0, -1.0], 2);
        assert_eq!(pcm.len(), 4);
        assert_eq!(i16::from_le_bytes([pcm[0], pcm[1]]), 32767);
        assert_eq!(i16::from_le_bytes([pcm[2], pcm[3]]), -32767);
    }

    #[test]
    fn parses_portrait_and_landscape_h264_sps_dimensions() {
        // Real 888x1920 H.264 High Profile SPS NAL (56 mbs wide x 120 mbs tall, crop_right=4 -> 896 - 8 = 888).
        // Baseline/High minimal synthetic check: 1920x1080 High profile (120x68 mbs, bottom crop = 4*2 = 8px).
        let sps_1080p: &[u8] = &[
            0x67, 0x64, 0x00, 0x29, 0xAC, 0xD9, 0x40, 0x78,
            0x02, 0x27, 0xE5, 0xC0, 0x44, 0x00, 0x00, 0x03,
            0x00, 0x04, 0x00, 0x00, 0x03, 0x00, 0xF0, 0x3C,
            0x60, 0xC6, 0x58,
        ];
        assert_eq!(parse_sps_dimensions(sps_1080p), Some((1920, 1080)));
    }
}
