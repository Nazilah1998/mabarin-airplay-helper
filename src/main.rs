mod protocol;

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rand::RngCore;
use serde::{Deserialize, Serialize};
use shairplay::{
    AudioFormat, AudioHandler, AudioSession, BindConfig, MemoryPairingStore, PacketKind,
    PairingStore, RaopServer, VideoHandler, VideoPacket, VideoSession,
};
use tokio::io::AsyncReadExt;
use tracing::{info, warn};

use crate::protocol::{
    ActiveStreamBus, avcc_payload_to_annexb, f32_stereo_to_s16le, parse_avcc_with_dimensions,
};

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct IdentityState {
    mac: Option<[u8; 6]>,
    identity_seed: Option<[u8; 32]>,
    #[serde(default)]
    paired_keys: HashMap<String, [u8; 32]>,
}

impl IdentityState {
    fn load(path: &Path) -> Self {
        std::fs::read_to_string(path)
            .ok()
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_default()
    }

    fn save(&self, path: &Path) {
        if let Some(parent) = path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        if let Ok(json) = serde_json::to_string_pretty(self) {
            let _ = std::fs::write(path, json);
        }
    }
}

struct FileIdentityStore {
    path: PathBuf,
    state: Mutex<IdentityState>,
}

impl FileIdentityStore {
    fn new(path: PathBuf, state: IdentityState) -> Self {
        Self {
            path,
            state: Mutex::new(state),
        }
    }
}

impl PairingStore for FileIdentityStore {
    fn get(&self, device_id: &str) -> Option<[u8; 32]> {
        self.state.lock().ok()?.paired_keys.get(device_id).copied()
    }

    fn put(&self, device_id: &str, public_key: [u8; 32]) {
        if let Ok(mut guard) = self.state.lock() {
            guard.paired_keys.insert(device_id.to_owned(), public_key);
            guard.save(&self.path);
        }
    }

    fn has_any_pairing(&self) -> bool {
        self.state
            .lock()
            .map(|g| !g.paired_keys.is_empty())
            .unwrap_or(false)
    }

    fn remove(&self, device_id: &str) {
        if let Ok(mut guard) = self.state.lock() {
            guard.paired_keys.remove(device_id);
            guard.save(&self.path);
        }
    }

    fn load_identity(&self) -> Option<[u8; 32]> {
        self.state.lock().ok()?.identity_seed
    }

    fn save_identity(&self, seed: [u8; 32]) {
        if let Ok(mut guard) = self.state.lock() {
            guard.identity_seed = Some(seed);
            guard.save(&self.path);
        }
    }
}

#[derive(Default)]
struct AirPlayFlowCounters {
    rx_vid_pkts: AtomicU64,
    rx_vid_bytes: AtomicU64,
    rx_vid_keys: AtomicU64,
    rx_vid_avcc: AtomicU64,
    rx_vid_other: AtomicU64,
    rx_aud_pkts: AtomicU64,
    rx_aud_bytes: AtomicU64,
    cur_width: AtomicU32,
    cur_height: AtomicU32,
}

struct BridgeVideoHandler {
    target_addr: String,
    bus: ActiveStreamBus,
    flow: Arc<AirPlayFlowCounters>,
}

impl VideoHandler for BridgeVideoHandler {
    fn video_init(&self) -> Box<dyn VideoSession> {
        info!("AirPlay iPhone/iPad mirroring session started");
        self.bus
            .attach_video(&self.target_addr, "iPhone / iPad (AirPlay)");
        Box::new(BridgeVideoSession {
            bus: self.bus.clone(),
            flow: Arc::clone(&self.flow),
            sps_pps: Vec::new(),
            session_sent: false,
            width: 1080,
            height: 1920,
            seen_other_mask: 0,
        })
    }
}

struct BridgeVideoSession {
    bus: ActiveStreamBus,
    flow: Arc<AirPlayFlowCounters>,
    sps_pps: Vec<u8>,
    session_sent: bool,
    width: u32,
    height: u32,
    seen_other_mask: u64,
}

impl VideoSession for BridgeVideoSession {
    fn on_video(&mut self, packet: VideoPacket) {
        match packet.kind {
            PacketKind::AvcC => {
                self.flow.rx_vid_avcc.fetch_add(1, Ordering::Relaxed);
                let (annex_cfg, dims) = parse_avcc_with_dimensions(&packet.payload);
                if annex_cfg.is_empty() {
                    return;
                }
                if let Some((w, h)) = dims {
                    self.width = w;
                    self.height = h;
                    self.flow.cur_width.store(w, Ordering::Relaxed);
                    self.flow.cur_height.store(h, Ordering::Relaxed);
                }
                if !self.session_sent || self.sps_pps != annex_cfg {
                    let profile = packet.payload.get(1).copied().unwrap_or(0);
                    info!(
                        "[AIRPLAY-QUALITY] sps={}x{} | profile={} | avcc={}B | overscanned=false | target_fps=60",
                        self.width,
                        self.height,
                        profile,
                        packet.payload.len()
                    );
                    self.bus.send_video_session(self.width, self.height);
                    self.session_sent = true;
                }
                self.sps_pps = annex_cfg.clone();
                self.bus.send_video_packet(0, true, false, &annex_cfg);
            }
            PacketKind::Payload => {
                let (annex_b, is_key) = avcc_payload_to_annexb(&packet.payload);
                if annex_b.is_empty() {
                    return;
                }
                self.flow.rx_vid_pkts.fetch_add(1, Ordering::Relaxed);
                self.flow
                    .rx_vid_bytes
                    .fetch_add(annex_b.len() as u64, Ordering::Relaxed);
                if is_key {
                    self.flow.rx_vid_keys.fetch_add(1, Ordering::Relaxed);
                }
                if !self.session_sent {
                    self.bus.send_video_session(self.width, self.height);
                    self.session_sent = true;
                    if !self.sps_pps.is_empty() {
                        self.bus.send_video_packet(0, true, false, &self.sps_pps);
                    }
                }
                self.bus
                    .send_video_packet(packet.timestamp, false, is_key, &annex_b);
            }
            PacketKind::HvcC => {
                self.flow.rx_vid_other.fetch_add(1, Ordering::Relaxed);
                if (self.seen_other_mask & (1u64 << 62)) == 0 {
                    self.seen_other_mask |= 1u64 << 62;
                    let hex: String = packet
                        .payload
                        .iter()
                        .take(24)
                        .map(|b| format!("{b:02x}"))
                        .collect::<Vec<_>>()
                        .join(" ");
                    tracing::warn!(
                        "[AIRPLAY-PKT] HvcC (HEVC) len={} head=[{hex}] — ubah Settings -> Camera -> Formats ke Most Compatible jika kamera iPhone mengirim HEVC",
                        packet.payload.len()
                    );
                }
            }
            PacketKind::Plist => {
                self.flow.rx_vid_other.fetch_add(1, Ordering::Relaxed);
                if (self.seen_other_mask & (1u64 << 63)) == 0 {
                    self.seen_other_mask |= 1u64 << 63;
                    info!("[AIRPLAY-PKT] Plist len={}", packet.payload.len());
                }
            }
            PacketKind::Other(code) => {
                self.flow.rx_vid_other.fetch_add(1, Ordering::Relaxed);
                let bit = 1u64 << (u32::from(code) % 62);
                if (self.seen_other_mask & bit) == 0 {
                    self.seen_other_mask |= bit;
                    let hex: String = packet
                        .payload
                        .iter()
                        .take(16)
                        .map(|b| format!("{b:02x}"))
                        .collect::<Vec<_>>()
                        .join(" ");
                    info!("[AIRPLAY-PKT] Other({code}) len={} head=[{hex}]", packet.payload.len());
                }
            }
        }
    }

    fn on_video_end(&mut self) {
        info!("AirPlay video mirroring session ended");
    }
}

impl Drop for BridgeVideoSession {
    fn drop(&mut self) {
        self.bus.detach_video();
    }
}

struct BridgeAudioHandler {
    target_addr: String,
    bus: ActiveStreamBus,
    flow: Arc<AirPlayFlowCounters>,
}

impl AudioHandler for BridgeAudioHandler {
    fn audio_init(&self, format: AudioFormat) -> Box<dyn AudioSession> {
        info!(
            "[AIRPLAY-QUALITY] audio={}ch {}bit {}Hz",
            format.channels, format.bits, format.sample_rate
        );
        self.bus
            .attach_audio(&self.target_addr, "iPhone / iPad (AirPlay)");
        Box::new(BridgeAudioSession {
            bus: self.bus.clone(),
            flow: Arc::clone(&self.flow),
            channels: u16::from(format.channels),
            sample_rate: format.sample_rate.max(1),
            sample_counter: 0,
        })
    }
}

struct BridgeAudioSession {
    bus: ActiveStreamBus,
    flow: Arc<AirPlayFlowCounters>,
    channels: u16,
    sample_rate: u32,
    sample_counter: u64,
}

impl AudioSession for BridgeAudioSession {
    fn audio_process(&mut self, samples: &[f32]) {
        let pcm = f32_stereo_to_s16le(samples, self.channels);
        if pcm.is_empty() {
            return;
        }
        self.flow.rx_aud_pkts.fetch_add(1, Ordering::Relaxed);
        self.flow
            .rx_aud_bytes
            .fetch_add(pcm.len() as u64, Ordering::Relaxed);
        let ch = u64::from(self.channels.max(1));
        let frames = (samples.len() as u64) / ch;
        let pts_us = (self.sample_counter.saturating_mul(1_000_000)) / u64::from(self.sample_rate);
        self.sample_counter = self.sample_counter.saturating_add(frames);
        self.bus.send_audio_pcm(pts_us, &pcm);
    }
}

impl Drop for BridgeAudioSession {
    fn drop(&mut self) {
        self.bus.detach_audio();
    }
}

struct BridgeCli {
    target_addr: String,
    display_name: String,
    port: u16,
    state_dir: Option<PathBuf>,
    parent_watchdog: bool,
}

fn parse_cli() -> BridgeCli {
    let args: Vec<String> = std::env::args().collect();
    let mut target_addr = "127.0.0.1:27189".to_owned();
    let mut display_name = default_display_name();
    let mut port = 7000u16;
    let mut state_dir = None;
    let mut parent_watchdog = false;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--target" if i + 1 < args.len() => {
                target_addr = args[i + 1].clone();
                i += 2;
            }
            "--name" if i + 1 < args.len() => {
                let candidate = args[i + 1].trim();
                if !candidate.is_empty() {
                    display_name = candidate.to_owned();
                }
                i += 2;
            }
            "--port" if i + 1 < args.len() => {
                if let Ok(p) = args[i + 1].parse::<u16>()
                    && p > 0
                {
                    port = p;
                }
                i += 2;
            }
            "--state-dir" if i + 1 < args.len() => {
                state_dir = Some(PathBuf::from(&args[i + 1]));
                i += 2;
            }
            "--parent-watchdog" => {
                parent_watchdog = true;
                i += 1;
            }
            _ => i += 1,
        }
    }
    BridgeCli {
        target_addr,
        display_name,
        port,
        state_dir,
        parent_watchdog,
    }
}

async fn wait_parent_watchdog(enabled: bool) {
    if !enabled {
        std::future::pending::<()>().await;
        return;
    }
    let mut stdin = tokio::io::stdin();
    let mut buf = [0u8; 64];
    loop {
        match stdin.read(&mut buf).await {
            Ok(0) | Err(_) => break,
            Ok(_) => {}
        }
    }
}

fn default_display_name() -> String {
    for key in ["COMPUTERNAME", "HOSTNAME"] {
        if let Ok(v) = std::env::var(key) {
            let trimmed = v.trim();
            if !trimmed.is_empty() {
                return format!("Mabarin Mirror ({trimmed})");
            }
        }
    }
    "Mabarin Mirror".to_owned()
}

fn load_or_create_mac_and_store(
    state_dir: Option<&Path>,
) -> ([u8; 6], Arc<dyn PairingStore>) {
    if let Some(dir) = state_dir {
        let file_path = dir.join("airplay_identity.json");
        let mut state = IdentityState::load(&file_path);
        let mac = match state.mac {
            Some(m) => m,
            None => {
                let mut m = [0u8; 6];
                m[0] = 0x02;
                rand::thread_rng().fill_bytes(&mut m[1..]);
                state.mac = Some(m);
                state.save(&file_path);
                m
            }
        };
        return (mac, Arc::new(FileIdentityStore::new(file_path, state)));
    }
    let mut mac = [0u8; 6];
    mac[0] = 0x02;
    rand::thread_rng().fill_bytes(&mut mac[1..]);
    (mac, Arc::new(MemoryPairingStore::default()))
}

#[tokio::main]
async fn main() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info,shairplay=info"));
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(filter)
        .init();

    let cli = parse_cli();
    let (mac, store) = load_or_create_mac_and_store(cli.state_dir.as_deref());
    let bus = ActiveStreamBus::default();
    let flow = Arc::new(AirPlayFlowCounters::default());

    let flow_log = Arc::clone(&flow);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tick.tick().await;
            let vid_pkts = flow_log.rx_vid_pkts.swap(0, Ordering::Relaxed);
            let vid_bytes = flow_log.rx_vid_bytes.swap(0, Ordering::Relaxed);
            let vid_keys = flow_log.rx_vid_keys.swap(0, Ordering::Relaxed);
            let vid_avcc = flow_log.rx_vid_avcc.swap(0, Ordering::Relaxed);
            let vid_other = flow_log.rx_vid_other.swap(0, Ordering::Relaxed);
            let aud_pkts = flow_log.rx_aud_pkts.swap(0, Ordering::Relaxed);
            let aud_bytes = flow_log.rx_aud_bytes.swap(0, Ordering::Relaxed);
            if vid_pkts == 0 && aud_pkts == 0 && vid_avcc == 0 {
                continue;
            }
            let vid_kbps = (vid_bytes as f64) * 8.0 / 2.0 / 1000.0;
            let aud_kbps = (aud_bytes as f64) * 8.0 / 2.0 / 1000.0;
            let w = flow_log.cur_width.load(Ordering::Relaxed);
            let h = flow_log.cur_height.load(Ordering::Relaxed);
            info!(
                "[AIRPLAY-FLOW] in_vid={} pkts ({:.0} kbps, key={}, avcc={}, other={}) | in_aud={} pkts ({:.0} kbps) | out_res={}x{}",
                vid_pkts, vid_kbps, vid_keys, vid_avcc, vid_other, aud_pkts, aud_kbps, w, h
            );
        }
    });

    let candidate_ports = [cli.port, 5000, 7001, 5001];
    let mut started_server = None;

    for port in candidate_ports {
        let video_handler = Arc::new(BridgeVideoHandler {
            target_addr: cli.target_addr.clone(),
            bus: bus.clone(),
            flow: Arc::clone(&flow),
        });
        let audio_handler = Arc::new(BridgeAudioHandler {
            target_addr: cli.target_addr.clone(),
            bus: bus.clone(),
            flow: Arc::clone(&flow),
        });

        let built = RaopServer::builder()
            .name(&cli.display_name)
            .hwaddr(mac)
            .bind(BindConfig::new().port(port).exact_port())
            .output_sample_rate(48_000)
            .output_max_channels(2)
            .pairing_store(Arc::clone(&store))
            .video_handler(video_handler)
            .build(audio_handler);

        let mut server = match built {
            Ok(s) => s,
            Err(err) => {
                warn!("AirPlay builder failed on port {port}: {err}");
                continue;
            }
        };
        match server.start().await {
            Ok(()) => {
                let actual_port = server.service_info().port;
                eprintln!("MABARIN_AIRPLAY_READY|{}|{}", cli.display_name, actual_port);
                started_server = Some(server);
                break;
            }
            Err(err) => {
                warn!("AirPlay start failed on port {port}: {err}");
            }
        }
    }

    let Some(mut server) = started_server else {
        eprintln!("MABARIN_AIRPLAY_ERROR|Tidak dapat menjalankan listener AirPlay di port 7000/5000");
        std::process::exit(1);
    };

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("AirPlay bridge received Ctrl+C, stopping mDNS...");
        }
        _ = wait_parent_watchdog(cli.parent_watchdog) => {
            info!("AirPlay bridge parent closed stdin, stopping mDNS...");
        }
    }
    server.stop().await;
}
