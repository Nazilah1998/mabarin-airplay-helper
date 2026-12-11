# Mabarin AirPlay Helper (`mabarin-airplay`)

Standalone open-source AirPlay 2 screen-mirroring and audio receiver sidecar helper used by **Mabarin Mirror** (`mabarin-mirror`).

## Architecture & Scope

- This repository contains **only** the standalone AirPlay sidecar receiver binary (`mabarin-airplay` / `mabarin-airplay.exe`) and its vendored `shairplay` protocol crate (`vendor/shairplay`).
- It communicates with a host application strictly as a **separate OS process** over a local TCP loopback connection (`127.0.0.1`), keeping the host application decoupled.

## License

- Governed by **GNU GPL v3.0** ([`LICENSE`](./LICENSE)) and **GNU LGPL v3.0-or-later** ([`vendor/shairplay/LICENSE`](./vendor/shairplay/LICENSE)), due to `vendor/shairplay` (`src/raop/config.rs` carries `SPDX-License-Identifier: GPL-3.0-only`, and the crate metadata is `LGPL-3.0-or-later`).
- See [`NOTICE`](./NOTICE) for upstream attribution (`metaneutrons/shairplay-rust`) and a complete list of modifications.

## Build & Test

### Prerequisites
- Rust toolchain (`rustc` >= 1.94, edition 2024)
- Optional at runtime: `ffmpeg` on `PATH` for `AAC-ELD` (`ct=8`) / `AAC-LC` (`ct=4`) mirroring audio decoding

```bash
# Run unit tests (bridge + shairplay)
cargo test --workspace

# Build optimized release binary
cargo build --release
```

Output binary:
- Windows: `target/release/mabarin-airplay.exe`
- Linux / macOS: `target/release/mabarin-airplay`

## CLI Usage

```text
mabarin-airplay --target 127.0.0.1:27189 --name "Mabarin Mirror (PC)" --port 7000 --state-dir ./state --parent-watchdog
```

| Flag | Description |
| :--- | :--- |
| `--target <host:port>` | Local TCP loopback endpoint receiving `MBRN` frames (default `127.0.0.1:27189`). |
| `--name <label>` | AirPlay receiver name advertised over mDNS `_airplay._tcp` / `_raop._tcp`. |
| `--port <u16>` | Preferred RTSP port (`7000` default; falls back across `5000`, `7001`, `5001`). |
| `--state-dir <path>` | Directory storing `airplay_identity.json` (persistent MAC, seed & pairing keys). |
| `--parent-watchdog` | Monitors `stdin` for EOF so mDNS unregisters cleanly when the parent process exits. |

## Localhost Loopback Wire Format (`MBRN`)

1. **72-byte `DirectHello` header** on connect (`magic = "MBRN"`, `version = 1`, flags `VIDEO | AUDIO`).
2. **Framed messages** `[channel: u8][length: u32 BE][payload]`:
   - `0x01`: Video (`CODEC_H264` 4CC first, then `[pts_and_flags: u64 BE][size: u32 BE][annex_b_bytes]` or `[0x8000_0000_0000_0000: u64 BE][w: u32 BE][h: u32 BE]`).
   - `0x02`: Audio (`CODEC_RAW_PCM` 4CC first, then `[pts_and_flags: u64 BE][size: u32 BE][s16le_48khz_stereo]`).
   - `0x7F`: Graceful stream shutdown.
