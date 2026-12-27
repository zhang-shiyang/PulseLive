> **English** | [简体中文](README.zh-CN.md)

# PulseLive

[![PulseLive CI](https://github.com/zhang-shiyang/PulseLive/actions/workflows/ci.yml/badge.svg)](https://github.com/zhang-shiyang/PulseLive/actions/workflows/ci.yml)
![C++17](https://img.shields.io/badge/C++-17-00599C?style=flat-square&logo=cplusplus&logoColor=white)
![Powered by](https://img.shields.io/badge/Powered%20by-PulseNet%20%2B%20PulseRPC-0EA5E9?style=flat-square)
![WebSocket](https://img.shields.io/badge/Protocol-RFC%206455%20WS%20%2B%20HTTP-2EA44F?style=flat-square)
![License](https://img.shields.io/badge/License-MIT-blue?style=flat-square)

**PulseLive** is a distributed, high-concurrency **live streaming danmaku & real-time chat engine** built natively on **[`PulseNet`](https://github.com/zhang-shiyang/PulseNet)** and **[`PulseRPC` + `PulseConfig`](https://github.com/zhang-shiyang/PulseRPC)** with zero third-party HTTP/WebSocket libraries.

## Architecture

```text
Browser Live Studio (Video/Canvas + Flying Danmaku + Chat + Live Telemetry + Storm Bot)
       │  Native HTTP/1.1 + RFC 6455 WebSocket
       ▼
┌───────────────────────────────────────────────────────────┐
│  live_gateway  (100% PulseNet TcpServer)                  │
│  SO_REUSEPORT · TimerWheel Heartbeat · HighWaterMark Drop │
│  Pre-framed Single-Encode Broadcast · Prometheus /metrics │
└──────────────┬────────────────────────────────▲───────────┘
               │ PulseRPC (CONSISTENT_HASH)     │ TopicBroker (Pub/Sub)
               ▼                                │
┌───────────────────────────────────────────────────────────┐
│  room_service #1 / #2  (PulseRPC Cluster + Failover)      │
│  TokenBucket Rate Limiter · Word Filter · 50-Msg History  │
└──────────────────────────▲────────────────────────────────┘
                           │ Hot-Push Config (cfg:*)
                 ┌─────────┴─────────┐
                 │    PulseConfig    │  ← Web Console (:8085)
                 └───────────────────┘
```

## Key Features

- **100% Native `PulseNet` HTTP + WebSocket Gateway**: Hand-written zero-dependency SHA-1, Base64, HTTP/1.1 parser, and RFC 6455 WebSocket frame codec running directly on `PulseNet::TcpServer` with `SO_REUSEPORT` multi-core acceptors and `TimerWheel` zombie connection reaping.
- **High-Water-Mark Backpressure Shedding**: Hooks `PulseNet`'s `SetHighWaterMarkCallback` (32 KB/conn) + `SetWriteCompleteCallback` to detect congested slow viewers and drop low-priority danmaku (while preserving high-priority `gift` / `system` messages) to prevent OOM.
- **Consistent-Hash Room Sharding + Failover**: `live_gateway` dispatches room RPCs via `PulseRPC` `LoadBalanceStrategy::CONSISTENT_HASH` keyed by `room_id`; if a `room_service` node crashes, `PulseRPC` automatically retries and fails over to healthy nodes.
- **Zero-Restart Hot Governance (`PulseConfig`)**: Hot-reload `live.mute_all`, `live.rate_limit_qps`, `live.banned_words`, and `live.backpressure_drop` in milliseconds via `TopicBroker` (`cfg:*`).
- **Interactive Live Studio UI**: 4 themes (Dark / Light / Sepia / Ocean), multi-room switcher, local video/webcam stage + animated Reactor visualizer, colorful flying danmaku, one-click 20-bot WebSocket storm generator, and real-time telemetry dashboard.

## Verified Results (WSL2 Ubuntu 22.04, Release Build)

- **E2E Suite (`./build/live_e2e_test`)**: **6/6 passed** (HTTP/Prometheus metrics, RFC 6455 handshake + fan-out + banned-word filter, high-priority gift broadcast, `PulseConfig` hot `mute_all`, `room_service` crash failover, and **server-side single-uplink binary media relay + late-joiner init segment cache**).
- **WebSocket Fan-Out Benchmark (`./build/bench_pulselive`) — Before vs. After 50ms Batch Coalescing**:
  - **Before (per-message fan-out, 128 viewers × 80 msgs = 10,240)**: **26,729 msg/s**, 10,240 WS frames
  - **After (50ms / 32-msg Batch Fan-Out, 128 viewers × 80 msgs = 10,240)**: **68,020 msg/s (+2.54×)**, only **512 WS frames** (**95% syscall reduction**), 0% loss
  - **High-Burst Batch Fan-Out (128 viewers × 200 msgs = 25,600)**: **127,418 msg/s (+4.77×)**, only **1,024 WS frames** (**96% syscall reduction**), 0% loss, P50 = **73 ms**, P99 = **166 ms**

## Quick Start

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j4
./build/live_e2e_test
./start_live.sh
```

Open `http://127.0.0.1:8090` for the Live Studio UI, `http://127.0.0.1:8090/metrics` for Prometheus metrics, and `http://127.0.0.1:8085` for the `PulseConfig` console.
