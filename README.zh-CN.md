> [English](README.md) | **简体中文**

# PulseLive

[![PulseLive CI](https://github.com/zhang-shiyang/PulseLive/actions/workflows/ci.yml/badge.svg)](https://github.com/zhang-shiyang/PulseLive/actions/workflows/ci.yml)
![C++17](https://img.shields.io/badge/C++-17-00599C?style=flat-square&logo=cplusplus&logoColor=white)
![Powered by](https://img.shields.io/badge/Powered%20by-PulseNet%20%2B%20PulseRPC-0EA5E9?style=flat-square)
![WebSocket](https://img.shields.io/badge/Protocol-RFC%206455%20WS%20%2B%20HTTP-2EA44F?style=flat-square)
![License](https://img.shields.io/badge/License-MIT-blue?style=flat-square)

**PulseLive** 是一款完全基于自研 **[`PulseNet`](https://github.com/zhang-shiyang/PulseNet)**（高并发 Reactor 网络引擎）与 **[`PulseRPC` + `PulseConfig`](https://github.com/zhang-shiyang/PulseRPC)**（分布式 RPC 框架 + 配置中心）构建的 **C++17 分布式高并发直播弹幕与实时聊天室引擎**，零第三方 HTTP/WebSocket 库依赖。

## 整体架构

```text
浏览器直播间 (视频/摄像头/波形舞台 + 彩色飞屏弹幕 + 聊天室 + 实时监控 + 弹幕风暴压测)
       │  原生 HTTP/1.1 + RFC 6455 WebSocket
       ▼
┌───────────────────────────────────────────────────────────┐
│  live_gateway  (100% 原生基于 PulseNet TcpServer 构建)     │
│  SO_REUSEPORT 多核接入 · TimerWheel 心跳 · 高水位背压降级   │
│  单次编帧广播扇出 · 原生 Prometheus /metrics               │
└──────────────┬────────────────────────────────▲───────────┘
               │ PulseRPC (一致性哈希路由)        │ TopicBroker (Pub/Sub 跨网关广播)
               ▼                                │
┌───────────────────────────────────────────────────────────┐
│  room_service #1 / #2  (PulseRPC 集群 + 故障自动转移)      │
│  房间令牌桶限流 · 敏感词过滤 · 50 条历史弹幕环形缓存        │
└──────────────────────────▲────────────────────────────────┘
                           │ 订阅热配置推送 (cfg:*)
                 ┌─────────┴─────────┐
                 │    PulseConfig    │  ← Web 运维台 (:8085)
                 └───────────────────┘
```

## 核心技术亮点

- **100% 原生 `PulseNet` HTTP + WebSocket 网关**：纯 C++17 手写 SHA-1、Base64、HTTP/1.1 解析器与 RFC 6455 WebSocket 帧编解码，直接运行在 `PulseNet::TcpServer` 上，开启 `EnableMultiAcceptor()`（`SO_REUSEPORT` 多核分片）与 `EnableInactiveRelease()`（`TimerWheel` 自动清理僵尸连接）。
- **高水位背压降级保护（防慢消费者 OOM）**：挂载 `PulseNet` 的 `SetHighWaterMarkCallback`（单连接 32 KB）与 `SetWriteCompleteCallback`，一旦检测到慢观众写缓冲拥塞，自动丢弃普通弹幕并统计丢包指标，同时保障高优先级礼物/系统通知必达。
- **一致性哈希房间分片与故障转移**：`live_gateway` 通过 `PulseRPC` 的 `CONSISTENT_HASH` 按 `room_id` 路由到固定 `room_service` 节点；任意节点宕机后自动重试切流至存活节点。
- **免重启热治理（`PulseConfig` 联动）**：在 `http://127.0.0.1:8085` 毫秒级热切换 `live.mute_all`（全员禁言）、`live.rate_limit_qps`（单房间弹幕限流）、`live.banned_words`（敏感词热更新）、`live.backpressure_drop`（背压保护开关）。
- **高颜值交互直播间前端**：支持深黑 / 浅白 / 暖纸 / 深海 4 套主题一键切换、多房间切换、本地视频播放/摄像头开播/Reactor 音频波形舞台、彩色飞屏弹幕、一键 20 并发 WebSocket 弹幕风暴压测与实时底层监控面板。

## 实测验证（WSL2 Ubuntu 22.04 Release）

- **全链路 E2E 测试（`./build/live_e2e_test`）**：**6/6 全部通过**（HTTP 与 Prometheus 指标、RFC 6455 握手/广播/敏感词过滤、高优礼物、`PulseConfig` 全员禁言热推送、`room_service` 强杀故障转移、**服务端单路二进制媒体中继与迟到观众初始化头自动缓存分发**）。
- **WebSocket 扇出压测（`./build/bench_pulselive`）— 50ms 批量合并扇出优化前后对比**：
  - **优化前（逐条扇出，128 观众 × 80 条 = 10,240）**：**26,729 msg/s**，发送 10,240 帧
  - **优化后（50ms / 32 条批量合并，128 观众 × 80 条 = 10,240）**：**68,020 msg/s（+2.54×）**，仅发送 **512 帧**（**系统调用减少 95%**），0 丢包
  - **高突发压测（128 观众 × 200 条 = 25,600）**：**127,418 msg/s（+4.77×）**，仅发送 **1,024 帧**（**系统调用减少 96%**），0 丢包，P50 = **73 ms**，P99 = **166 ms**

## 快速开始

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j4
./build/live_e2e_test
./start_live.sh
```

启动后访问：
- 直播间主界面：`http://127.0.0.1:8090`
- Prometheus 监控指标：`http://127.0.0.1:8090/metrics`
- PulseConfig 运维台：`http://127.0.0.1:8085`
