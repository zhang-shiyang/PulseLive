#!/usr/bin/env bash
set -e

ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
BUILD_DIR="$ROOT_DIR/build"
RPC_BUILD="$BUILD_DIR/pulserpc_build"

if [ ! -x "$BUILD_DIR/live_gateway" ] || [ ! -x "$BUILD_DIR/room_service" ]; then
  echo "Building PulseLive..."
  cmake -S "$ROOT_DIR" -B "$BUILD_DIR" -DCMAKE_BUILD_TYPE=Release
  cmake --build "$BUILD_DIR" -j4
fi

cleanup() {
  echo ""
  echo "Stopping PulseLive distributed cluster..."
  kill $PID_GW $PID_R2 $PID_R1 $PID_WEB $PID_CFG $PID_BROKER $PID_REG 2>/dev/null || true
  pkill -f "registry_server|topic_broker_server|config_server|config_web_gateway|room_service|live_gateway" 2>/dev/null || true
  wait 2>/dev/null || true
  echo "Stopped."
}
trap cleanup HUP INT TERM EXIT

pkill -f "registry_server|topic_broker_server|config_server|config_web_gateway|room_service|live_gateway" 2>/dev/null || true
sleep 0.2

"$RPC_BUILD/registry_server" >/tmp/pulselive_reg.log 2>&1 &
PID_REG=$!
"$RPC_BUILD/topic_broker_server" >/tmp/pulselive_broker.log 2>&1 &
PID_BROKER=$!
sleep 0.4

"$RPC_BUILD/config_server" 9101 /tmp/pulselive_cfg.json >/tmp/pulselive_cfg.log 2>&1 &
PID_CFG=$!
sleep 0.3

"$BUILD_DIR/room_service" 9301 127.0.0.1 8080 127.0.0.1 7070 2 4 >/tmp/pulselive_r1.log 2>&1 &
PID_R1=$!
"$BUILD_DIR/room_service" 9302 127.0.0.1 8080 127.0.0.1 7070 2 4 >/tmp/pulselive_r2.log 2>&1 &
PID_R2=$!
sleep 0.4

"$RPC_BUILD/config_web_gateway" 8085 127.0.0.1 8080 127.0.0.1 7070 >/tmp/pulselive_cfgweb.log 2>&1 &
PID_WEB=$!

echo "============================================================"
echo " PulseLive Distributed Cluster Started!"
echo "   Live Studio UI        : http://127.0.0.1:8090"
echo "   Prometheus Metrics    : http://127.0.0.1:8090/metrics"
echo "   PulseConfig Console   : http://127.0.0.1:8085"
echo "   RegistryServer        : 127.0.0.1:8080"
echo "   TopicBroker (Pub/Sub) : 127.0.0.1:7070"
echo "   RoomService Cluster   : 127.0.0.1:9301, 127.0.0.1:9302"
echo " Tip: In PulseConfig (8085), set 'live.mute_all' = 'true' or"
echo "      'live.rate_limit_qps' = '5' to test live hot-reload!"
echo "============================================================"

cd "$ROOT_DIR"
"$BUILD_DIR/live_gateway" 8090 127.0.0.1 8080 127.0.0.1 7070 "$ROOT_DIR/web" 4 32 &
PID_GW=$!
wait $PID_GW
