#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <memory>
#include <mutex>
#include <random>
#include <sstream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <json/json.h>

#include "pulsenet/net/TcpServer.h"
#include "rpc/client/clients.hpp"
#include "rpc/common/logger.hpp"
#include "rpc/common/thread_pool.hpp"
#include "rpc/common/utils.hpp"
#include "ws_http.hpp"

namespace {

using namespace pulsenet;
using namespace pulselive;

int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

std::string ReadFileAll(const std::string &path) {
    std::ifstream ifs(path, std::ios::binary);
    if (!ifs.is_open()) return "";
    std::ostringstream oss;
    oss << ifs.rdbuf();
    return oss.str();
}

std::string ResolveAdminKey() {
    const char *env_key = std::getenv("PULSELIVE_ADMIN_KEY");
    if (env_key && env_key[0] != '\0') {
        return std::string(env_key);
    }
    std::random_device rd;
    std::mt19937_64 gen(rd());
    std::uniform_int_distribution<uint64_t> dist;
    std::ostringstream oss;
    oss << std::hex << std::setw(16) << std::setfill('0') << dist(gen);
    return oss.str();
}

static constexpr size_t kMaxActiveRooms = 128;

struct SessionContext {
    bool is_ws = false;
    bool is_admin = false;
    std::string room_id;
    std::string user_name;
    std::atomic<bool> congested{false};
    uint64_t conn_id = 0;
    ConnectionPtr conn;
};

struct RoomMediaState {
    uint64_t broadcaster_id = 0;
    std::string broadcaster_name;
    std::string mime;
    std::string init_segment;
};

class LiveGateway {
public:
    LiveGateway(int port, const std::string &reg_ip, int reg_port,
                const std::string &broker_ip, int broker_port,
                const std::string &web_dir, int io_threads, size_t high_water_mark)
        : _port(port),
          _web_dir(web_dir),
          _admin_key(ResolveAdminKey()),
          _server(port),
          _rpc_client(true, reg_ip, reg_port, rpc::client::LoadBalanceStrategy::CONSISTENT_HASH),
          _rpc_pool(8, 4096),
          _backpressure_drop_enabled(true),
          _mute_all(false),
          _rate_limit_qps(300),
          _ws_online(0),
          _broadcast_msgs_total(0),
          _backpressure_events(0),
          _backpressure_dropped(0),
          _rate_limited_total(0),
          _qps_window_count(0),
          _last_qps(0) {
        _rpc_client.setTimeout(3000);
        _rpc_client.setMaxRetries(2);

        _topic_client = std::make_shared<rpc::client::TopicClient>(broker_ip, broker_port);
        initConfigHotReload();

        // Configure PulseNet TcpServer with full production feature set
        _server.SetThreadCount(io_threads);
        _server.EnableMultiAcceptor(true);     // SO_REUSEPORT multi-core accept
        _server.EnableInactiveRelease(90);     // TimerWheel zombie connection reaper
        _server.SetHighWaterMarkCallback(
            [this](const ConnectionPtr &conn, size_t) { onHighWaterMark(conn); },
            high_water_mark);
        // Hard send-buffer ceiling (8MB) to disconnect malicious slow-readers / ping floods
        _server.SetMaxSendBufferSize(8u * 1024u * 1024u);
        _server.SetWriteCompleteCallback(
            [this](const ConnectionPtr &conn) { onWriteComplete(conn); });
        _server.SetConnectedCallback([this](const ConnectionPtr &conn) { onConnected(conn); });
        _server.SetMessageCallback(
            [this](const ConnectionPtr &conn, Buffer *buf) { onMessage(conn, buf); });
        _server.SetClosedCallback([this](const ConnectionPtr &conn) { onClosed(conn); });

        // Periodic 1-second QPS ticker & 50ms Batch Danmaku Fan-Out on PulseNet's TimerQueue
        scheduleQpsTick();
        scheduleBatchFlush();
    }

    ~LiveGateway() {
        _rpc_pool.stop();
        if (_topic_client) _topic_client->shutdown();
    }

    void Start() {
        ILOG("PulseLive Gateway (100%% PulseNet) listening on http://127.0.0.1:%d (WS: /ws, Metrics: /metrics)",
             _port);
        if (!std::getenv("PULSELIVE_ADMIN_KEY")) {
            ILOG("PulseLive generated ephemeral Studio Admin Key: %s (set PULSELIVE_ADMIN_KEY to override)",
                 _admin_key.c_str());
        }
        _server.Start();
    }

    void GracefulStop() {
        _server.GracefulShutdown(2000);
    }

private:
    void scheduleQpsTick() {
        _server.RunAfterMs(1000, [this]() {
            uint64_t c = _qps_window_count.exchange(0, std::memory_order_relaxed);
            _last_qps.store(c, std::memory_order_relaxed);
            scheduleQpsTick();
        });
    }

    void scheduleBatchFlush() {
        _server.RunAfterMs(50, [this]() {
            flushAllBatches();
            scheduleBatchFlush();
        });
    }

    void enqueueDanmakuBatch(const std::string &room_id, const std::string &payload) {
        std::vector<std::string> immediate_flush;
        {
            std::lock_guard<std::mutex> lk(_batch_mu);
            auto &q = _pending_danmaku[room_id];
            q.push_back(payload);
            if (q.size() >= 32) {
                immediate_flush.swap(q);
            }
        }
        if (!immediate_flush.empty()) {
            flushRoomBatch(room_id, immediate_flush);
        }
    }

    void flushAllBatches() {
        std::unordered_map<std::string, std::vector<std::string>> snapshot;
        {
            std::lock_guard<std::mutex> lk(_batch_mu);
            for (auto &kv : _pending_danmaku) {
                if (!kv.second.empty()) {
                    snapshot[kv.first].swap(kv.second);
                }
            }
        }
        for (const auto &kv : snapshot) {
            flushRoomBatch(kv.first, kv.second);
        }
    }

    void flushRoomBatch(const std::string &room_id, const std::vector<std::string> &items) {
        if (items.empty()) return;
        _batch_flushes_total.fetch_add(1, std::memory_order_relaxed);
        if (items.size() == 1) {
            broadcastFrameToRoom(room_id, items[0], false, 1);
            return;
        }
        // Pack K danmaku JSON objects into 1 RFC 6455 frame to amortize syscalls by (K-1)*N
        std::string batch;
        batch.reserve(items.size() * 140 + 64);
        batch += "{\"type\":\"danmaku_batch\",\"room_id\":\"";
        batch += room_id;
        batch += "\",\"items\":[";
        for (size_t i = 0; i < items.size(); ++i) {
            if (i > 0) batch.push_back(',');
            batch += items[i];
        }
        batch += "]}";
        uint64_t sent_viewers = broadcastFrameToRoom(room_id, batch, false, items.size());
        if (sent_viewers > 0 && items.size() > 1) {
            _syscalls_saved_total.fetch_add((items.size() - 1) * sent_viewers, std::memory_order_relaxed);
        }
    }

    void initConfigHotReload() {
        try {
            Json::Value rsp;
            if (_rpc_client.callTyped("ConfigGet", rsp, std::string("live.backpressure_drop")) &&
                rsp["found"].asBool()) {
                applyConfig("live.backpressure_drop", rsp["value"].asString());
            }
            if (_rpc_client.callTyped("ConfigGet", rsp, std::string("live.mute_all")) &&
                rsp["found"].asBool()) {
                applyConfig("live.mute_all", rsp["value"].asString());
            }
            if (_rpc_client.callTyped("ConfigGet", rsp, std::string("live.rate_limit_qps")) &&
                rsp["found"].asBool()) {
                applyConfig("live.rate_limit_qps", rsp["value"].asString());
            }
        } catch (...) {
        }

        _topic_client->create("cfg:*");
        _topic_client->subscribe("cfg:*", [this](const std::string &, const std::string &payload) {
            Json::Value ev;
            if (!rpc::JsonUtil::unserialize(payload, ev) || !ev.isObject()) return;
            if (ev["op"].asString() == "SET") {
                applyConfig(ev["key"].asString(), ev["value"].asString());
            }
        });
    }

    void applyConfig(const std::string &key, const std::string &val) {
        if (key == "live.backpressure_drop") {
            bool on = (val == "true" || val == "1" || val == "on");
            _backpressure_drop_enabled.store(on);
            ILOG("[Gateway][PulseConfig] live.backpressure_drop = %s", on ? "true" : "false");
        } else if (key == "live.mute_all") {
            bool on = (val == "true" || val == "1" || val == "on");
            _mute_all.store(on);
            broadcastSystemNoticeToAll(on ? "主播/运维已开启全员禁言（PulseConfig 实时热推送）"
                                          : "全员禁言已解除，欢迎发送弹幕！");
        } else if (key == "live.rate_limit_qps") {
            int qps = std::atoi(val.c_str());
            if (qps >= 1) {
                _rate_limit_qps.store(qps);
            }
        }
    }

    void onConnected(const ConnectionPtr &conn) {
        conn->SetTcpNoDelay(true);
        auto ctx = std::make_shared<SessionContext>();
        ctx->conn_id = conn->Id();
        ctx->conn = conn;
        conn->SetContext(Any(ctx));
    }

    std::shared_ptr<SessionContext> getSession(const ConnectionPtr &conn) {
        Any *any = conn->GetContext();
        if (!any) return nullptr;
        auto *ptr = any->get<std::shared_ptr<SessionContext>>();
        return ptr ? *ptr : nullptr;
    }

    void onHighWaterMark(const ConnectionPtr &conn) {
        auto ctx = getSession(conn);
        if (ctx && ctx->is_ws) {
            ctx->congested.store(true, std::memory_order_relaxed);
            _backpressure_events.fetch_add(1, std::memory_order_relaxed);
        }
    }

    void onWriteComplete(const ConnectionPtr &conn) {
        auto ctx = getSession(conn);
        if (ctx && ctx->is_ws) {
            ctx->congested.store(false, std::memory_order_relaxed);
        }
    }

    void onClosed(const ConnectionPtr &conn) {
        auto ctx = getSession(conn);
        if (!ctx || !ctx->is_ws) return;
        std::string room_id = ctx->room_id;
        uint64_t cid = ctx->conn_id;
        size_t remaining = 0;
        bool was_broadcaster = false;
        uint64_t active_broadcaster = 0;
        bool was_media_broadcaster = false;
        {
            std::lock_guard<std::mutex> lk(_rooms_mu);
            auto it = _room_sessions.find(room_id);
            if (it != _room_sessions.end()) {
                it->second.erase(cid);
                remaining = it->second.size();
                if (remaining == 0) {
                    _room_sessions.erase(it);
                }
            }
            if (remaining == 0) {
                std::lock_guard<std::mutex> blk(_batch_mu);
                _pending_danmaku.erase(room_id);
            }
            auto bit = _room_broadcaster.find(room_id);
            if (bit != _room_broadcaster.end()) {
                if (bit->second == cid) {
                    _room_broadcaster.erase(bit);
                    was_broadcaster = true;
                } else {
                    active_broadcaster = bit->second;
                }
            }
            auto mit = _room_media.find(room_id);
            if (mit != _room_media.end() && mit->second.broadcaster_id == cid) {
                _room_media.erase(mit);
                was_media_broadcaster = true;
            }
        }
        _ws_online.fetch_sub(1, std::memory_order_relaxed);
        if (was_media_broadcaster) {
            Json::Value ev(Json::objectValue);
            ev["type"] = "stream_stopped";
            ev["room_id"] = room_id;
            std::string s;
            rpc::JsonUtil::serialize(ev, s);
            broadcastFrameToRoom(room_id, s, true);
        }
        if (was_broadcaster) {
            Json::Value ev(Json::objectValue);
            ev["type"] = "rtc_live_stopped";
            ev["room_id"] = room_id;
            ev["broadcaster_id"] = std::to_string(cid);
            std::string s;
            rpc::JsonUtil::serialize(ev, s);
            broadcastFrameToRoom(room_id, s, true);
        } else if (active_broadcaster != 0) {
            Json::Value ev(Json::objectValue);
            ev["type"] = "rtc_viewer_left";
            ev["viewer_id"] = std::to_string(cid);
            std::string s;
            rpc::JsonUtil::serialize(ev, s);
            sendToPeer(room_id, active_broadcaster, s);
        }
        broadcastRoomStats(room_id, remaining);
    }

    void onMessage(const ConnectionPtr &conn, Buffer *buf) {
        auto ctx = getSession(conn);
        if (!ctx) return;

        if (!ctx->is_ws) {
            HttpRequest req;
            size_t consumed = 0;
            int rc = ParseHttpRequest(buf->ReadPosition(), buf->ReadableSize(), req, consumed);
            if (rc == 0) return;  // Wait for complete HTTP headers/body
            if (rc < 0) {
                buf->Clear();
                conn->Send(BuildHttpResponse(400, "Bad Request", "text/plain", "Bad HTTP Request"));
                conn->Shutdown();
                return;
            }
            buf->MoveReadOffset(consumed);
            handleHttpRequest(conn, ctx, req);
            return;
        }

        // WebSocket frame loop (enforce RFC 6455 client masking & control frame limits)
        while (buf->ReadableSize() > 0) {
            WsFrame frame;
            size_t consumed = 0;
            int rc = DecodeWsFrame(buf->ReadPosition(), buf->ReadableSize(), frame, consumed, true);
            if (rc == 0) break;
            if (rc < 0) {
                buf->Clear();
                conn->Send(EncodeWsServerFrame("", WsOpcode::Close));
                conn->Shutdown();
                return;
            }
            buf->MoveReadOffset(consumed);

            if (frame.opcode == WsOpcode::Ping) {
                if (!ctx->congested.load(std::memory_order_relaxed)) {
                    conn->Send(EncodeWsServerFrame(frame.payload, WsOpcode::Pong));
                }
            } else if (frame.opcode == WsOpcode::Close) {
                conn->Send(EncodeWsServerFrame("", WsOpcode::Close));
                conn->Shutdown();
                return;
            } else if (frame.opcode == WsOpcode::Text) {
                handleWsText(conn, ctx, frame.payload);
            } else if (frame.opcode == WsOpcode::Binary) {
                handleWsBinary(ctx, frame.payload);
            }
        }
    }

    void handleHttpRequest(const ConnectionPtr &conn, const std::shared_ptr<SessionContext> &ctx,
                           const HttpRequest &req) {
        // 1. WebSocket Upgrade on /ws
        std::string upgrade = req.Header("upgrade");
        std::transform(upgrade.begin(), upgrade.end(), upgrade.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        if (req.path == "/ws" && upgrade == "websocket") {
            std::string ws_key = req.Header("sec-websocket-key");
            if (ws_key.empty()) {
                conn->Send(BuildHttpResponse(400, "Bad Request", "text/plain", "Missing Sec-WebSocket-Key"));
                conn->Shutdown();
                return;
            }
            std::string room_id = req.QueryParam("room");
            if (room_id.empty()) room_id = "1001";
            if (!IsValidRoomId(room_id)) {
                conn->Send(BuildHttpResponse(400, "Bad Request", "text/plain", "Invalid room_id"));
                conn->Shutdown();
                return;
            }
            std::string user = TruncateUtf8Safe(req.QueryParam("user"), 48);
            if (user.empty()) user = "观众_" + std::to_string(conn->Id() % 10000);
            std::string role = req.QueryParam("role");
            std::string key = req.QueryParam("key");

            {
                std::lock_guard<std::mutex> lk(_rooms_mu);
                if (_room_sessions.find(room_id) == _room_sessions.end() &&
                    _room_sessions.size() >= kMaxActiveRooms) {
                    conn->Send(BuildHttpResponse(503, "Service Unavailable", "text/plain",
                                                 "Max active rooms limit reached"));
                    conn->Shutdown();
                    return;
                }
            }

            ctx->is_ws = true;
            ctx->is_admin = (role == "admin" && ConstantTimeEquals(key, _admin_key));
            ctx->room_id = room_id;
            ctx->user_name = user;
            conn->Send(BuildWsHandshakeResponse(ws_key));

            size_t room_online = 0;
            uint64_t active_broadcaster = 0;
            bool has_media_stream = false;
            std::string media_mime;
            std::string media_broadcaster_name;
            std::string media_init_seg;
            uint64_t my_peer_id = ctx->conn_id;
            {
                std::lock_guard<std::mutex> lk(_rooms_mu);
                _room_sessions[room_id][ctx->conn_id] = ctx;
                room_online = _room_sessions[room_id].size();
                auto bit = _room_broadcaster.find(room_id);
                if (bit != _room_broadcaster.end()) {
                    active_broadcaster = bit->second;
                }
                auto mit = _room_media.find(room_id);
                if (mit != _room_media.end() && mit->second.broadcaster_id != 0) {
                    has_media_stream = true;
                    media_mime = mit->second.mime;
                    media_broadcaster_name = mit->second.broadcaster_name;
                    media_init_seg = mit->second.init_segment;
                }
            }
            _ws_online.fetch_add(1, std::memory_order_relaxed);
            ensureRoomSubscribed(room_id);

            // Async fetch room history via PulseRPC (CONSISTENT_HASH by room_id) without blocking IO thread
            bool is_admin = ctx->is_admin;
            _rpc_pool.enqueue([this, conn, room_id, user, room_online, my_peer_id, active_broadcaster,
                               is_admin, has_media_stream, media_mime, media_broadcaster_name, media_init_seg]() {
                Json::Value hreq(Json::objectValue);
                hreq["room_id"] = room_id;
                std::string req_str;
                rpc::JsonUtil::serialize(hreq, req_str);

                Json::Value params = rpc::packTypedParams(req_str);
                Json::Value raw_rsp;
                Json::Value welcome(Json::objectValue);
                welcome["type"] = "welcome";
                welcome["peer_id"] = std::to_string(my_peer_id);
                welcome["is_admin"] = is_admin;
                welcome["broadcaster_id"] = active_broadcaster ? std::to_string(active_broadcaster) : "";
                welcome["stream_active"] = has_media_stream;
                welcome["stream_mime"] = media_mime;
                welcome["stream_broadcaster"] = media_broadcaster_name;
                welcome["room_id"] = room_id;
                welcome["user"] = user;
                welcome["online"] = static_cast<Json::UInt64>(room_online);
                welcome["mute_all"] = _mute_all.load();
                welcome["rate_limit_qps"] = _rate_limit_qps.load();
                welcome["backpressure_drop"] = _backpressure_drop_enabled.load();

                if (_rpc_client.call("GetRoomHistory", params, raw_rsp, room_id) && raw_rsp.isString()) {
                    Json::Value hrsp;
                    if (rpc::JsonUtil::unserialize(raw_rsp.asString(), hrsp) && hrsp.isObject()) {
                        welcome["title"] = hrsp["title"];
                        welcome["anchor"] = hrsp["anchor"];
                        welcome["tag"] = hrsp["tag"];
                        welcome["node_id"] = hrsp["node_id"];
                        welcome["history"] = hrsp["history"];
                    }
                }
                std::string w_str;
                rpc::JsonUtil::serialize(welcome, w_str);
                if (conn->Connected()) {
                    conn->Send(EncodeWsServerFrame(w_str));
                    if (has_media_stream && !media_init_seg.empty() && !is_admin) {
                        conn->Send(EncodeWsServerFrame(media_init_seg, WsOpcode::Binary));
                    }
                }
                broadcastRoomStats(room_id, room_online);
            });
            return;
        }

        // 2. Main Viewer Web UI
        if (req.path == "/" || req.path == "/index.html") {
            std::string html = ReadFileAll(_web_dir + "/index.html");
            if (html.empty()) {
                conn->Send(BuildHttpResponse(404, "Not Found", "text/plain; charset=utf-8",
                                             "web/index.html not found"));
            } else {
                conn->Send(BuildHttpResponse(200, "OK", "text/html; charset=utf-8", html));
            }
            conn->Shutdown();
            return;
        }

        // 2b. Streamer / Admin Studio UI
        if (req.path == "/studio" || req.path == "/admin") {
            std::string html = ReadFileAll(_web_dir + "/studio.html");
            if (html.empty()) {
                conn->Send(BuildHttpResponse(404, "Not Found", "text/plain; charset=utf-8",
                                             "web/studio.html not found"));
            } else {
                conn->Send(BuildHttpResponse(200, "OK", "text/html; charset=utf-8", html));
            }
            conn->Shutdown();
            return;
        }

        // 3. Health Endpoint
        if (req.path == "/health") {
            Json::Value j(Json::objectValue);
            j["status"] = "ok";
            j["engine"] = "PulseNet + PulseRPC + PulseConfig";
            j["ws_online"] = static_cast<Json::UInt64>(_ws_online.load());
            j["mute_all"] = _mute_all.load();
            j["rate_limit_qps"] = _rate_limit_qps.load();
            j["backpressure_drop"] = _backpressure_drop_enabled.load();
            std::string body;
            rpc::JsonUtil::serialize(j, body);
            conn->Send(BuildHttpResponse(200, "OK", "application/json; charset=utf-8", body));
            conn->Shutdown();
            return;
        }

        // 4. Prometheus Metrics Endpoint (PulseNet native + PulseLive business counters)
        if (req.path == "/metrics") {
            std::ostringstream oss;
            oss << _server.ExportPrometheusMetrics("pulselive_net");
            oss << "# TYPE pulselive_ws_online gauge\n"
                << "pulselive_ws_online " << _ws_online.load() << "\n"
                << "# TYPE pulselive_broadcast_messages_total counter\n"
                << "pulselive_broadcast_messages_total " << _broadcast_msgs_total.load() << "\n"
                << "# TYPE pulselive_broadcast_qps gauge\n"
                << "pulselive_broadcast_qps " << _last_qps.load() << "\n"
                << "# TYPE pulselive_backpressure_events_total counter\n"
                << "pulselive_backpressure_events_total " << _backpressure_events.load() << "\n"
                << "# TYPE pulselive_backpressure_dropped_total counter\n"
                << "pulselive_backpressure_dropped_total " << _backpressure_dropped.load() << "\n"
                << "# TYPE pulselive_rate_limited_total counter\n"
                << "pulselive_rate_limited_total " << _rate_limited_total.load() << "\n"
                << "# TYPE pulselive_batch_flushes_total counter\n"
                << "pulselive_batch_flushes_total " << _batch_flushes_total.load() << "\n"
                << "# TYPE pulselive_syscalls_saved_total counter\n"
                << "pulselive_syscalls_saved_total " << _syscalls_saved_total.load() << "\n"
                << "# TYPE pulselive_media_chunks_total counter\n"
                << "pulselive_media_chunks_total " << _media_chunks_total.load() << "\n"
                << "# TYPE pulselive_media_bytes_relayed_total counter\n"
                << "pulselive_media_bytes_relayed_total " << _media_bytes_relayed.load() << "\n";
            conn->Send(BuildHttpResponse(200, "OK", "text/plain; version=0.0.4; charset=utf-8", oss.str()));
            conn->Shutdown();
            return;
        }

        // 5. JSON Telemetry for Live Dashboard
        if (req.path == "/api/metrics") {
            MetricsSnapshot snap = _server.SnapshotMetrics();
            Json::Value j(Json::objectValue);
            j["ws_online"] = static_cast<Json::UInt64>(_ws_online.load());
            j["tcp_active"] = static_cast<Json::UInt64>(snap.active_connections);
            j["tcp_total"] = static_cast<Json::UInt64>(snap.total_connections);
            j["bytes_read"] = static_cast<Json::UInt64>(snap.bytes_read);
            j["bytes_written"] = static_cast<Json::UInt64>(snap.bytes_written);
            j["broadcast_msgs_total"] = static_cast<Json::UInt64>(_broadcast_msgs_total.load());
            j["broadcast_qps"] = static_cast<Json::UInt64>(_last_qps.load());
            j["backpressure_events"] = static_cast<Json::UInt64>(_backpressure_events.load());
            j["backpressure_dropped"] = static_cast<Json::UInt64>(_backpressure_dropped.load());
            j["rate_limited_total"] = static_cast<Json::UInt64>(_rate_limited_total.load());
            j["batch_flushes_total"] = static_cast<Json::UInt64>(_batch_flushes_total.load());
            j["syscalls_saved_total"] = static_cast<Json::UInt64>(_syscalls_saved_total.load());
            j["media_chunks_total"] = static_cast<Json::UInt64>(_media_chunks_total.load());
            j["media_bytes_relayed"] = static_cast<Json::UInt64>(_media_bytes_relayed.load());
            j["inactive_timeouts"] = static_cast<Json::UInt64>(snap.inactive_timeouts);
            j["mute_all"] = _mute_all.load();
            j["rate_limit_qps"] = _rate_limit_qps.load();
            j["backpressure_drop"] = _backpressure_drop_enabled.load();
            std::string body;
            rpc::JsonUtil::serialize(j, body);
            conn->Send(BuildHttpResponse(200, "OK", "application/json; charset=utf-8", body));
            conn->Shutdown();
            return;
        }

        // 6. List Rooms (dispatched to worker pool so IO thread stays non-blocking)
        if (req.path == "/api/rooms") {
            _rpc_pool.enqueue([this, conn]() {
                Json::Value params = rpc::packTypedParams(std::string("{}"));
                Json::Value raw_rsp;
                Json::Value out(Json::objectValue);
                if (_rpc_client.call("ListRooms", params, raw_rsp, "1001") && raw_rsp.isString()) {
                    rpc::JsonUtil::unserialize(raw_rsp.asString(), out);
                } else {
                    out["ok"] = false;
                    out["rooms"] = Json::Value(Json::arrayValue);
                }
                if (out["rooms"].isArray()) {
                    std::lock_guard<std::mutex> lk(_rooms_mu);
                    for (Json::ArrayIndex i = 0; i < out["rooms"].size(); ++i) {
                        std::string rid = out["rooms"][i]["id"].asString();
                        auto it = _room_sessions.find(rid);
                        out["rooms"][i]["online"] =
                            static_cast<Json::UInt64>(it == _room_sessions.end() ? 0 : it->second.size());
                    }
                }
                std::string body;
                rpc::JsonUtil::serialize(out, body);
                if (conn->Connected()) {
                    conn->Send(BuildHttpResponse(200, "OK", "application/json; charset=utf-8", body));
                    conn->Shutdown();
                }
            });
            return;
        }

        conn->Send(BuildHttpResponse(404, "Not Found", "text/plain", "Not Found"));
        conn->Shutdown();
    }

    void handleWsText(const ConnectionPtr &conn, const std::shared_ptr<SessionContext> &ctx,
                      const std::string &payload) {
        Json::Value msg;
        if (!rpc::JsonUtil::unserialize(payload, msg) || !msg.isObject()) return;
        std::string type = msg["type"].isString() ? msg["type"].asString() : "";

        if (type == "ping") {
            if (!ctx->congested.load(std::memory_order_relaxed)) {
                Json::Value pong(Json::objectValue);
                pong["type"] = "pong";
                pong["ts"] = static_cast<Json::Int64>(NowMs());
                std::string s;
                rpc::JsonUtil::serialize(pong, s);
                conn->Send(EncodeWsServerFrame(s));
            }
            return;
        }

        std::string room_id = ctx->room_id;
        std::string user = ctx->user_name;

        if (type == "danmaku") {
            msg["room_id"] = room_id;
            msg["user"] = user;
            std::string req_str;
            rpc::JsonUtil::serialize(msg, req_str);

            _rpc_pool.enqueue([this, conn, room_id, req_str]() {
                Json::Value params = rpc::packTypedParams(req_str);
                Json::Value raw_rsp;
                if (_rpc_client.call("SendDanmaku", params, raw_rsp, room_id) && raw_rsp.isString()) {
                    Json::Value rsp;
                    if (rpc::JsonUtil::unserialize(raw_rsp.asString(), rsp) && rsp.isObject() &&
                        !rsp["ok"].asBool()) {
                        if (rsp["code"].asString() == "RATE_LIMITED") {
                            _rate_limited_total.fetch_add(1, std::memory_order_relaxed);
                        }
                        Json::Value err(Json::objectValue);
                        err["type"] = "error";
                        err["code"] = rsp["code"];
                        err["reason"] = rsp["reason"];
                        std::string es;
                        rpc::JsonUtil::serialize(err, es);
                        if (conn->Connected()) {
                            conn->Send(EncodeWsServerFrame(es));
                        }
                    }
                }
            });
        } else if (type == "gift") {
            msg["room_id"] = room_id;
            msg["user"] = user;
            std::string req_str;
            rpc::JsonUtil::serialize(msg, req_str);

            _rpc_pool.enqueue([this, room_id, req_str]() {
                Json::Value params = rpc::packTypedParams(req_str);
                Json::Value raw_rsp;
                _rpc_client.call("SendGift", params, raw_rsp, room_id);
            });
        } else if (type == "stream_start") {
            if (!ctx->is_admin) {
                Json::Value err(Json::objectValue);
                err["type"] = "error";
                err["code"] = "FORBIDDEN";
                err["reason"] = "仅主播后台可推流开播";
                std::string es;
                rpc::JsonUtil::serialize(err, es);
                conn->Send(EncodeWsServerFrame(es));
                return;
            }
            std::string mime = msg["mime"].isString() ? msg["mime"].asString() : "video/webm; codecs=\"vp8,opus\"";
            {
                std::lock_guard<std::mutex> lk(_rooms_mu);
                RoomMediaState st;
                st.broadcaster_id = ctx->conn_id;
                st.broadcaster_name = user;
                st.mime = mime;
                _room_media[room_id] = std::move(st);
            }
            Json::Value ev(Json::objectValue);
            ev["type"] = "stream_started";
            ev["room_id"] = room_id;
            ev["mime"] = mime;
            ev["broadcaster_name"] = user;
            std::string s;
            rpc::JsonUtil::serialize(ev, s);
            broadcastFrameToRoom(room_id, s, true);
        } else if (type == "stream_stop") {
            bool cleared = false;
            {
                std::lock_guard<std::mutex> lk(_rooms_mu);
                auto mit = _room_media.find(room_id);
                if (mit != _room_media.end() && mit->second.broadcaster_id == ctx->conn_id) {
                    _room_media.erase(mit);
                    cleared = true;
                }
            }
            if (cleared) {
                Json::Value ev(Json::objectValue);
                ev["type"] = "stream_stopped";
                ev["room_id"] = room_id;
                std::string s;
                rpc::JsonUtil::serialize(ev, s);
                broadcastFrameToRoom(room_id, s, true);
            }
        } else if (type == "rtc_start_live") {
            if (!ctx->is_admin) {
                Json::Value err(Json::objectValue);
                err["type"] = "error";
                err["code"] = "FORBIDDEN";
                err["reason"] = "仅主播/管理员后台 (/studio) 可发起开播";
                std::string es;
                rpc::JsonUtil::serialize(err, es);
                conn->Send(EncodeWsServerFrame(es));
                return;
            }
            {
                std::lock_guard<std::mutex> lk(_rooms_mu);
                _room_broadcaster[room_id] = ctx->conn_id;
            }
            Json::Value ev(Json::objectValue);
            ev["type"] = "rtc_live_started";
            ev["room_id"] = room_id;
            ev["broadcaster_id"] = std::to_string(ctx->conn_id);
            ev["broadcaster_name"] = user;
            std::string s;
            rpc::JsonUtil::serialize(ev, s);
            broadcastFrameToRoom(room_id, s, true);
        } else if (type == "admin_notice") {
            if (!ctx->is_admin) return;
            std::string text = msg["text"].isString() ? msg["text"].asString() : "";
            if (!text.empty()) {
                Json::Value ev(Json::objectValue);
                ev["type"] = "system";
                ev["room_id"] = room_id;
                ev["text"] = text;
                ev["ts"] = static_cast<Json::Int64>(NowMs());
                std::string s;
                rpc::JsonUtil::serialize(ev, s);
                broadcastFrameToRoom(room_id, s, true);
            }
        } else if (type == "rtc_stop_live") {
            bool cleared = false;
            {
                std::lock_guard<std::mutex> lk(_rooms_mu);
                auto bit = _room_broadcaster.find(room_id);
                if (bit != _room_broadcaster.end() && bit->second == ctx->conn_id) {
                    _room_broadcaster.erase(bit);
                    cleared = true;
                }
            }
            if (cleared) {
                Json::Value ev(Json::objectValue);
                ev["type"] = "rtc_live_stopped";
                ev["room_id"] = room_id;
                ev["broadcaster_id"] = std::to_string(ctx->conn_id);
                std::string s;
                rpc::JsonUtil::serialize(ev, s);
                broadcastFrameToRoom(room_id, s, true);
            }
        } else if (type == "rtc_watch") {
            uint64_t bid = 0;
            {
                std::lock_guard<std::mutex> lk(_rooms_mu);
                auto bit = _room_broadcaster.find(room_id);
                if (bit != _room_broadcaster.end()) bid = bit->second;
            }
            if (bid != 0 && bid != ctx->conn_id) {
                Json::Value ev(Json::objectValue);
                ev["type"] = "rtc_viewer_join";
                ev["viewer_id"] = std::to_string(ctx->conn_id);
                ev["viewer_name"] = user;
                std::string s;
                rpc::JsonUtil::serialize(ev, s);
                sendToPeer(room_id, bid, s);
            }
        } else if (type == "rtc_offer" || type == "rtc_answer" || type == "rtc_ice") {
            std::string target_str = msg["target_id"].isString() ? msg["target_id"].asString() : "";
            if (!target_str.empty()) {
                uint64_t target_id = 0;
                try { target_id = std::stoull(target_str); } catch (...) { target_id = 0; }
                if (target_id != 0) {
                    msg["from_id"] = std::to_string(ctx->conn_id);
                    std::string s;
                    rpc::JsonUtil::serialize(msg, s);
                    sendToPeer(room_id, target_id, s);
                }
            }
        }
    }

    void sendToPeer(const std::string &room_id, uint64_t peer_id, const std::string &json_payload) {
        ConnectionPtr target_conn;
        {
            std::lock_guard<std::mutex> lk(_rooms_mu);
            auto rit = _room_sessions.find(room_id);
            if (rit != _room_sessions.end()) {
                auto cit = rit->second.find(peer_id);
                if (cit != rit->second.end() && cit->second) {
                    target_conn = cit->second->conn;
                }
            }
        }
        if (target_conn && target_conn->Connected()) {
            target_conn->Send(EncodeWsServerFrame(json_payload, WsOpcode::Text));
        }
    }

    void handleWsBinary(const std::shared_ptr<SessionContext> &ctx, const std::string &payload) {
        if (!ctx->is_admin || payload.empty()) return;
        const std::string &room_id = ctx->room_id;
        std::vector<std::shared_ptr<SessionContext>> targets;
        {
            std::lock_guard<std::mutex> lk(_rooms_mu);
            auto mit = _room_media.find(room_id);
            if (mit == _room_media.end() || mit->second.broadcaster_id != ctx->conn_id) return;
            // Cache the very first WebM/fMP4 EBML initialization segment for late-joining viewers
            if (mit->second.init_segment.empty()) {
                mit->second.init_segment = payload;
            }
            auto rit = _room_sessions.find(room_id);
            if (rit != _room_sessions.end()) {
                targets.reserve(rit->second.size());
                for (const auto &kv : rit->second) {
                    if (kv.first != ctx->conn_id) {
                        targets.push_back(kv.second);
                    }
                }
            }
        }
        if (targets.empty()) return;

        // Single-uplink -> N-viewer fan-out (encode binary frame ONCE)
        std::string frame = EncodeWsServerFrame(payload, WsOpcode::Binary);
        uint64_t relayed_bytes = 0;
        for (const auto &s : targets) {
            if (!s->conn || !s->conn->Connected()) continue;
            if (s->congested.load(std::memory_order_relaxed)) {
                _backpressure_dropped.fetch_add(1, std::memory_order_relaxed);
                continue;
            }
            s->conn->Send(frame);
            relayed_bytes += payload.size();
        }
        _media_chunks_total.fetch_add(1, std::memory_order_relaxed);
        _media_bytes_relayed.fetch_add(relayed_bytes, std::memory_order_relaxed);
    }

    void ensureRoomSubscribed(const std::string &room_id) {
        {
            std::lock_guard<std::mutex> lk(_sub_mu);
            if (_subscribed_rooms.count(room_id)) return;
            _subscribed_rooms.insert(room_id);
        }
        std::string topic = "room:" + room_id;
        _topic_client->create(topic);
        _topic_client->subscribe(topic, [this, room_id](const std::string &, const std::string &payload) {
            bool is_high_priority = (payload.find("\"type\":\"gift\"") != std::string::npos ||
                                     payload.find("\"type\":\"system\"") != std::string::npos);
            if (is_high_priority) {
                broadcastFrameToRoom(room_id, payload, true, 1);
            } else {
                enqueueDanmakuBatch(room_id, payload);
            }
        });
    }

    uint64_t broadcastFrameToRoom(const std::string &room_id, const std::string &json_payload,
                                  bool high_priority, uint64_t logical_msg_count = 1) {
        std::vector<std::shared_ptr<SessionContext>> targets;
        {
            std::lock_guard<std::mutex> lk(_rooms_mu);
            auto it = _room_sessions.find(room_id);
            if (it == _room_sessions.end() || it->second.empty()) return 0;
            targets.reserve(it->second.size());
            for (const auto &kv : it->second) {
                targets.push_back(kv.second);
            }
        }

        // Encode RFC 6455 frame ONCE for the entire room fan-out
        std::string frame = EncodeWsServerFrame(json_payload, WsOpcode::Text);
        bool drop_on_bp = _backpressure_drop_enabled.load(std::memory_order_relaxed);
        uint64_t sent_viewers = 0;

        for (const auto &s : targets) {
            if (!s->conn || !s->conn->Connected()) continue;
            // Core Backpressure Shedding: drop normal danmaku for congested slow consumers
            if (drop_on_bp && !high_priority && s->congested.load(std::memory_order_relaxed)) {
                _backpressure_dropped.fetch_add(logical_msg_count, std::memory_order_relaxed);
                continue;
            }
            s->conn->Send(frame);
            sent_viewers++;
        }

        if (sent_viewers > 0) {
            uint64_t delivered = sent_viewers * logical_msg_count;
            _broadcast_msgs_total.fetch_add(delivered, std::memory_order_relaxed);
            _qps_window_count.fetch_add(delivered, std::memory_order_relaxed);
        }
        return sent_viewers;
    }

    void broadcastRoomStats(const std::string &room_id, size_t online_count) {
        Json::Value ev(Json::objectValue);
        ev["type"] = "room_stats";
        ev["room_id"] = room_id;
        ev["online"] = static_cast<Json::UInt64>(online_count);
        std::string s;
        rpc::JsonUtil::serialize(ev, s);
        broadcastFrameToRoom(room_id, s, true);
    }

    void broadcastSystemNoticeToAll(const std::string &text) {
        std::vector<std::string> rids;
        {
            std::lock_guard<std::mutex> lk(_rooms_mu);
            for (const auto &kv : _room_sessions) {
                if (!kv.second.empty()) rids.push_back(kv.first);
            }
        }
        for (const auto &rid : rids) {
            Json::Value ev(Json::objectValue);
            ev["type"] = "system";
            ev["room_id"] = rid;
            ev["text"] = text;
            ev["mute_all"] = _mute_all.load();
            ev["ts"] = static_cast<Json::Int64>(NowMs());
            std::string s;
            rpc::JsonUtil::serialize(ev, s);
            broadcastFrameToRoom(rid, s, true);
        }
    }

    int _port;
    std::string _web_dir;
    std::string _admin_key;
    TcpServer _server;
    rpc::client::RpcClient _rpc_client;
    rpc::client::TopicClient::ptr _topic_client;
    rpc::ThreadPool _rpc_pool;

    std::mutex _rooms_mu;
    std::unordered_map<std::string, std::unordered_map<uint64_t, std::shared_ptr<SessionContext>>> _room_sessions;
    std::unordered_map<std::string, uint64_t> _room_broadcaster;
    std::unordered_map<std::string, RoomMediaState> _room_media;

    std::mutex _batch_mu;
    std::unordered_map<std::string, std::vector<std::string>> _pending_danmaku;

    std::mutex _sub_mu;
    std::unordered_set<std::string> _subscribed_rooms;

    std::atomic<bool> _backpressure_drop_enabled;
    std::atomic<bool> _mute_all;
    std::atomic<int> _rate_limit_qps;

    std::atomic<uint64_t> _ws_online;
    std::atomic<uint64_t> _broadcast_msgs_total;
    std::atomic<uint64_t> _backpressure_events;
    std::atomic<uint64_t> _backpressure_dropped;
    std::atomic<uint64_t> _rate_limited_total;
    std::atomic<uint64_t> _batch_flushes_total{0};
    std::atomic<uint64_t> _syscalls_saved_total{0};
    std::atomic<uint64_t> _media_chunks_total{0};
    std::atomic<uint64_t> _media_bytes_relayed{0};
    std::atomic<uint64_t> _qps_window_count;
    std::atomic<uint64_t> _last_qps;
};

LiveGateway *g_gateway = nullptr;

void HandleSig(int) {
    if (g_gateway) g_gateway->GracefulStop();
}

}  // namespace

int main(int argc, char *argv[]) {
    std::signal(SIGPIPE, SIG_IGN);
    std::signal(SIGINT, HandleSig);
    std::signal(SIGTERM, HandleSig);

    int port = (argc > 1) ? std::atoi(argv[1]) : 8090;
    std::string reg_ip = (argc > 2) ? argv[2] : "127.0.0.1";
    int reg_port = (argc > 3) ? std::atoi(argv[3]) : 8080;
    std::string broker_ip = (argc > 4) ? argv[4] : "127.0.0.1";
    int broker_port = (argc > 5) ? std::atoi(argv[5]) : 7070;
    std::string web_dir = (argc > 6) ? argv[6] : "./web";
    int io_threads = (argc > 7) ? std::atoi(argv[7]) : 4;
    size_t hwm_kb = (argc > 8) ? static_cast<size_t>(std::atoi(argv[8])) : 32;

    LiveGateway gw(port, reg_ip, reg_port, broker_ip, broker_port, web_dir, io_threads, hwm_kb * 1024);
    g_gateway = &gw;
    gw.Start();
    return 0;
}
