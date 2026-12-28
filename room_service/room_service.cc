#include <algorithm>
#include <atomic>
#include <chrono>
#include <csignal>
#include <cstdlib>
#include <deque>
#include <iostream>
#include <memory>
#include <mutex>
#include <sstream>
#include <string>
#include <unordered_map>
#include <vector>

#include <json/json.h>

#include "rpc/client/clients.hpp"
#include "rpc/common/logger.hpp"
#include "rpc/common/utils.hpp"
#include "rpc/server/servers.hpp"
#include "ws_http.hpp"

namespace {

int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

struct TokenBucket {
    double tokens = 200.0;
    double capacity = 200.0;
    int64_t last_refill_ms = 0;

    bool Allow(int qps) {
        int64_t now = NowMs();
        if (last_refill_ms == 0) {
            last_refill_ms = now;
            tokens = static_cast<double>(qps);
            capacity = static_cast<double>(qps);
        }
        capacity = static_cast<double>(std::max(1, qps));
        double elapsed_sec = static_cast<double>(now - last_refill_ms) / 1000.0;
        if (elapsed_sec > 0.0) {
            tokens = std::min(capacity, tokens + elapsed_sec * capacity);
            last_refill_ms = now;
        }
        if (tokens >= 1.0) {
            tokens -= 1.0;
            return true;
        }
        return false;
    }
};

struct RoomState {
    std::string id;
    std::string title;
    std::string anchor;
    std::string tag;
    std::string accent;
    uint64_t next_seq = 1;
    uint64_t total_danmaku = 0;
    uint64_t total_gifts = 0;
    TokenBucket limiter;
    std::deque<Json::Value> history;
};

class RoomServiceEngine {
public:
    RoomServiceEngine(const std::string &node_id, const std::string &reg_ip, int reg_port,
                      const std::string &broker_ip, int broker_port)
        : _node_id(node_id),
          _mute_all(false),
          _rate_limit_qps(300),
          _rate_limited_total(0),
          _filtered_total(0) {
        initDefaultRooms();
        _banned_words = {"外挂", "刷单", "代练广告"};

        _topic_client = std::make_shared<rpc::client::TopicClient>(broker_ip, broker_port);
        for (const auto &kv : _rooms) {
            _topic_client->create("room:" + kv.first);
        }

        // Pull initial PulseConfig if online, then subscribe to cfg:* hot-push
        initConfigHotReload(reg_ip, reg_port);
    }

    ~RoomServiceEngine() {
        if (_topic_client) {
            _topic_client->shutdown();
        }
    }

    std::string ListRooms(const std::string &) {
        std::lock_guard<std::mutex> lk(_mu);
        Json::Value root(Json::objectValue);
        Json::Value arr(Json::arrayValue);
        for (const auto &id : _room_order) {
            const auto &r = _rooms[id];
            Json::Value item(Json::objectValue);
            item["id"] = r.id;
            item["title"] = r.title;
            item["anchor"] = r.anchor;
            item["tag"] = r.tag;
            item["accent"] = r.accent;
            item["total_danmaku"] = static_cast<Json::UInt64>(r.total_danmaku);
            item["total_gifts"] = static_cast<Json::UInt64>(r.total_gifts);
            arr.append(item);
        }
        root["ok"] = true;
        root["node_id"] = _node_id;
        root["rooms"] = arr;
        root["mute_all"] = _mute_all.load();
        root["rate_limit_qps"] = _rate_limit_qps.load();
        root["rate_limited_total"] = static_cast<Json::UInt64>(_rate_limited_total.load());
        root["filtered_total"] = static_cast<Json::UInt64>(_filtered_total.load());
        std::string out;
        rpc::JsonUtil::serialize(root, out);
        return out;
    }

    std::string GetRoomHistory(const std::string &req_json) {
        Json::Value req;
        Json::Value rsp(Json::objectValue);
        if (!rpc::JsonUtil::unserialize(req_json, req) || !req.isObject()) {
            rsp["ok"] = false;
            rsp["reason"] = "invalid json";
            std::string out;
            rpc::JsonUtil::serialize(rsp, out);
            return out;
        }
        std::string room_id = req["room_id"].isString() ? req["room_id"].asString() : "1001";

        std::lock_guard<std::mutex> lk(_mu);
        RoomState &room = getOrCreateRoomLocked(room_id);
        rsp["ok"] = true;
        rsp["node_id"] = _node_id;
        rsp["room_id"] = room.id;
        rsp["title"] = room.title;
        rsp["anchor"] = room.anchor;
        rsp["tag"] = room.tag;
        rsp["mute_all"] = _mute_all.load();
        rsp["rate_limit_qps"] = _rate_limit_qps.load();
        Json::Value hist(Json::arrayValue);
        for (const auto &m : room.history) {
            hist.append(m);
        }
        rsp["history"] = hist;
        std::string out;
        rpc::JsonUtil::serialize(rsp, out);
        return out;
    }

    std::string SendDanmaku(const std::string &req_json) {
        Json::Value req;
        Json::Value rsp(Json::objectValue);
        if (!rpc::JsonUtil::unserialize(req_json, req) || !req.isObject()) {
            rsp["ok"] = false;
            rsp["code"] = "INVALID_JSON";
            rsp["reason"] = "消息格式错误";
            std::string out;
            rpc::JsonUtil::serialize(rsp, out);
            return out;
        }

        std::string room_id = req["room_id"].isString() ? req["room_id"].asString() : "1001";
        if (!pulselive::IsValidRoomId(room_id)) room_id = "1001";
        std::string user = pulselive::TruncateUtf8Safe(
            req["user"].isString() ? req["user"].asString() : "匿名观众", 48);
        if (user.empty()) user = "匿名观众";
        std::string text = pulselive::TruncateUtf8Safe(
            req["text"].isString() ? req["text"].asString() : "", 240);
        std::string color = req["color"].isString() ? req["color"].asString() : "#ffffff";
        if (!pulselive::IsValidHexColor(color)) color = "#ffffff";
        std::string mode = req["mode"].isString() ? req["mode"].asString() : "scroll";
        if (mode != "scroll" && mode != "top" && mode != "bottom") mode = "scroll";
        int64_t client_ts = req["client_ts"].isIntegral() ? req["client_ts"].asInt64() : 0;

        if (text.empty()) {
            rsp["ok"] = false;
            rsp["code"] = "EMPTY";
            rsp["reason"] = "弹幕内容不能为空";
            std::string out;
            rpc::JsonUtil::serialize(rsp, out);
            return out;
        }

        if (_mute_all.load()) {
            rsp["ok"] = false;
            rsp["code"] = "MUTED";
            rsp["reason"] = "当前已开启全员禁言（PulseConfig 热管控）";
            std::string out;
            rpc::JsonUtil::serialize(rsp, out);
            return out;
        }

        bool filtered = false;
        std::string clean_text = filterBannedWords(text, &filtered);
        if (filtered) {
            _filtered_total.fetch_add(1, std::memory_order_relaxed);
        }

        Json::Value event(Json::objectValue);
        {
            std::lock_guard<std::mutex> lk(_mu);
            RoomState &room = getOrCreateRoomLocked(room_id);
            if (!room.limiter.Allow(_rate_limit_qps.load())) {
                _rate_limited_total.fetch_add(1, std::memory_order_relaxed);
                rsp["ok"] = false;
                rsp["code"] = "RATE_LIMITED";
                rsp["reason"] = "弹幕发送过快，已触发房间令牌桶限流";
                std::string out;
                rpc::JsonUtil::serialize(rsp, out);
                return out;
            }

            event["type"] = "danmaku";
            event["room_id"] = room_id;
            event["seq"] = static_cast<Json::UInt64>(room.next_seq++);
            event["user"] = user;
            event["text"] = clean_text;
            event["color"] = color;
            event["mode"] = mode;
            event["filtered"] = filtered;
            event["node_id"] = _node_id;
            event["ts"] = static_cast<Json::Int64>(NowMs());
            if (client_ts > 0) {
                event["client_ts"] = static_cast<Json::Int64>(client_ts);
            }

            room.total_danmaku++;
            room.history.push_back(event);
            while (room.history.size() > 50) {
                room.history.pop_front();
            }
        }

        std::string payload;
        rpc::JsonUtil::serialize(event, payload);
        publishRoomEvent(room_id, payload);

        rsp["ok"] = true;
        rsp["seq"] = event["seq"];
        rsp["filtered"] = filtered;
        rsp["node_id"] = _node_id;
        std::string out;
        rpc::JsonUtil::serialize(rsp, out);
        return out;
    }

    std::string SendGift(const std::string &req_json) {
        Json::Value req;
        Json::Value rsp(Json::objectValue);
        if (!rpc::JsonUtil::unserialize(req_json, req) || !req.isObject()) {
            rsp["ok"] = false;
            rsp["reason"] = "invalid json";
            std::string out;
            rpc::JsonUtil::serialize(rsp, out);
            return out;
        }

        std::string room_id = req["room_id"].isString() ? req["room_id"].asString() : "1001";
        if (!pulselive::IsValidRoomId(room_id)) room_id = "1001";
        std::string user = pulselive::TruncateUtf8Safe(
            req["user"].isString() ? req["user"].asString() : "匿名观众", 48);
        if (user.empty()) user = "匿名观众";
        std::string gift_name = pulselive::TruncateUtf8Safe(
            req["gift"].isString() ? req["gift"].asString() : "超级火箭", 48);
        if (gift_name.empty()) gift_name = "超级火箭";
        int count = req["count"].isIntegral() ? std::max(1, std::min(99, req["count"].asInt())) : 1;

        Json::Value event(Json::objectValue);
        {
            std::lock_guard<std::mutex> lk(_mu);
            RoomState &room = getOrCreateRoomLocked(room_id);
            event["type"] = "gift";
            event["room_id"] = room_id;
            event["seq"] = static_cast<Json::UInt64>(room.next_seq++);
            event["user"] = user;
            event["gift"] = gift_name;
            event["count"] = count;
            event["priority"] = "high";
            event["node_id"] = _node_id;
            event["ts"] = static_cast<Json::Int64>(NowMs());

            room.total_gifts += static_cast<uint64_t>(count);
            room.history.push_back(event);
            while (room.history.size() > 50) {
                room.history.pop_front();
            }
        }

        std::string payload;
        rpc::JsonUtil::serialize(event, payload);
        publishRoomEvent(room_id, payload);

        rsp["ok"] = true;
        rsp["seq"] = event["seq"];
        rsp["node_id"] = _node_id;
        std::string out;
        rpc::JsonUtil::serialize(rsp, out);
        return out;
    }

private:
    void initDefaultRooms() {
        auto add = [this](const std::string &id, const std::string &title,
                          const std::string &anchor, const std::string &tag,
                          const std::string &accent) {
            RoomState r;
            r.id = id;
            r.title = title;
            r.anchor = anchor;
            r.tag = tag;
            r.accent = accent;
            _rooms[id] = std::move(r);
            _room_order.push_back(id);
        };
        add("1001", "PulseNet 高并发网络引擎实战直播间", "张世洋 · Systems", "高并发架构", "#38bdf8");
        add("1002", "C++17 epoll / Reactor 内核源码研习", "内核实验室", "硬核编程", "#a855f7");
        add("1003", "深夜极客代码与 Lo-Fi 节奏电台", "PulseFM", "极客电台", "#f59e0b");
    }

    RoomState &getOrCreateRoomLocked(const std::string &room_id) {
        auto it = _rooms.find(room_id);
        if (it != _rooms.end()) return it->second;
        if (!pulselive::IsValidRoomId(room_id) || _rooms.size() >= 128) {
            return _rooms["1001"];
        }
        RoomState r;
        r.id = room_id;
        r.title = "PulseLive 直播间 #" + room_id;
        r.anchor = "主播 #" + room_id;
        r.tag = "自定义房间";
        r.accent = "#10b981";
        _rooms[room_id] = std::move(r);
        _room_order.push_back(room_id);
        _topic_client->create("room:" + room_id);
        return _rooms[room_id];
    }

    void publishRoomEvent(const std::string &room_id, const std::string &payload) {
        std::lock_guard<std::mutex> lk(_pub_mu);
        if (_topic_client) {
            _topic_client->publish("room:" + room_id, payload);
        }
    }

    std::string filterBannedWords(const std::string &input, bool *filtered) {
        std::string out = input;
        std::lock_guard<std::mutex> lk(_words_mu);
        for (const auto &w : _banned_words) {
            if (w.empty()) continue;
            size_t pos = 0;
            while ((pos = out.find(w, pos)) != std::string::npos) {
                out.replace(pos, w.size(), "***");
                pos += 3;
                if (filtered) *filtered = true;
            }
        }
        return out;
    }

    void initConfigHotReload(const std::string &reg_ip, int reg_port) {
        try {
            rpc::client::RpcClient cfg_client(true, reg_ip, reg_port);
            cfg_client.setTimeout(1500);
            cfg_client.setMaxRetries(0);
            Json::Value rsp;
            if (cfg_client.callTyped("ConfigGet", rsp, std::string("live.mute_all")) && rsp["found"].asBool()) {
                applyConfig("live.mute_all", rsp["value"].asString());
            }
            if (cfg_client.callTyped("ConfigGet", rsp, std::string("live.rate_limit_qps")) && rsp["found"].asBool()) {
                applyConfig("live.rate_limit_qps", rsp["value"].asString());
            }
            if (cfg_client.callTyped("ConfigGet", rsp, std::string("live.banned_words")) && rsp["found"].asBool()) {
                applyConfig("live.banned_words", rsp["value"].asString());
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
        if (key == "live.mute_all") {
            bool on = (val == "true" || val == "1" || val == "on");
            _mute_all.store(on);
            ILOG("[%s][PulseConfig] live.mute_all = %s", _node_id.c_str(), on ? "true" : "false");
        } else if (key == "live.rate_limit_qps") {
            int qps = std::atoi(val.c_str());
            if (qps >= 1 && qps <= 100000) {
                _rate_limit_qps.store(qps);
                ILOG("[%s][PulseConfig] live.rate_limit_qps = %d", _node_id.c_str(), qps);
            }
        } else if (key == "live.banned_words") {
            std::vector<std::string> words;
            std::stringstream ss(val);
            std::string item;
            while (std::getline(ss, item, ',')) {
                size_t a = item.find_first_not_of(" \t\r\n");
                size_t b = item.find_last_not_of(" \t\r\n");
                if (a != std::string::npos) {
                    words.push_back(item.substr(a, b - a + 1));
                }
            }
            std::lock_guard<std::mutex> lk(_words_mu);
            _banned_words = std::move(words);
            ILOG("[%s][PulseConfig] live.banned_words updated (%zu words)", _node_id.c_str(), _banned_words.size());
        }
    }

    std::string _node_id;
    std::mutex _mu;
    std::unordered_map<std::string, RoomState> _rooms;
    std::vector<std::string> _room_order;

    std::mutex _words_mu;
    std::vector<std::string> _banned_words;

    std::mutex _pub_mu;
    rpc::client::TopicClient::ptr _topic_client;

    std::atomic<bool> _mute_all;
    std::atomic<int> _rate_limit_qps;
    std::atomic<uint64_t> _rate_limited_total;
    std::atomic<uint64_t> _filtered_total;
};

}  // namespace

int main(int argc, char *argv[]) {
    std::signal(SIGPIPE, SIG_IGN);
    int port = (argc > 1) ? std::atoi(argv[1]) : 9301;
    std::string reg_ip = (argc > 2) ? argv[2] : "127.0.0.1";
    int reg_port = (argc > 3) ? std::atoi(argv[3]) : 8080;
    std::string broker_ip = (argc > 4) ? argv[4] : "127.0.0.1";
    int broker_port = (argc > 5) ? std::atoi(argv[5]) : 7070;
    int io_threads = (argc > 6) ? std::atoi(argv[6]) : 2;
    int worker_threads = (argc > 7) ? std::atoi(argv[7]) : 4;

    std::string node_id = "room-node-" + std::to_string(port);
    ILOG("Starting PulseLive RoomService [%s] on 127.0.0.1:%d (registry=%s:%d, broker=%s:%d)",
         node_id.c_str(), port, reg_ip.c_str(), reg_port, broker_ip.c_str(), broker_port);

    RoomServiceEngine engine(node_id, reg_ip, reg_port, broker_ip, broker_port);
    rpc::server::RpcServer server(rpc::Address("127.0.0.1", port), true,
                                  rpc::Address(reg_ip, reg_port),
                                  io_threads, worker_threads);

    server.registerTypedMethod("ListRooms", [&engine](const std::string &req) {
        return engine.ListRooms(req);
    });
    server.registerTypedMethod("GetRoomHistory", [&engine](const std::string &req) {
        return engine.GetRoomHistory(req);
    });
    server.registerTypedMethod("SendDanmaku", [&engine](const std::string &req) {
        return engine.SendDanmaku(req);
    });
    server.registerTypedMethod("SendGift", [&engine](const std::string &req) {
        return engine.SendGift(req);
    });

    server.start();
    return 0;
}
