#include <arpa/inet.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cassert>
#include <chrono>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

#include <json/json.h>

#include "config_server_node.hpp"
#include "rpc/client/clients.hpp"
#include "rpc/common/utils.hpp"
#include "rpc/server/servers.hpp"
#include "ws_http.hpp"

#define CHECK(cond)                                                                              \
    do {                                                                                         \
        if (!(cond)) {                                                                           \
            std::cerr << "CHECK FAILED at " << __FILE__ << ":" << __LINE__ << ": " #cond "\n";  \
            std::exit(1);                                                                        \
        }                                                                                        \
    } while (0)

using namespace pulselive;

namespace {

int ConnectTcp(int port) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    struct timeval tv {6, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);
    if (connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) {
        close(fd);
        return -1;
    }
    return fd;
}

bool SendAll(int fd, const std::string &data) {
    size_t sent = 0;
    while (sent < data.size()) {
        ssize_t n = send(fd, data.data() + sent, data.size() - sent, MSG_NOSIGNAL);
        if (n <= 0) return false;
        sent += static_cast<size_t>(n);
    }
    return true;
}

std::string HttpGet(int port, const std::string &path) {
    int fd = ConnectTcp(port);
    if (fd < 0) return "";
    std::string req = "GET " + path + " HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n";
    SendAll(fd, req);
    std::string resp;
    char buf[4096];
    ssize_t n = 0;
    while ((n = recv(fd, buf, sizeof(buf), 0)) > 0) {
        resp.append(buf, static_cast<size_t>(n));
    }
    close(fd);
    return resp;
}

struct WsClient {
    int fd = -1;
    std::string rx_buf;

    bool Connect(int port, const std::string &room, const std::string &user, const std::string &extra_q = "") {
        fd = ConnectTcp(port);
        if (fd < 0) return false;
        std::string key = "dGhlIHNhbXBsZSBub25jZQ==";
        std::string req = "GET /ws?room=" + room + "&user=" + user + extra_q +
                          " HTTP/1.1\r\n"
                          "Host: 127.0.0.1\r\n"
                          "Upgrade: websocket\r\n"
                          "Connection: Upgrade\r\n"
                          "Sec-WebSocket-Key: " + key + "\r\n"
                          "Sec-WebSocket-Version: 13\r\n\r\n";
        if (!SendAll(fd, req)) return false;

        char buf[4096];
        while (rx_buf.find("\r\n\r\n") == std::string::npos) {
            ssize_t n = recv(fd, buf, sizeof(buf), 0);
            if (n <= 0) return false;
            rx_buf.append(buf, static_cast<size_t>(n));
        }
        size_t pos = rx_buf.find("\r\n\r\n");
        std::string hdr = rx_buf.substr(0, pos);
        rx_buf.erase(0, pos + 4);
        return hdr.find("101 Switching Protocols") != std::string::npos &&
               hdr.find(ComputeWebSocketAccept(key)) != std::string::npos;
    }

    bool SendText(const std::string &text) {
        return SendAll(fd, EncodeWsClientFrame(text, WsOpcode::Text));
    }

    bool SendBinary(const std::string &bin) {
        return SendAll(fd, EncodeWsClientFrame(bin, WsOpcode::Binary));
    }

    bool RecvBinary(std::string &out) {
        char buf[4096];
        for (int tries = 0; tries < 30; ++tries) {
            WsFrame frame;
            size_t consumed = 0;
            int rc = DecodeWsFrame(rx_buf.data(), rx_buf.size(), frame, consumed);
            if (rc == 1) {
                rx_buf.erase(0, consumed);
                if (frame.opcode == WsOpcode::Binary) {
                    out = frame.payload;
                    return true;
                }
                continue;
            }
            ssize_t n = recv(fd, buf, sizeof(buf), 0);
            if (n <= 0) return false;
            rx_buf.append(buf, static_cast<size_t>(n));
        }
        return false;
    }

    bool RecvText(std::string &out) {
        char buf[4096];
        for (int tries = 0; tries < 30; ++tries) {
            WsFrame frame;
            size_t consumed = 0;
            int rc = DecodeWsFrame(rx_buf.data(), rx_buf.size(), frame, consumed);
            if (rc == 1) {
                rx_buf.erase(0, consumed);
                if (frame.opcode == WsOpcode::Text) {
                    out = frame.payload;
                    return true;
                }
                continue;
            }
            ssize_t n = recv(fd, buf, sizeof(buf), 0);
            if (n <= 0) return false;
            rx_buf.append(buf, static_cast<size_t>(n));
        }
        return false;
    }

    bool WaitForSubstring(const std::string &needle, std::string *matched = nullptr) {
        for (int i = 0; i < 15; ++i) {
            std::string msg;
            if (!RecvText(msg)) return false;
            if (msg.find(needle) != std::string::npos) {
                if (matched) *matched = msg;
                return true;
            }
        }
        return false;
    }

    void Close() {
        if (fd >= 0) {
            close(fd);
            fd = -1;
        }
    }
    ~WsClient() { Close(); }
};

pid_t SpawnFn(std::function<void()> fn) {
    pid_t pid = fork();
    if (pid == 0) {
        fn();
        _exit(0);
    }
    return pid;
}

pid_t SpawnProcess(const std::vector<std::string> &args) {
    pid_t pid = fork();
    if (pid == 0) {
        std::vector<char *> argv;
        for (const auto &a : args) argv.push_back(const_cast<char *>(a.c_str()));
        argv.push_back(nullptr);
        execv(argv[0], argv.data());
        _exit(127);
    }
    return pid;
}

void WaitPortReady(int port) {
    for (int i = 0; i < 80; ++i) {
        int fd = ConnectTcp(port);
        if (fd >= 0) {
            close(fd);
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    std::cerr << "Port " << port << " did not become ready!\n";
    std::exit(1);
}

}  // namespace

int main() {
    std::vector<pid_t> pids;
    auto cleanup = [&]() {
        for (pid_t p : pids) {
            if (p > 0) kill(p, SIGKILL);
        }
        for (pid_t p : pids) {
            if (p > 0) waitpid(p, nullptr, 0);
        }
    };

    const int kRegPort = 18080;
    const int kBrokerPort = 17070;
    const int kCfgPort = 19101;
    const int kRoom1Port = 19301;
    const int kRoom2Port = 19302;
    const int kGwPort = 18090;

    const std::string cfg_file = "/tmp/pulselive_e2e_cfg.json";
    std::remove(cfg_file.c_str());

    pids.push_back(SpawnFn([=]() {
        rpc::server::RegistryServer reg(kRegPort);
        reg.start();
    }));
    pids.push_back(SpawnFn([=]() {
        rpc::server::TopicServer broker(kBrokerPort);
        broker.start();
    }));
    WaitPortReady(kRegPort);
    WaitPortReady(kBrokerPort);

    pids.push_back(SpawnFn([=]() {
        config_center::ConfigServerNode cfg("127.0.0.1", kCfgPort, "127.0.0.1", kRegPort,
                                            "127.0.0.1", kBrokerPort, cfg_file, 1, 2);
        cfg.start();
    }));
    WaitPortReady(kCfgPort);

    pid_t room1 = SpawnProcess({"./build/room_service", std::to_string(kRoom1Port), "127.0.0.1",
                                std::to_string(kRegPort), "127.0.0.1", std::to_string(kBrokerPort), "2", "2"});
    pid_t room2 = SpawnProcess({"./build/room_service", std::to_string(kRoom2Port), "127.0.0.1",
                                std::to_string(kRegPort), "127.0.0.1", std::to_string(kBrokerPort), "2", "2"});
    pids.push_back(room1);
    pids.push_back(room2);
    WaitPortReady(kRoom1Port);
    WaitPortReady(kRoom2Port);

    setenv("PULSELIVE_ADMIN_KEY", "e2e_secret_key_2026", 1);
    pids.push_back(SpawnProcess({"./build/live_gateway", std::to_string(kGwPort), "127.0.0.1",
                                 std::to_string(kRegPort), "127.0.0.1", std::to_string(kBrokerPort),
                                 "./web", "2", "32"}));
    WaitPortReady(kGwPort);
    std::this_thread::sleep_for(std::chrono::milliseconds(600));

    // TEST 1: HTTP UI, Health & Prometheus Metrics
    std::cout << "[TEST 1] HTTP health, rooms API & PulseNet Prometheus /metrics...\n";
    std::string health = HttpGet(kGwPort, "/health");
    CHECK(health.find("200 OK") != std::string::npos);
    CHECK(health.find("PulseNet") != std::string::npos);

    std::string rooms = HttpGet(kGwPort, "/api/rooms");
    CHECK(rooms.find("1001") != std::string::npos);
    CHECK(rooms.find("1002") != std::string::npos);

    std::string metrics = HttpGet(kGwPort, "/metrics");
    CHECK(metrics.find("pulselive_net_active_connections") != std::string::npos);
    CHECK(metrics.find("pulselive_ws_online") != std::string::npos);
    std::cout << "  PASSED\n";

    // TEST 2: RFC 6455 WebSocket Handshake + Cross-Client Broadcast + Banned-Word Filter
    std::cout << "[TEST 2] WebSocket RFC 6455 handshake, fan-out broadcast & banned-word filter...\n";
    WsClient c1, c2;
    CHECK(c1.Connect(kGwPort, "1001", "Alice"));
    CHECK(c2.Connect(kGwPort, "1001", "Bob"));
    CHECK(c1.WaitForSubstring("\"type\":\"welcome\""));
    CHECK(c2.WaitForSubstring("\"type\":\"welcome\""));

    CHECK(c1.SendText("{\"type\":\"danmaku\",\"text\":\"hello pulselive 外挂\",\"color\":\"#38bdf8\"}"));
    std::string got;
    CHECK(c2.WaitForSubstring("hello pulselive ***", &got));
    CHECK(got.find("外挂") == std::string::npos);
    std::cout << "  PASSED\n";

    // TEST 3: High-Priority Gift Event
    std::cout << "[TEST 3] High-priority gift broadcast...\n";
    CHECK(c1.SendText("{\"type\":\"gift\",\"gift\":\"SuperRocket\",\"count\":2}"));
    CHECK(c2.WaitForSubstring("SuperRocket"));
    std::cout << "  PASSED\n";

    // TEST 4: PulseConfig Hot-Push Mute All
    std::cout << "[TEST 4] PulseConfig hot-push live.mute_all = true...\n";
    {
        rpc::client::RpcClient cfg_cli(true, "127.0.0.1", kRegPort);
        Json::Value rsp;
        CHECK(cfg_cli.callTyped("ConfigSet", rsp, std::string("live.mute_all"), std::string("true"), static_cast<int64_t>(-1)));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    CHECK(c1.SendText("{\"type\":\"danmaku\",\"text\":\"should be blocked\"}"));
    CHECK(c1.WaitForSubstring("MUTED"));
    {
        rpc::client::RpcClient cfg_cli(true, "127.0.0.1", kRegPort);
        Json::Value rsp;
        CHECK(cfg_cli.callTyped("ConfigSet", rsp, std::string("live.mute_all"), std::string("false"), static_cast<int64_t>(-1)));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(250));
    std::cout << "  PASSED\n";

    // TEST 5: RoomService Crash Failover via PulseRPC
    std::cout << "[TEST 5] RoomService crash failover (kill node 1, verify automatic reroute)...\n";
    kill(room1, SIGKILL);
    waitpid(room1, nullptr, 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(250));

    CHECK(c1.SendText("{\"type\":\"danmaku\",\"text\":\"after_failover_ok\"}"));
    CHECK(c2.WaitForSubstring("after_failover_ok"));
    std::cout << "  PASSED\n";

    // TEST 6: Server-Side Single-Uplink Binary Media Relay + Late-Joiner Init Segment Cache
    std::cout << "[TEST 6] Server-side single-uplink binary media relay + late-joiner init cache...\n";
    WsClient bad_admin;
    CHECK(bad_admin.Connect(kGwPort, "1001", "Intruder", "&role=admin&key=pulsenet2026"));
    CHECK(bad_admin.WaitForSubstring("\"is_admin\":false"));
    bad_admin.Close();

    WsClient admin;
    CHECK(admin.Connect(kGwPort, "1001", "Anchor", "&role=admin&key=e2e_secret_key_2026"));
    CHECK(admin.WaitForSubstring("\"is_admin\":true"));
    CHECK(admin.SendText("{\"type\":\"stream_start\",\"mime\":\"video/webm; codecs=\\\"vp8,opus\\\"\"}"));
    CHECK(c2.WaitForSubstring("stream_started"));

    const std::string init_chunk = "EBML_INIT_HEADER_BYTES_0123456789";
    const std::string live_chunk = "LIVE_MEDIA_FRAME_BYTES_9876543210";
    CHECK(admin.SendBinary(init_chunk));
    std::string got_bin;
    CHECK(c2.RecvBinary(got_bin) && got_bin == init_chunk);

    // Late joiner should automatically receive cached init_segment!
    WsClient late_viewer;
    CHECK(late_viewer.Connect(kGwPort, "1001", "LateViewer"));
    std::string late_init;
    CHECK(late_viewer.RecvBinary(late_init) && late_init == init_chunk);

    CHECK(admin.SendBinary(live_chunk));
    std::string late_live;
    CHECK(late_viewer.RecvBinary(late_live) && late_live == live_chunk);
    late_viewer.Close();
    admin.Close();
    std::cout << "  PASSED\n";

    // TEST 7: Security & Protocol Hardening Regressions (JSON injection, UTF-8 truncation, RFC 6455 masking, HTTP header cap)
    std::cout << "[TEST 7] Security & RFC 6455 hardening regressions...\n";
    // 7a. Invalid room_id with JSON injection chars must be rejected with 400
    {
        WsClient evil;
        CHECK(!evil.Connect(kGwPort, "1001%22%2C%22hack%22%3A1", "Evil"));
    }
    // 7b. >240B Chinese UTF-8 danmaku must truncate cleanly on UTF-8 boundary (never corrupt UTF-8)
    {
        std::string long_zh = "zh_utf8_";
        for (int i = 0; i < 100; ++i) long_zh += "弹幕";  // >600 bytes UTF-8
        CHECK(c1.SendText("{\"type\":\"danmaku\",\"text\":\"" + long_zh + "\"}"));
        std::string got_zh;
        CHECK(c2.WaitForSubstring("zh_utf8_", &got_zh));
        Json::Value parsed;
        CHECK(rpc::JsonUtil::unserialize(got_zh, parsed));
        // Verify truncated text is strictly valid UTF-8 and <= 240 bytes
        std::string extracted;
        if (parsed["type"].asString() == "danmaku_batch" && parsed["items"].isArray() && !parsed["items"].empty()) {
            extracted = parsed["items"][0]["text"].asString();
        } else {
            extracted = parsed["text"].asString();
        }
        CHECK(extracted.size() <= 240 && extracted.size() >= 234);
        CHECK(TruncateUtf8Safe(extracted, 240) == extracted);
    }
    // 7c. Oversized HTTP header (>32KB with CRLFCRLF) must return 400 Bad Request
    {
        int fd = ConnectTcp(kGwPort);
        CHECK(fd >= 0);
        std::string big_req = "GET /health HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Pad: " +
                              std::string(34000, 'A') + "\r\n\r\n";
        SendAll(fd, big_req);
        char buf[1024];
        ssize_t n = recv(fd, buf, sizeof(buf) - 1, 0);
        CHECK(n > 0);
        buf[n] = '\0';
        CHECK(std::string(buf).find("400 Bad Request") != std::string::npos);
        close(fd);
    }
    // 7d. Unmasked client WebSocket frame must be rejected by server (RFC 6455 §5.1)
    {
        WsClient unmasked_cli;
        CHECK(unmasked_cli.Connect(kGwPort, "1001", "Unmasked"));
        CHECK(unmasked_cli.WaitForSubstring("\"type\":\"welcome\""));
        std::string bad_frame = EncodeWsServerFrame("{\"type\":\"ping\"}", WsOpcode::Text);
        SendAll(unmasked_cli.fd, bad_frame);
        // Server must close connection instead of replying with pong
        CHECK(!unmasked_cli.WaitForSubstring("\"type\":\"pong\""));
    }
    std::cout << "  PASSED\n";

    c1.Close();
    c2.Close();
    cleanup();
    std::cout << "=== ALL PULSE-LIVE E2E TESTS PASSED ===\n";
    return 0;
}
