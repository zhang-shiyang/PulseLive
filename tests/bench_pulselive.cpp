#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include <json/json.h>

#include "ws_http.hpp"

using namespace pulselive;

namespace {

int64_t NowMs() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
               std::chrono::system_clock::now().time_since_epoch())
        .count();
}

int ConnectWs(const std::string &ip, int port, const std::string &room, const std::string &user,
              std::string &rx_buf) {
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;
    struct timeval tv {2, 0};
    setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(static_cast<uint16_t>(port));
    inet_pton(AF_INET, ip.c_str(), &addr.sin_addr);
    if (connect(fd, reinterpret_cast<sockaddr *>(&addr), sizeof(addr)) != 0) {
        close(fd);
        return -1;
    }

    std::string req = "GET /ws?room=" + room + "&user=" + user +
                      " HTTP/1.1\r\nHost: 127.0.0.1\r\nUpgrade: websocket\r\n"
                      "Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n"
                      "Sec-WebSocket-Version: 13\r\n\r\n";
    if (send(fd, req.data(), req.size(), MSG_NOSIGNAL) <= 0) {
        close(fd);
        return -1;
    }
    char buf[4096];
    while (rx_buf.find("\r\n\r\n") == std::string::npos) {
        ssize_t n = recv(fd, buf, sizeof(buf), 0);
        if (n <= 0) {
            close(fd);
            return -1;
        }
        rx_buf.append(buf, static_cast<size_t>(n));
    }
    size_t pos = rx_buf.find("\r\n\r\n");
    if (rx_buf.substr(0, pos).find("101 Switching Protocols") == std::string::npos) {
        close(fd);
        return -1;
    }
    rx_buf.erase(0, pos + 4);
    return fd;
}

}  // namespace

// Usage: ./bench_pulselive [port=8090] [viewers=64] [messages=100] [room=1001]
int main(int argc, char *argv[]) {
    int port = (argc > 1) ? std::atoi(argv[1]) : 8090;
    int viewers = (argc > 2) ? std::atoi(argv[2]) : 64;
    int messages = (argc > 3) ? std::atoi(argv[3]) : 100;
    std::string room = (argc > 4) ? argv[4] : "1001";

    std::atomic<int> ready_count{0};
    std::atomic<bool> stop_flag{false};
    std::atomic<uint64_t> total_received{0};
    std::atomic<uint64_t> total_frames{0};
    std::mutex lat_mu;
    std::vector<double> latencies_ms;

    std::vector<std::thread> threads;
    threads.reserve(static_cast<size_t>(viewers));

    for (int i = 0; i < viewers; ++i) {
        threads.emplace_back([&, i]() {
            std::string rx;
            int fd = ConnectWs("127.0.0.1", port, room, "bench_" + std::to_string(i), rx);
            if (fd < 0) return;
            ready_count.fetch_add(1);

            char buf[8192];
            std::vector<double> local_lats;
            local_lats.reserve(static_cast<size_t>(messages));
            int got_danmaku = 0;

            while (!stop_flag.load() && got_danmaku < messages) {
                WsFrame frame;
                size_t consumed = 0;
                int rc = DecodeWsFrame(rx.data(), rx.size(), frame, consumed);
                if (rc == 1) {
                    rx.erase(0, consumed);
                    if (frame.opcode == WsOpcode::Text) {
                        bool is_batch = (frame.payload.find("\"type\":\"danmaku_batch\"") != std::string::npos);
                        bool is_single = (!is_batch && frame.payload.find("\"type\":\"danmaku\"") != std::string::npos);
                        if (is_batch || is_single) {
                            total_frames.fetch_add(1, std::memory_order_relaxed);
                            int64_t now = NowMs();
                            size_t pos = 0;
                            int count_in_frame = 0;
                            while ((pos = frame.payload.find("\"client_ts\":", pos)) != std::string::npos) {
                                int64_t ts = std::atoll(frame.payload.c_str() + pos + 12);
                                int64_t diff = now - ts;
                                if (diff >= 0 && diff < 10000) {
                                    local_lats.push_back(static_cast<double>(diff));
                                }
                                count_in_frame++;
                                pos += 12;
                            }
                            if (count_in_frame == 0) count_in_frame = 1;
                            got_danmaku += count_in_frame;
                            total_received.fetch_add(static_cast<uint64_t>(count_in_frame), std::memory_order_relaxed);
                        }
                    }
                    continue;
                }
                ssize_t n = recv(fd, buf, sizeof(buf), 0);
                if (n <= 0) break;
                rx.append(buf, static_cast<size_t>(n));
            }

            {
                std::lock_guard<std::mutex> lk(lat_mu);
                latencies_ms.insert(latencies_ms.end(), local_lats.begin(), local_lats.end());
            }
            close(fd);
        });
    }

    for (int i = 0; i < 100 && ready_count.load() < viewers; ++i) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    int connected = ready_count.load();
    std::cout << "Connected WS viewers: " << connected << "/" << viewers << "\n";

    std::string sender_rx;
    int sender_fd = ConnectWs("127.0.0.1", port, room, "bench_sender", sender_rx);
    if (sender_fd < 0) {
        std::cerr << "Failed to connect sender!\n";
        stop_flag.store(true);
        for (auto &t : threads) t.join();
        return 1;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(150));

    auto t0 = std::chrono::steady_clock::now();
    for (int m = 0; m < messages; ++m) {
        std::string payload = "{\"type\":\"danmaku\",\"text\":\"bench #" + std::to_string(m) +
                              "\",\"color\":\"#38bdf8\",\"client_ts\":" + std::to_string(NowMs()) + "}";
        std::string frame = EncodeWsClientFrame(payload, WsOpcode::Text, static_cast<uint32_t>(m + 1));
        send(sender_fd, frame.data(), frame.size(), MSG_NOSIGNAL);
    }

    uint64_t target = static_cast<uint64_t>(connected) * static_cast<uint64_t>(messages);
    for (int w = 0; w < 60 && total_received.load() < target; ++w) {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    auto t1 = std::chrono::steady_clock::now();
    double sec = std::chrono::duration<double>(t1 - t0).count();

    stop_flag.store(true);
    close(sender_fd);
    for (auto &t : threads) t.join();

    std::sort(latencies_ms.begin(), latencies_ms.end());
    double p50 = latencies_ms.empty() ? 0.0 : latencies_ms[latencies_ms.size() / 2];
    double p99 = latencies_ms.empty() ? 0.0 : latencies_ms[(latencies_ms.size() * 99) / 100];

    uint64_t delivered = total_received.load();
    uint64_t frames = total_frames.load();
    double saved_pct = delivered > 0 ? (100.0 * static_cast<double>(delivered - frames) / static_cast<double>(delivered)) : 0.0;

    std::cout << "=== PulseLive WebSocket Batch Fan-Out Benchmark ===\n"
              << "  Viewers          : " << connected << "\n"
              << "  Burst Messages   : " << messages << "\n"
              << "  Fan-Out Delivered: " << delivered << " / " << target << "\n"
              << "  WS Frames Sent   : " << frames << " (Syscall Reduction: " << saved_pct << "%)\n"
              << "  Elapsed          : " << sec << " s\n"
              << "  Fan-Out Rate     : " << static_cast<uint64_t>(delivered / std::max(0.001, sec))
              << " msg/s\n"
              << "  E2E Latency P50  : " << p50 << " ms\n"
              << "  E2E Latency P99  : " << p99 << " ms\n";
    return 0;
}
