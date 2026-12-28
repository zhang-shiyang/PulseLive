#pragma once

#include <algorithm>
#include <cctype>
#include <cstdint>
#include <sstream>
#include <string>
#include <unordered_map>

#include "sha1_base64.hpp"

namespace pulselive {

struct HttpRequest {
    std::string method;
    std::string target;
    std::string path;
    std::string query;
    std::unordered_map<std::string, std::string> headers;  // lower-cased keys
    std::string body;

    std::string Header(const std::string &key) const {
        std::string lk = key;
        std::transform(lk.begin(), lk.end(), lk.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        auto it = headers.find(lk);
        return (it == headers.end()) ? std::string() : it->second;
    }

    std::string QueryParam(const std::string &key) const {
        size_t pos = 0;
        while (pos < query.size()) {
            size_t amp = query.find('&', pos);
            std::string pair = (amp == std::string::npos) ? query.substr(pos) : query.substr(pos, amp - pos);
            size_t eq = pair.find('=');
            if (eq != std::string::npos && pair.substr(0, eq) == key) {
                return UrlDecode(pair.substr(eq + 1));
            }
            if (amp == std::string::npos) break;
            pos = amp + 1;
        }
        return "";
    }

    static std::string UrlDecode(const std::string &src) {
        std::string out;
        out.reserve(src.size());
        for (size_t i = 0; i < src.size(); ++i) {
            if (src[i] == '%' && i + 2 < src.size()) {
                auto hex = [](char c) -> int {
                    if (c >= '0' && c <= '9') return c - '0';
                    if (c >= 'a' && c <= 'f') return c - 'a' + 10;
                    if (c >= 'A' && c <= 'F') return c - 'A' + 10;
                    return -1;
                };
                int hi = hex(src[i + 1]);
                int lo = hex(src[i + 2]);
                if (hi >= 0 && lo >= 0) {
                    out.push_back(static_cast<char>((hi << 4) | lo));
                    i += 2;
                    continue;
                }
            } else if (src[i] == '+') {
                out.push_back(' ');
                continue;
            }
            out.push_back(src[i]);
        }
        return out;
    }
};

// Validate room_id against strict safe charset [a-zA-Z0-9_-]{1,32} to prevent JSON injection
inline bool IsValidRoomId(const std::string &room_id) {
    if (room_id.empty() || room_id.size() > 32) return false;
    for (unsigned char c : room_id) {
        if (!std::isalnum(c) && c != '_' && c != '-') return false;
    }
    return true;
}

// Validate CSS hex color (#RRGGBB)
inline bool IsValidHexColor(const std::string &color) {
    if (color.size() != 7 || color[0] != '#') return false;
    for (size_t i = 1; i < 7; ++i) {
        if (!std::isxdigit(static_cast<unsigned char>(color[i]))) return false;
    }
    return true;
}

// Constant-time string equality check (avoids timing side-channel on admin keys)
inline bool ConstantTimeEquals(const std::string &a, const std::string &b) {
    if (a.size() != b.size()) return false;
    unsigned char diff = 0;
    for (size_t i = 0; i < a.size(); ++i) {
        diff |= static_cast<unsigned char>(a[i]) ^ static_cast<unsigned char>(b[i]);
    }
    return diff == 0;
}

// UTF-8 safe truncation & sanitization: never splits multi-byte codepoints and drops invalid UTF-8
// bytes so WebSocket Text frames never trigger browser 1007 Invalid UTF-8 disconnects (RFC 6455 §8.1).
inline std::string TruncateUtf8Safe(const std::string &s, size_t max_bytes) {
    std::string out;
    out.reserve(std::min(s.size(), max_bytes));
    size_t i = 0;
    const size_t n = s.size();
    while (i < n && out.size() < max_bytes) {
        unsigned char c = static_cast<unsigned char>(s[i]);
        size_t char_len = 0;
        if (c <= 0x7F) {
            char_len = 1;
        } else if ((c & 0xE0) == 0xC0 && c >= 0xC2) {
            char_len = 2;
        } else if ((c & 0xF0) == 0xE0) {
            char_len = 3;
        } else if ((c & 0xF8) == 0xF0 && c <= 0xF4) {
            char_len = 4;
        } else {
            ++i;
            continue;
        }
        if (i + char_len > n) break;
        bool valid = true;
        for (size_t j = 1; j < char_len; ++j) {
            if ((static_cast<unsigned char>(s[i + j]) & 0xC0) != 0x80) {
                valid = false;
                break;
            }
        }
        if (valid && char_len == 3) {
            unsigned char b1 = static_cast<unsigned char>(s[i + 1]);
            // Reject overlong 3-byte sequences and UTF-16 surrogates (U+D800..U+DFFF)
            if ((c == 0xE0 && b1 < 0xA0) || (c == 0xED && b1 >= 0xA0)) valid = false;
        } else if (valid && char_len == 4) {
            unsigned char b1 = static_cast<unsigned char>(s[i + 1]);
            // Reject overlong 4-byte sequences and codepoints > U+10FFFF
            if ((c == 0xF0 && b1 < 0x90) || (c == 0xF4 && b1 >= 0x90)) valid = false;
        }
        if (!valid) {
            ++i;
            continue;
        }
        if (out.size() + char_len > max_bytes) break;
        out.append(s, i, char_len);
        i += char_len;
    }
    return out;
}

// Returns: 1 = parsed (consumed bytes set), 0 = need more data, -1 = invalid HTTP request
inline int ParseHttpRequest(const char *data, size_t len, HttpRequest &req, size_t &consumed) {
    const char *end_hdr = nullptr;
    for (size_t i = 0; i + 3 < len; ++i) {
        if (data[i] == '\r' && data[i + 1] == '\n' && data[i + 2] == '\r' && data[i + 3] == '\n') {
            end_hdr = data + i;
            break;
        }
    }
    if (!end_hdr) {
        return (len > 32768) ? -1 : 0;
    }

    size_t hdr_len = static_cast<size_t>(end_hdr - data);
    if (hdr_len > 32768) {
        return -1;
    }
    std::string header_block(data, hdr_len);
    std::istringstream iss(header_block);
    std::string req_line;
    if (!std::getline(iss, req_line)) return -1;
    if (!req_line.empty() && req_line.back() == '\r') req_line.pop_back();

    std::istringstream rl(req_line);
    std::string version;
    if (!(rl >> req.method >> req.target >> version)) return -1;

    size_t qpos = req.target.find('?');
    if (qpos == std::string::npos) {
        req.path = req.target;
        req.query.clear();
    } else {
        req.path = req.target.substr(0, qpos);
        req.query = req.target.substr(qpos + 1);
    }

    req.headers.clear();
    std::string line;
    while (std::getline(iss, line)) {
        if (!line.empty() && line.back() == '\r') line.pop_back();
        size_t colon = line.find(':');
        if (colon == std::string::npos) continue;
        std::string k = line.substr(0, colon);
        std::string v = line.substr(colon + 1);
        std::transform(k.begin(), k.end(), k.begin(),
                       [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
        size_t first = v.find_first_not_of(" \t");
        v = (first == std::string::npos) ? "" : v.substr(first);
        req.headers[k] = v;
    }

    size_t content_len = 0;
    std::string cl = req.Header("content-length");
    if (!cl.empty()) {
        try {
            content_len = std::stoul(cl);
        } catch (...) {
            return -1;
        }
        if (content_len > 2 * 1024 * 1024) return -1;
    }

    size_t total = hdr_len + 4 + content_len;
    if (len < total) return 0;

    req.body.assign(data + hdr_len + 4, content_len);
    consumed = total;
    return 1;
}

inline std::string BuildHttpResponse(int status_code, const std::string &status_text,
                                     const std::string &content_type, const std::string &body,
                                     bool keep_alive = false) {
    std::ostringstream oss;
    oss << "HTTP/1.1 " << status_code << " " << status_text << "\r\n"
        << "Content-Type: " << content_type << "\r\n"
        << "Content-Length: " << body.size() << "\r\n"
        << "Access-Control-Allow-Origin: *\r\n"
        << "Cache-Control: no-cache\r\n"
        << "Connection: " << (keep_alive ? "keep-alive" : "close") << "\r\n\r\n"
        << body;
    return oss.str();
}

inline std::string BuildWsHandshakeResponse(const std::string &sec_ws_key) {
    std::string accept = ComputeWebSocketAccept(sec_ws_key);
    std::ostringstream oss;
    oss << "HTTP/1.1 101 Switching Protocols\r\n"
        << "Upgrade: websocket\r\n"
        << "Connection: Upgrade\r\n"
        << "Sec-WebSocket-Accept: " << accept << "\r\n\r\n";
    return oss.str();
}

// --- RFC 6455 WebSocket Frame Codec ---
enum class WsOpcode : uint8_t {
    Continuation = 0x0,
    Text = 0x1,
    Binary = 0x2,
    Close = 0x8,
    Ping = 0x9,
    Pong = 0xA
};

struct WsFrame {
    bool fin = true;
    WsOpcode opcode = WsOpcode::Text;
    std::string payload;
};

// Server -> Client frame (unmasked per RFC 6455)
inline std::string EncodeWsServerFrame(const std::string &payload, WsOpcode op = WsOpcode::Text) {
    std::string frame;
    frame.reserve(payload.size() + 10);
    frame.push_back(static_cast<char>(0x80 | static_cast<uint8_t>(op)));
    size_t len = payload.size();
    if (len < 126) {
        frame.push_back(static_cast<char>(len));
    } else if (len <= 65535) {
        frame.push_back(static_cast<char>(126));
        frame.push_back(static_cast<char>((len >> 8) & 0xFF));
        frame.push_back(static_cast<char>(len & 0xFF));
    } else {
        frame.push_back(static_cast<char>(127));
        for (int i = 7; i >= 0; --i) {
            frame.push_back(static_cast<char>((static_cast<uint64_t>(len) >> (i * 8)) & 0xFF));
        }
    }
    frame.append(payload);
    return frame;
}

// Client -> Server frame (masked per RFC 6455, used by tests & benchmark)
inline std::string EncodeWsClientFrame(const std::string &payload, WsOpcode op = WsOpcode::Text,
                                       uint32_t mask_seed = 0x5A3C96A5) {
    std::string frame;
    frame.reserve(payload.size() + 14);
    frame.push_back(static_cast<char>(0x80 | static_cast<uint8_t>(op)));
    size_t len = payload.size();
    if (len < 126) {
        frame.push_back(static_cast<char>(0x80 | len));
    } else if (len <= 65535) {
        frame.push_back(static_cast<char>(0x80 | 126));
        frame.push_back(static_cast<char>((len >> 8) & 0xFF));
        frame.push_back(static_cast<char>(len & 0xFF));
    } else {
        frame.push_back(static_cast<char>(0x80 | 127));
        for (int i = 7; i >= 0; --i) {
            frame.push_back(static_cast<char>((static_cast<uint64_t>(len) >> (i * 8)) & 0xFF));
        }
    }
    uint8_t mask[4] = {
        static_cast<uint8_t>((mask_seed >> 24) & 0xFF),
        static_cast<uint8_t>((mask_seed >> 16) & 0xFF),
        static_cast<uint8_t>((mask_seed >> 8) & 0xFF),
        static_cast<uint8_t>(mask_seed & 0xFF),
    };
    frame.append(reinterpret_cast<const char *>(mask), 4);
    for (size_t i = 0; i < len; ++i) {
        frame.push_back(static_cast<char>(static_cast<uint8_t>(payload[i]) ^ mask[i & 3]));
    }
    return frame;
}

// Returns: 1 = decoded frame, 0 = need more bytes, -1 = protocol error / frame too large
inline int DecodeWsFrame(const char *data, size_t len, WsFrame &out, size_t &consumed,
                         bool require_masked = false) {
    if (len < 2) return 0;
    const uint8_t b0 = static_cast<uint8_t>(data[0]);
    const uint8_t b1 = static_cast<uint8_t>(data[1]);
    out.fin = (b0 & 0x80) != 0;
    out.opcode = static_cast<WsOpcode>(b0 & 0x0F);
    bool masked = (b1 & 0x80) != 0;
    uint64_t payload_len = b1 & 0x7F;
    size_t pos = 2;

    // RFC 6455 §5.1: Client-to-server frames MUST be masked
    if (require_masked && !masked) return -1;

    // Reject unreassembled fragmented frames cleanly
    if (!out.fin || out.opcode == WsOpcode::Continuation) return -1;

    // RFC 6455 §5.5: Control frames (opcode >= 0x8) MUST NOT have payload > 125 bytes
    bool is_control = (static_cast<uint8_t>(out.opcode) & 0x08) != 0;
    if (is_control && payload_len > 125) return -1;

    if (payload_len == 126) {
        if (len < pos + 2) return 0;
        payload_len = (static_cast<uint64_t>(static_cast<uint8_t>(data[pos])) << 8) |
                      static_cast<uint64_t>(static_cast<uint8_t>(data[pos + 1]));
        pos += 2;
    } else if (payload_len == 127) {
        if (len < pos + 8) return 0;
        payload_len = 0;
        for (int i = 0; i < 8; ++i) {
            payload_len = (payload_len << 8) | static_cast<uint8_t>(data[pos + i]);
        }
        pos += 8;
    }

    if (payload_len > 1024 * 1024) return -1;  // 1MB cap

    uint8_t mask[4] = {0, 0, 0, 0};
    if (masked) {
        if (len < pos + 4) return 0;
        for (int i = 0; i < 4; ++i) mask[i] = static_cast<uint8_t>(data[pos + i]);
        pos += 4;
    }

    if (len < pos + payload_len) return 0;

    out.payload.resize(static_cast<size_t>(payload_len));
    if (masked) {
        for (size_t i = 0; i < payload_len; ++i) {
            out.payload[i] = static_cast<char>(static_cast<uint8_t>(data[pos + i]) ^ mask[i & 3]);
        }
    } else if (payload_len > 0) {
        std::copy(data + pos, data + pos + payload_len, out.payload.begin());
    }

    consumed = pos + static_cast<size_t>(payload_len);
    return 1;
}

}  // namespace pulselive
