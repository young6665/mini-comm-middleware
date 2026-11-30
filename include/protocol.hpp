#pragma once

#include <arpa/inet.h>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <optional>
#include <string>
#include <string_view>

namespace svc {

constexpr std::uint32_t kMaxFrameSize = 1024 * 1024;  // 单帧上限 1MB

enum class RequestType {
    kReport,
    kQuery,
    kSub,
    kUnsub,
    kPub
};

struct DeviceRequest {
    RequestType type = RequestType::kReport;
    int device_id = 0;
    double temp = 0.0;

    // Pub/Sub 扩展字段
    std::string topic;
    std::string data;
    std::uint64_t ts_ns = 0;
};

// 单调递增时钟（纳秒），专用于同机端到端延迟统计，不受系统校时影响
inline std::uint64_t steady_now_ns() {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
}

inline std::string pack_frame(std::string_view payload) {
    std::uint32_t net_len = htonl(static_cast<std::uint32_t>(payload.size()));
    std::string frame(sizeof(net_len) + payload.size(), '\0');
    std::memcpy(frame.data(), &net_len, sizeof(net_len));
    std::memcpy(frame.data() + sizeof(net_len), payload.data(), payload.size());
    return frame;
}

// 轻量提取 JSON 字符串字段：例如 "topic":"sys/metrics"
inline std::optional<std::string> extract_json_string(std::string_view payload,
                                                      std::string_view key) {
    std::string pattern = "\"" + std::string(key) + "\"";
    auto pos = payload.find(pattern);
    if (pos == std::string_view::npos) {
        return std::nullopt;
    }
    auto colon = payload.find(':', pos + pattern.size());
    if (colon == std::string_view::npos) {
        return std::nullopt;
    }
    auto first_quote = payload.find('"', colon + 1);
    if (first_quote == std::string_view::npos) {
        return std::nullopt;
    }
    auto second_quote = payload.find('"', first_quote + 1);
    if (second_quote == std::string_view::npos) {
        return std::nullopt;
    }
    return std::string(payload.substr(first_quote + 1, second_quote - first_quote - 1));
}

// 轻量提取 JSON 无符号整数字段：例如 "ts_ns":123456789
inline std::optional<std::uint64_t> extract_json_u64(std::string_view payload,
                                                     std::string_view key) {
    std::string pattern = "\"" + std::string(key) + "\"";
    auto pos = payload.find(pattern);
    if (pos == std::string_view::npos) {
        return std::nullopt;
    }
    auto colon = payload.find(':', pos + pattern.size());
    if (colon == std::string_view::npos) {
        return std::nullopt;
    }
    try {
        return std::stoull(std::string(payload.substr(colon + 1)));
    } catch (...) {
        return std::nullopt;
    }
}

inline std::optional<DeviceRequest> parse_device_request(std::string_view payload) {
    // 1. 优先路由 Pub/Sub 指令（SUB / UNSUB / PUB）
    auto cmd = extract_json_string(payload, "cmd");
    if (cmd.has_value()) {
        if (*cmd == "SUB" || *cmd == "UNSUB" || *cmd == "PUB") {
            auto topic = extract_json_string(payload, "topic");
            if (!topic.has_value() || topic->empty()) {
                return std::nullopt;
            }
            DeviceRequest req;
            req.topic = std::move(*topic);
            if (*cmd == "SUB") {
                req.type = RequestType::kSub;
            } else if (*cmd == "UNSUB") {
                req.type = RequestType::kUnsub;
            } else {
                req.type = RequestType::kPub;
                req.ts_ns = extract_json_u64(payload, "ts_ns").value_or(0);
                req.data = extract_json_string(payload, "data").value_or("");
            }
            return req;
        }
    }

    // 2. 兼容原有的 REPORT / QUERY 设备遥测报文
    auto id_pos = payload.find("\"device_id\"");
    if (id_pos == std::string_view::npos) {
        id_pos = payload.find("\"dev_id\"");
    }
    if (id_pos == std::string_view::npos) {
        return std::nullopt;
    }
    auto colon = payload.find(':', id_pos);
    if (colon == std::string_view::npos) {
        return std::nullopt;
    }

    try {
        DeviceRequest req;
        req.device_id = std::stoi(std::string(payload.substr(colon + 1)));

        if (cmd.has_value() && *cmd == "QUERY") {
            req.type = RequestType::kQuery;
            return req;
        }

        req.type = RequestType::kReport;
        auto temp_pos = payload.find("\"temp\"");
        if (temp_pos != std::string_view::npos) {
            auto t_colon = payload.find(':', temp_pos);
            if (t_colon != std::string_view::npos) {
                req.temp = std::stod(std::string(payload.substr(t_colon + 1)));
            }
        }
        return req;
    } catch (...) {
        return std::nullopt;
    }
}

}  // namespace svc