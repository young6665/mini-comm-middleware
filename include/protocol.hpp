#pragma once

#include <arpa/inet.h>
#include <cstdint>
#include <cstring>
#include <optional>
#include <string>
#include <string_view>

namespace svc {

constexpr std::uint32_t kMaxFrameSize = 1024 * 1024;  // 单帧上限 1MB

enum class RequestType {
    kReport,
    kQuery
};

struct DeviceRequest {
    RequestType type = RequestType::kReport;
    int device_id = 0;
    double temp = 0.0;
};

inline std::string pack_frame(std::string_view payload) {
    std::uint32_t net_len = htonl(static_cast<std::uint32_t>(payload.size()));
    std::string frame(sizeof(net_len) + payload.size(), '\0');
    std::memcpy(frame.data(), &net_len, sizeof(net_len));
    std::memcpy(frame.data() + sizeof(net_len), payload.data(), payload.size());
    return frame;
}

inline std::optional<DeviceRequest> parse_device_request(std::string_view payload) {
    // 兼容 "device_id" 或 "dev_id"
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

        if (payload.find("\"QUERY\"") != std::string_view::npos) {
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