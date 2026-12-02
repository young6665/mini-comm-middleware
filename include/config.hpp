#pragma once

#include <cstddef>
#include <cstdint>
#include <fstream>
#include <string>
#include <string_view>

namespace svc {

struct ServerConfig {
    std::uint16_t port = 8080;
    std::size_t worker_threads = 4;
    std::size_t max_records_per_device = 100;

    // 阶段 4 新增遥测配置
    std::string node_id = "node_local";
    std::uint32_t metrics_interval_ms = 500;
    double cpu_warn_threshold = 80.0;
    double mem_warn_threshold = 85.0;
};
inline std::string trim(std::string_view sv) {
    const auto first = sv.find_first_not_of(" \t\r\n");
    if (first == std::string_view::npos) {
        return {};
    }
    const auto last = sv.find_last_not_of(" \t\r\n");
    return std::string(sv.substr(first, last - first + 1));
}

inline bool load_config(const std::string& filepath, ServerConfig& cfg) {
    std::ifstream ifs(filepath);
    if (!ifs.is_open()) {
        return false;
    }

    std::string line;
    while (std::getline(ifs, line)) {
        std::string cleaned = trim(line);
        if (cleaned.empty() || cleaned[0] == '#') {
            continue;
        }
        auto eq_pos = cleaned.find('=');
        if (eq_pos == std::string::npos) {
            continue;
        }
        std::string key = trim(std::string_view(cleaned).substr(0, eq_pos));
        std::string val = trim(std::string_view(cleaned).substr(eq_pos + 1));

        try {
            if (key == "port") {
                cfg.port = static_cast<std::uint16_t>(std::stoul(val));
            } else if (key == "worker_threads") {
                cfg.worker_threads = std::stoull(val);
            } else if (key == "max_records_per_device") {
                cfg.max_records_per_device = std::stoull(val);
            }
        } catch (...) {
            return false;
        }
    }
    return cfg.port > 0 && cfg.worker_threads > 0 && cfg.max_records_per_device > 0;
}

}  // namespace svc