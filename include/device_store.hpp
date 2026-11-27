#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <vector>

namespace svc {

struct TelemetryRecord {
    int device_id = 0;
    double temp = 0.0;
    std::int64_t timestamp_ms = 0;
};

class DeviceStore {
public:
    explicit DeviceStore(std::size_t max_per_device = 100) noexcept
        : max_per_device_(max_per_device > 0 ? max_per_device : 100) {}

    // 写入一条设备遥测数据（独占写锁），超出单设备上限时自动淘汰最旧记录
    bool add_record(int device_id, double temp) {
        if (device_id <= 0) {
            return false;
        }
        auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
                       std::chrono::system_clock::now().time_since_epoch())
                       .count();

        std::unique_lock lock(mtx_);
        auto& dq = records_[device_id];
        if (dq.size() >= max_per_device_) {
            dq.pop_front();
        }
        dq.push_back(TelemetryRecord{device_id, temp, now});
        return true;
    }

    // 查询指定设备的历史记录（共享读锁，支持多线程并发查询）
    std::vector<TelemetryRecord> query_by_device(int device_id) const {
        std::shared_lock lock(mtx_);
        auto it = records_.find(device_id);
        if (it == records_.end()) {
            return {};
        }
        return {it->second.begin(), it->second.end()};
    }

    std::size_t total_records() const {
        std::shared_lock lock(mtx_);
        std::size_t sum = 0;
        for (const auto& [id, dq] : records_) {
            sum += dq.size();
        }
        return sum;
    }

private:
    std::size_t max_per_device_;
    mutable std::shared_mutex mtx_;
    std::unordered_map<int, std::deque<TelemetryRecord>> records_;
};

}  // namespace svc