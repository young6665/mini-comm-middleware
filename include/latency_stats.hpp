#pragma once
#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <vector>
#include <mutex>

namespace comm {

struct LatencyReport {
    std::size_t count = 0;       // 当前窗口内样本数
    std::uint64_t total_count = 0; // 历史累计样本数
    double p50_us = 0.0;
    double p95_us = 0.0;
    double p99_us = 0.0;
    double max_us = 0.0;
};

class LatencyStats {
public:
    explicit LatencyStats(std::size_t max_samples = 10000) : max_samples_(max_samples > 0 ? max_samples : 10000) {
        ring_.reserve(max_samples_);
    };

    void record_ns(std::uint64_t latency_ns){
        std::lock_guard<std::mutex> lock(mtx_);
        if (ring_.size() < max_samples_) {
            ring_.push_back(latency_ns);
        } else {
            ring_[write_idx_] = latency_ns;
        }
        write_idx_ = (write_idx_ + 1) % max_samples_;
        ++total_count_;
    };

    LatencyReport report() const {
        std::vector<std::uint64_t> snapshot;
        std::uint64_t total = 0;
        {
            std::lock_guard<std::mutex> lock(mtx_);
            snapshot = ring_;
            total = total_count_;
        }
        LatencyReport rep;
        rep.count = snapshot.size();
        rep.total_count = total;
        if (snapshot.empty()) {
            return rep;
        }

        std::sort(snapshot.begin(),snapshot.end());

        auto percentile_us = [&](double p) -> double {
            std::size_t rank = static_cast<std::size_t>(std::ceil(p * static_cast<double>(snapshot.size())));
            std::size_t idx = (rank > 0) ? (rank - 1) : 0;
            if (idx >= snapshot.size()) {
                idx = snapshot.size() - 1;
            }
            return static_cast<double>(snapshot[idx]) / 1000.0;
        };

        rep.p50_us = percentile_us(0.50);
        rep.p95_us = percentile_us(0.95);
        rep.p99_us = percentile_us(0.99);
        rep.max_us = static_cast<double>(snapshot.back()) / 1000.0;
        return rep;
        
    };
    void reset(){
        std::lock_guard<std::mutex> lock(mtx_);
        ring_.clear();
        write_idx_ = 0;
        total_count_ = 0;
    };

private:
    std::size_t max_samples_;
    mutable std::mutex mtx_;
    std::vector<std::uint64_t> ring_; // 环形覆盖缓冲区
    std::size_t write_idx_ = 0;
    std::uint64_t total_count_ = 0;
};

} // namespace comm