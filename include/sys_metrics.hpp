#pragma once

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <fstream>
#include <numeric>
#include <sstream>
#include <string>
#include <vector>

namespace comm {

enum class MetricStatus : std::uint8_t {
    kInit = 0,   // 首次采样初始化（尚未形成差值）
    kOk,         // 正常
    kWarn,       // 超过告警阈值
    kError       // 读取失败 / 解析异常 / 除零
};

enum MetricIndex : std::size_t {
    kCpu = 0,
    kMem = 1,
    kMetricCount = 2
};

struct MetricsConfig {
    std::string module_id = "node_local";
    double cpu_warn_threshold = 80.0;   // CPU 告警阈值 (%)
    double mem_warn_threshold = 85.0;   // 内存告警阈值 (%)
    std::size_t cpu_window_size = 5;    // CPU 滑动平均窗口大小
};

struct SystemMetricsSnapshot {
    std::string module_id;
    std::int64_t timestamp_ms = 0;

    // 采样数据集
    double cpu_usage_pct = 0.0;         // 瞬时 CPU 利用率 (%)
    double cpu_avg_pct = 0.0;           // 滑动窗口平均 CPU 利用率 (%)
    double mem_usage_pct = 0.0;         // 内存利用率 (%)
    std::uint64_t mem_total_kb = 0;
    std::uint64_t mem_available_kb = 0;

    // 各指标状态数组 [kCpu, kMem]
    std::array<MetricStatus, kMetricCount> statuses{
        MetricStatus::kInit, MetricStatus::kInit};

    // 单次采样错误聚合列表
    std::vector<std::string> errors;

    bool has_error() const noexcept { return !errors.empty(); }
    bool has_alert() const noexcept {
        return statuses[kCpu] == MetricStatus::kWarn ||
               statuses[kMem] == MetricStatus::kWarn;
    }
};

class SysMetricsCollector {
public:
    explicit SysMetricsCollector(MetricsConfig cfg = {})
        : cfg_(std::move(cfg)) {
        if (cfg_.cpu_window_size == 0) {
            cfg_.cpu_window_size = 1;
        }
    }

    // 生产入口：采集当前宿主机真实 /proc 数据
    SystemMetricsSnapshot sample() {
        return sample_from("/proc/stat", "/proc/meminfo");
    }

    // 可测试入口：允许单元测试传入自定义模拟文件路径
    SystemMetricsSnapshot sample_from(const std::string& stat_path,
                                      const std::string& meminfo_path) {
        SystemMetricsSnapshot snap;
        snap.module_id = cfg_.module_id;
        snap.timestamp_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::system_clock::now().time_since_epoch())
                                .count();

        // ---------- 1. 采集 CPU 利用率（差值 + 滑动窗口） ----------
        RawCpuTicks curr_cpu{};
        std::string cpu_err;
        if (!read_cpu_ticks(stat_path, curr_cpu, cpu_err)) {
            snap.statuses[kCpu] = MetricStatus::kError;
            snap.errors.push_back(std::move(cpu_err));
        } else if (!cpu_initialized_) {
            // 首次采样：记录基准值，定义为系统初始化
            prev_cpu_ = curr_cpu;
            cpu_initialized_ = true;
            snap.statuses[kCpu] = MetricStatus::kInit;
        } else {
            // 非首次采样：防止无符号下溢与除零
            if (curr_cpu.total <= prev_cpu_.total || curr_cpu.idle_all < prev_cpu_.idle_all) {
                snap.statuses[kCpu] = MetricStatus::kError;
                snap.errors.push_back("cpu ticks delta invalid or zero");
            } else {
                const std::uint64_t delta_total = curr_cpu.total - prev_cpu_.total;
                const std::uint64_t delta_idle = curr_cpu.idle_all - prev_cpu_.idle_all;
                const std::uint64_t delta_busy =
                    (delta_total >= delta_idle) ? (delta_total - delta_idle) : 0;

                snap.cpu_usage_pct =
                    100.0 * static_cast<double>(delta_busy) / static_cast<double>(delta_total);

                // 更新滑动窗口并计算移动平均
                if (cpu_window_.size() >= cfg_.cpu_window_size) {
                    cpu_window_.pop_front();
                }
                cpu_window_.push_back(snap.cpu_usage_pct);
                const double sum = std::accumulate(cpu_window_.begin(), cpu_window_.end(), 0.0);
                snap.cpu_avg_pct = sum / static_cast<double>(cpu_window_.size());

                snap.statuses[kCpu] = (snap.cpu_avg_pct >= cfg_.cpu_warn_threshold)
                                          ? MetricStatus::kWarn
                                          : MetricStatus::kOk;
            }
            prev_cpu_ = curr_cpu;
        }

        // ---------- 2. 采集内存利用率（独立执行，不受 CPU 失败影响） ----------
        std::uint64_t total_kb = 0;
        std::uint64_t avail_kb = 0;
        std::string mem_err;
        if (!read_mem_info(meminfo_path, total_kb, avail_kb, mem_err)) {
            snap.statuses[kMem] = MetricStatus::kError;
            snap.errors.push_back(std::move(mem_err));
        } else {
            snap.mem_total_kb = total_kb;
            snap.mem_available_kb = std::min(avail_kb, total_kb);
            const std::uint64_t used_kb = total_kb - snap.mem_available_kb;
            snap.mem_usage_pct =
                100.0 * static_cast<double>(used_kb) / static_cast<double>(total_kb);

            snap.statuses[kMem] = (snap.mem_usage_pct >= cfg_.mem_warn_threshold)
                                      ? MetricStatus::kWarn
                                      : MetricStatus::kOk;
        }

        return snap;
    }

private:
    struct RawCpuTicks {
        std::uint64_t idle_all = 0;  // idle + iowait
        std::uint64_t total = 0;     // 前 8 项累计总时间片
    };

    static bool read_cpu_ticks(const std::string& path, RawCpuTicks& out, std::string& err) {
        std::ifstream ifs(path);
        if (!ifs.is_open()) {
            err = "failed to open stat file: " + path;
            return false;
        }

        std::string line;
        if (!std::getline(ifs, line)) {
            err = "failed to read first line from: " + path;
            return false;
        }

        std::istringstream iss(line);
        std::string label;
        std::uint64_t user = 0, nice = 0, sys = 0, idle = 0;
        std::uint64_t iowait = 0, irq = 0, softirq = 0, steal = 0;

        if (!(iss >> label >> user >> nice >> sys >> idle >> iowait >> irq >> softirq >> steal) ||
            label != "cpu") {
            err = "invalid cpu line format in: " + path;
            return false;
        }

        out.idle_all = idle + iowait;
        out.total = user + nice + sys + idle + iowait + irq + softirq + steal;
        return true;
    }

    static bool read_mem_info(const std::string& path, std::uint64_t& total_kb,
                              std::uint64_t& avail_kb, std::string& err) {
        std::ifstream ifs(path);
        if (!ifs.is_open()) {
            err = "failed to open meminfo file: " + path;
            return false;
        }

        bool has_total = false;
        bool has_avail = false;
        std::string line;
        while (std::getline(ifs, line)) {
            std::istringstream iss(line);
            std::string key;
            std::uint64_t val = 0;
            if (iss >> key >> val) {
                if (key == "MemTotal:") {
                    total_kb = val;
                    has_total = true;
                } else if (key == "MemAvailable:") {
                    avail_kb = val;
                    has_avail = true;
                }
            }
            if (has_total && has_avail) {
                break;
            }
        }

        if (!has_total || !has_avail || total_kb == 0) {
            err = "missing or invalid MemTotal/MemAvailable in: " + path;
            return false;
        }
        return true;
    }

    MetricsConfig cfg_;
    bool cpu_initialized_ = false;
    RawCpuTicks prev_cpu_{};
    std::deque<double> cpu_window_;
};

}  // namespace comm