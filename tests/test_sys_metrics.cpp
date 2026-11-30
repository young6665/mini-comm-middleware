#include "sys_metrics.hpp"

#include <cassert>
#include <chrono>
#include <fstream>
#include <iostream>
#include <thread>

namespace {

void write_file(const std::string& path, const std::string& content) {
    std::ofstream ofs(path);
    ofs << content;
}

void test_mock_boundaries() {
    const std::string fake_stat = "/tmp/test_proc_stat";
    const std::string fake_mem = "/tmp/test_proc_meminfo";

    comm::MetricsConfig cfg;
    cfg.module_id = "test_node";
    cfg.cpu_warn_threshold = 80.0;
    cfg.mem_warn_threshold = 85.0;
    cfg.cpu_window_size = 2;

    comm::SysMetricsCollector collector(cfg);

    // 1. 首次采样：CPU 应为 kInit，内存占用 50% 应为 kOk
    write_file(fake_stat, "cpu  100 0 100 800 0 0 0 0\n");
    write_file(fake_mem, "MemTotal:       10000 kB\nMemFree:         1000 kB\nMemAvailable:    5000 kB\n");
    auto s1 = collector.sample_from(fake_stat, fake_mem);
    assert(!s1.has_error());
    assert(s1.statuses[comm::kCpu] == comm::MetricStatus::kInit);
    assert(s1.statuses[comm::kMem] == comm::MetricStatus::kOk);
    assert(s1.mem_usage_pct > 49.9 && s1.mem_usage_pct < 50.1);

    // 2. 第二次采样：CPU 增量 busy=90, total=100 -> 90% 触发 kWarn；内存占用 90% 触发 kWarn
    write_file(fake_stat, "cpu  150 0 140 810 0 0 0 0\n");
    write_file(fake_mem, "MemTotal:       10000 kB\nMemAvailable:    1000 kB\n");
    auto s2 = collector.sample_from(fake_stat, fake_mem);
    assert(!s2.has_error());
    assert(s2.statuses[comm::kCpu] == comm::MetricStatus::kWarn);
    assert(s2.statuses[comm::kMem] == comm::MetricStatus::kWarn);
    assert(s2.has_alert());
    assert(s2.cpu_usage_pct > 89.9 && s2.cpu_usage_pct < 90.1);

    // 3. 局部降级与错误聚合：CPU 除零（时间片没变）-> kError，但内存依然正常返回 kOk
    write_file(fake_mem, "MemTotal:       10000 kB\nMemAvailable:    6000 kB\n");
    auto s3 = collector.sample_from(fake_stat, fake_mem);
    assert(s3.has_error() && s3.errors.size() == 1);
    assert(s3.statuses[comm::kCpu] == comm::MetricStatus::kError);
    assert(s3.statuses[comm::kMem] == comm::MetricStatus::kOk);

    // 4. 文件不存在：双错误聚合
    auto s4 = collector.sample_from("/tmp/not_exist_stat", "/tmp/not_exist_mem");
    assert(s4.has_error() && s4.errors.size() == 2);
    assert(s4.statuses[comm::kCpu] == comm::MetricStatus::kError);
    assert(s4.statuses[comm::kMem] == comm::MetricStatus::kError);
}

void test_real_linux_proc() {
    comm::SysMetricsCollector collector;
    auto init_snap = collector.sample();
    assert(init_snap.statuses[comm::kCpu] == comm::MetricStatus::kInit);
    assert(init_snap.statuses[comm::kMem] == comm::MetricStatus::kOk ||
           init_snap.statuses[comm::kMem] == comm::MetricStatus::kWarn);

    std::this_thread::sleep_for(std::chrono::milliseconds(200));
    auto snap = collector.sample();
    assert(!snap.has_error());

    std::cout << "[Real /proc] module=" << snap.module_id
              << " | CPU=" << snap.cpu_usage_pct << "%"
              << " (avg=" << snap.cpu_avg_pct << "%)"
              << " | Mem=" << snap.mem_usage_pct << "%"
              << " (" << snap.mem_available_kb << "/" << snap.mem_total_kb << " kB)\n";
}

}  // namespace

int main() {
    test_mock_boundaries();
    test_real_linux_proc();
    std::cout << "✅ SysMetricsCollector all tests passed!\n";
    return 0;
}