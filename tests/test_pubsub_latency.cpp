#include "latency_stats.hpp"
#include "topic_broker.hpp"

#include <atomic>
#include <cassert>
#include <cmath>
#include <iostream>
#include <thread>
#include <vector>

namespace {

void test_topic_broker_basic_and_disconnect() {
    comm::TopicBroker broker;

    // 1. 非法参数防御
    assert(!broker.subscribe("", 5, 1));
    assert(!broker.subscribe("sys/cpu", -1, 1));
    assert(!broker.subscribe("sys/cpu", 5, 0));

    // 2. 正常订阅与幂等去重
    assert(broker.subscribe("sys/cpu", 10, 1001));
    assert(broker.subscribe("sys/cpu", 10, 1001)); // 重复订阅不会存两份
    assert(broker.subscribe("sys/mem", 10, 1001));
    assert(broker.subscribe("sys/cpu", 11, 1002));

    assert(broker.topic_count() == 2);
    assert(broker.subscriber_count("sys/cpu") == 2);
    assert(broker.subscriber_count("sys/mem") == 1);

    // 3. 主动退订
    assert(broker.unsubscribe("sys/cpu", 1002));
    assert(!broker.unsubscribe("sys/cpu", 1002)); // 二次退订返回 false
    assert(broker.subscriber_count("sys/cpu") == 1);

    // 4. 断线自动清理（conn_id=1001 同时退订 sys/cpu 和 sys/mem，空主题同步回收）
    std::size_t removed = broker.remove_client(1001);
    assert(removed == 2);
    assert(broker.topic_count() == 0);
    assert(broker.get_subscribers("sys/cpu").empty());
    assert(broker.remove_client(1001) == 0); // 幂等
}

void test_latency_stats_percentiles_and_ring() {
    // 1. 精确分位数验证：写入 1us ~ 100us（即 1000ns ~ 100000ns）
    comm::LatencyStats stats(100);
    for (std::uint64_t i = 1; i <= 100; ++i) {
        stats.record_ns(i * 1000);
    }
    auto rep = stats.report();
    assert(rep.count == 100);
    assert(rep.total_count == 100);
    assert(std::fabs(rep.p50_us - 50.0) < 1e-6);
    assert(std::fabs(rep.p95_us - 95.0) < 1e-6);
    assert(std::fabs(rep.p99_us - 99.0) < 1e-6);
    assert(std::fabs(rep.max_us - 100.0) < 1e-6);

    // 2. 环形缓冲区覆盖验证：容量 5，写入 10 条（后 5 条全为 200us）
    comm::LatencyStats ring_stats(5);
    for (int i = 0; i < 5; ++i) {
        ring_stats.record_ns(10000); // 旧值 10us
    }
    for (int i = 0; i < 5; ++i) {
        ring_stats.record_ns(200000); // 新值 200us，完全覆盖旧值
    }
    auto r2 = ring_stats.report();
    assert(r2.count == 5);
    assert(r2.total_count == 10);
    assert(std::fabs(r2.p50_us - 200.0) < 1e-6);
    assert(std::fabs(r2.max_us - 200.0) < 1e-6);
}

void test_concurrency_tsan() {
    comm::TopicBroker broker;
    comm::LatencyStats stats(2000);
    std::atomic<bool> stop{false};

    // 4 个写线程：高频订阅 / 退订 / 断线清理 + 记录延迟
    std::vector<std::thread> writers;
    for (int t = 0; t < 4; ++t) {
        writers.emplace_back([&, t]() {
            for (int i = 1; i <= 500; ++i) {
                std::uint64_t cid = static_cast<std::uint64_t>(t * 1000 + i);
                broker.subscribe("sys/metrics", 10 + t, cid);
                broker.subscribe("sensor/temp", 10 + t, cid);
                stats.record_ns(static_cast<std::uint64_t>(500 + (i % 100) * 100));
                if (i % 2 == 0) {
                    broker.unsubscribe("sensor/temp", cid);
                }
                broker.remove_client(cid);
            }
        });
    }

    // 2 个读线程：高频查订阅者快照 + 出延迟报告
    std::vector<std::thread> readers;
    for (int r = 0; r < 2; ++r) {
        readers.emplace_back([&]() {
            while (!stop.load(std::memory_order_relaxed)) {
                auto subs = broker.get_subscribers("sys/metrics");
                (void)subs.size();
                auto rep = stats.report();
                (void)rep.p99_us;
            }
        });
    }

    for (auto& w : writers) {
        w.join();
    }
    stop.store(true, std::memory_order_relaxed);
    for (auto& r : readers) {
        r.join();
    }

    assert(broker.topic_count() == 0);
    auto final_rep = stats.report();
    assert(final_rep.total_count == 2000);

    std::cout << "[TSan Concurrency] total_samples=" << final_rep.total_count
              << " | P50=" << final_rep.p50_us << " us"
              << " | P95=" << final_rep.p95_us << " us"
              << " | P99=" << final_rep.p99_us << " us"
              << " | Max=" << final_rep.max_us << " us\n";
}

}  // namespace

int main() {
    test_topic_broker_basic_and_disconnect();
    test_latency_stats_percentiles_and_ring();
    test_concurrency_tsan();
    std::cout << "✅ TopicBroker & LatencyStats all tests passed!\n";
    return 0;
}