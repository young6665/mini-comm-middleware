#include "latency_stats.hpp"
#include "shm_ring_buffer.hpp"

#include <chrono>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <string>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>
#include <vector>

namespace {

inline std::uint64_t steady_now_ns() noexcept {
    return static_cast<std::uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
}

}  // namespace

int main() {
    constexpr const char* kShmName = "/mini_comm_bench";
    constexpr std::size_t kRingCapacity = 1024;
    constexpr std::uint64_t kWarmupMsgs = 500;
    constexpr std::uint64_t kBenchMsgs = 10000;
    constexpr std::uint32_t kPayloadBytes = 128;

    comm::ShmRingBuffer producer(kShmName, true, kRingCapacity);
    if (!producer.is_valid()) {
        std::cerr << "[Bench] Failed to create ShmRingBuffer\n";
        return 1;
    }

    pid_t pid = ::fork();
    if (pid < 0) {
        std::cerr << "[Bench] fork failed\n";
        return 1;
    }

    if (pid == 0) {
        // ==================== 子进程：同机零拷贝订阅端 ====================
        comm::ShmRingBuffer consumer(kShmName, false, kRingCapacity, 2000);
        if (!consumer.is_valid()) {
            std::cerr << "[Sub] Failed to open ShmRingBuffer\n";
            ::_exit(1);
        }

        comm::LatencyStats stats(kBenchMsgs);
        char recv_buf[comm::kMaxShmPayloadSize]{};
        std::uint64_t total_received = 0;
        const std::uint64_t target_total = kWarmupMsgs + kBenchMsgs;

        while (total_received < target_total) {
            std::uint32_t out_len = 0;
            std::uint64_t send_ts_ns = 0;
            std::uint64_t seq = 0;

            if (consumer.try_pop(recv_buf, sizeof(recv_buf), out_len, send_ts_ns, seq)) {
                const std::uint64_t recv_ts_ns = steady_now_ns();
                ++total_received;

                // 跳过前 500 帧预热数据，只统计正式压测样本
                if (total_received > kWarmupMsgs && recv_ts_ns >= send_ts_ns) {
                    stats.record_ns(recv_ts_ns - send_ts_ns);
                }
            } else {
                // 队列暂无数据时短时让出 CPU，避免单核虚拟机占满资源影响发布端
                std::this_thread::yield();
            }
        }

        const auto rep = stats.report();
        std::cout << std::fixed << std::setprecision(2);
        std::cout << "\n==============================================================\n";
        std::cout << "  同机零拷贝共享内存通道 (ShmRingBuffer) 端到端延迟测试报告\n";
        std::cout << "==============================================================\n";
        std::cout << "  有效样本数 : " << rep.count << " 帧 (载荷 " << kPayloadBytes << " Bytes)\n";
        std::cout << "  P50 延迟   : " << rep.p50_us << " us\n";
        std::cout << "  P95 延迟   : " << rep.p95_us << " us\n";
        std::cout << "  P99 延迟   : " << rep.p99_us << " us\n";
        std::cout << "  Max 延迟   : " << rep.max_us << " us\n";
        std::cout << "--------------------------------------------------------------\n";
        std::cout << "  [对比阶段 2 TCP Pub/Sub 基线] P50 = 155.60 us | P99 = 622.70 us\n";
        if (rep.p50_us > 0.0) {
            std::cout << "  P50 延迟降低约 : " << (155.60 / rep.p50_us) << " 倍\n";
        }
        std::cout << "==============================================================\n";
        ::_exit(0);
    }

    // ==================== 父进程：同机零拷贝发布端 ====================
    // 稍等 20ms 确保子进程完成 mmap 映射并进入轮询就绪态
    std::this_thread::sleep_for(std::chrono::milliseconds(20));

    std::vector<char> payload(kPayloadBytes, 'X');
    const std::uint64_t total_to_send = kWarmupMsgs + kBenchMsgs;

    for (std::uint64_t i = 1; i <= total_to_send; ++i) {
        std::memcpy(payload.data(), &i, sizeof(i));
        while (!producer.try_push(payload.data(), kPayloadBytes, steady_now_ns())) {
            std::this_thread::yield();
        }
        // 模拟 20kHz 高频传感器采样节拍（约 50us/帧）
        std::this_thread::sleep_for(std::chrono::microseconds(50));
    }

    int status = 0;
    ::waitpid(pid, &status, 0);
    return (WIFEXITED(status) && WEXITSTATUS(status) == 0) ? 0 : 1;
}