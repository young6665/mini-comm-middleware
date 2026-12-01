#include "shm_ring_buffer.hpp"

#include <cassert>
#include <chrono>
#include <cstring>
#include <iostream>
#include <string>
#include <sys/stat.h>
#include <sys/wait.h>
#include <thread>
#include <unistd.h>

namespace {

bool shm_file_exists(const char* name) {
    std::string path = std::string("/dev/shm") + name;
    struct stat st {};
    return ::stat(path.c_str(), &st) == 0;
}

// 测试 1：单进程边界校验（空队列读取、满队列拒绝写入、缓冲区过小防御）
void test_boundary_conditions() {
    const char* name = "/mini_comm_unit_boundary";
    {
        comm::ShmRingBuffer prod(name, true, 4);
        comm::ShmRingBuffer cons(name, false, 4, 500);
        assert(prod.is_valid());
        assert(cons.is_valid());
        assert(shm_file_exists(name));

        char buf[64]{};
        std::uint32_t out_len = 0;
        std::uint64_t out_ts = 0, out_seq = 0;

        // 空队列读取返回 false
        assert(!cons.try_pop(buf, sizeof(buf), out_len, out_ts, out_seq));

        // 连续写入 4 条填满队列，第 5 条必须非阻塞返回 false
        for (int i = 1; i <= 4; ++i) {
            std::string msg = "msg#" + std::to_string(i);
            assert(prod.try_push(msg.data(), static_cast<std::uint32_t>(msg.size()), i * 100));
        }
        assert(prod.size() == 4);
        assert(!prod.try_push("overflow", 8, 500));

        // 接收缓冲区太小（max_len = 2 < 5）时拒绝读出且不破坏队首数据
        assert(!cons.try_pop(buf, 2, out_len, out_ts, out_seq));

        // 正常依次弹出 4 条并核对顺序与内容
        for (int i = 1; i <= 4; ++i) {
            std::memset(buf, 0, sizeof(buf));
            assert(cons.try_pop(buf, sizeof(buf), out_len, out_ts, out_seq));
            assert(out_seq == static_cast<std::uint64_t>(i));
            assert(out_ts == static_cast<std::uint64_t>(i * 100));
            assert(std::string(buf, out_len) == "msg#" + std::to_string(i));
        }
        assert(cons.size() == 0);
    }
    // 离开作用域析构后，/dev/shm 下必须自动清理干净
    assert(!shm_file_exists(name));
}

// 测试 2：fork() 跨进程高频零拷贝收发（10,000 帧完整性校验）
void test_cross_process_fork() {
    const char* name = "/mini_comm_unit_fork";
    constexpr std::uint64_t kTotalMsgs = 10000;

    pid_t pid = ::fork();
    assert(pid >= 0);

    if (pid == 0) {
        // 子进程：作为消费者（故意比父进程早启动，顺带验证 magic 就绪握手）
        comm::ShmRingBuffer cons(name, false, 256, 2000);
        if (!cons.is_valid()) {
            ::_exit(1);
        }

        char buf[256]{};
        std::uint64_t received = 0;
        while (received < kTotalMsgs) {
            std::uint32_t len = 0;
            std::uint64_t ts = 0, seq = 0;
            if (cons.try_pop(buf, sizeof(buf), len, ts, seq)) {
                ++received;
                if (seq != received || ts != received * 10) {
                    ::_exit(2);
                }
                std::string expected = "sensor_frame_" + std::to_string(received);
                if (std::string(buf, len) != expected) {
                    ::_exit(3);
                }
            } else {
                std::this_thread::yield();
            }
        }
        ::_exit(0);
    }

    // 父进程：故意延迟 10ms 再创建共享内存，测试子进程等待 magic 握手
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
    {
        comm::ShmRingBuffer prod(name, true, 256);
        assert(prod.is_valid());

        for (std::uint64_t i = 1; i <= kTotalMsgs; ++i) {
            std::string payload = "sensor_frame_" + std::to_string(i);
            while (!prod.try_push(payload.data(), static_cast<std::uint32_t>(payload.size()), i * 10)) {
                std::this_thread::yield();
            }
        }

        int status = 0;
        ::waitpid(pid, &status, 0);
        assert(WIFEXITED(status) && WEXITSTATUS(status) == 0);
    }
    assert(!shm_file_exists(name));
}

}  // namespace

int main() {
    test_boundary_conditions();
    test_cross_process_fork();
    std::cout << "✅ ShmRingBuffer cross-process & zero-leakage tests passed!\n";
    return 0;
}