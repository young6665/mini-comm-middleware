#include "fd_guard.hpp"
#include "latency_stats.hpp"
#include "Linux_Learn/mini-comm-middleware/include/protocol.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <condition_variable>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <vector>

namespace {

bool write_all(int fd, const char* data, std::size_t len) {
    std::size_t sent = 0;
    while (sent < len) {
        ssize_t n = ::send(fd, data + sent, len - sent, 0);
        if (n < 0) {
            if (errno == EINTR) continue;
            return false;
        }
        sent += static_cast<std::size_t>(n);
    }
    return true;
}

bool read_exact(int fd, char* buf, std::size_t len) {
    std::size_t recvd = 0;
    while (recvd < len) {
        ssize_t n = ::recv(fd, buf + recvd, len - recvd, 0);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) continue;
            return false;
        }
        recvd += static_cast<std::size_t>(n);
    }
    return true;
}

bool recv_frame(int fd, std::string& out_json) {
    std::uint32_t net_len = 0;
    if (!read_exact(fd, reinterpret_cast<char*>(&net_len), sizeof(net_len))) {
        return false;
    }
    std::uint32_t len = ntohl(net_len);
    if (len == 0 || len > svc::kMaxFrameSize) {
        return false;
    }
    out_json.assign(len, '\0');
    return read_exact(fd, out_json.data(), len);
}

int connect_server(std::uint16_t port) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (fd < 0) return -1;

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = ::htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        ::close(fd);
        return -1;
    }
    return fd;
}

}  // namespace

int main(int argc, char* argv[]) {
    std::uint16_t port = (argc > 1) ? static_cast<std::uint16_t>(std::stoul(argv[1])) : 8080;
    constexpr int kNumSubscribers = 3;
    constexpr int kNumMessages = 500;
    const std::string kTopic = "sys/metrics";

    comm::LatencyStats stats(kNumSubscribers * kNumMessages);
    std::mutex ready_mtx;
    std::condition_variable ready_cv;
    int ready_subs = 0;
    std::atomic<int> total_received{0};

    // 1. 启动 3 个并发订阅者线程
    std::vector<std::thread> sub_threads;
    sub_threads.reserve(kNumSubscribers);
    for (int s = 0; s < kNumSubscribers; ++s) {
        sub_threads.emplace_back([&]() {
            FdGuard sock(connect_server(port));
            if (!sock) return;

            std::string sub_req = R"({"cmd":"SUB","topic":")" + kTopic + R"("})";
            std::string frame = svc::pack_frame(sub_req);
            if (!write_all(sock.get(), frame.data(), frame.size())) return;

            std::string ack;
            if (!recv_frame(sock.get(), ack) || ack.find("\"OK\"") == std::string::npos) {
                return;
            }

            {
                std::lock_guard<std::mutex> lk(ready_mtx);
                ++ready_subs;
            }
            ready_cv.notify_one();

            // 接收全部 500 条广播消息并计算端到端时延
            for (int m = 0; m < kNumMessages; ++m) {
                std::string msg;
                if (!recv_frame(sock.get(), msg)) {
                    return;
                }
                std::uint64_t now_ns = svc::steady_now_ns();
                auto ts_opt = svc::extract_json_u64(msg, "ts_ns");
                if (ts_opt.has_value() && now_ns >= *ts_opt) {
                    stats.record_ns(now_ns - *ts_opt);
                }
                total_received.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    // 等待全部订阅者完成 SUB 确认
    {
        std::unique_lock<std::mutex> lk(ready_mtx);
        ready_cv.wait(lk, [&]() { return ready_subs == kNumSubscribers; });
    }

    // 2. 启动发布者连续推送 500 条带纳秒时间戳的消息
    FdGuard pub_sock(connect_server(port));
    if (!pub_sock) {
        std::cerr << "[PubSubBench] Publisher connect failed\n";
        return 1;
    }

    for (int m = 1; m <= kNumMessages; ++m) {
        std::uint64_t ts_ns = svc::steady_now_ns();
        std::string payload = R"({"cmd":"PUB","topic":")" + kTopic +
                              R"(","ts_ns":)" + std::to_string(ts_ns) +
                              R"(,"data":"seq=)" + std::to_string(m) + R"("})";
        std::string frame = svc::pack_frame(payload);
        if (!write_all(pub_sock.get(), frame.data(), frame.size())) {
            std::cerr << "[PubSubBench] Publish send failed at seq=" << m << "\n";
            return 1;
        }
        std::string ack;
        if (!recv_frame(pub_sock.get(), ack) ||
            ack.find(R"("delivered":3)") == std::string::npos) {
            std::cerr << "[PubSubBench] Unexpected PUB ack: " << ack << "\n";
            return 1;
        }
    }

    for (auto& t : sub_threads) {
        t.join();
    }

    auto rep = stats.report();
    constexpr int kExpectedTotal = kNumSubscribers * kNumMessages;
    std::cout << std::fixed << std::setprecision(1)
              << "[PubSubBench] 广播压测完成 | 订阅者=" << kNumSubscribers
              << " | 收到=" << total_received.load() << "/" << kExpectedTotal
              << "\n[E2E Latency] samples=" << rep.total_count
              << " | P50=" << rep.p50_us << " us"
              << " | P95=" << rep.p95_us << " us"
              << " | P99=" << rep.p99_us << " us"
              << " | Max=" << rep.max_us << " us\n";

    return (total_received.load() == kExpectedTotal) ? 0 : 1;
}