#include "fd_guard.hpp"
#include "protocol.hpp"

#include <arpa/inet.h>
#include <atomic>
#include <cerrno>
#include <cstring>
#include <iostream>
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

bool recv_response(int fd, std::string& out_json) {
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

}  // namespace

int main(int argc, char* argv[]) {
    std::uint16_t port = (argc > 1) ? static_cast<std::uint16_t>(std::stoul(argv[1])) : 8080;
    constexpr int kNumDevices = 8;
    constexpr int kMsgsPerDevice = 50;

    std::atomic<int> passed_devices{0};
    std::vector<std::thread> workers;
    workers.reserve(kNumDevices);

    for (int d = 0; d < kNumDevices; ++d) {
        workers.emplace_back([&, d]() {
            int device_id = 1000 + d;
            FdGuard sock(::socket(AF_INET, SOCK_STREAM, 0));
            if (!sock) return;

            sockaddr_in addr{};
            addr.sin_family = AF_INET;
            addr.sin_port = ::htons(port);
            ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

            if (::connect(sock.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
                return;
            }

            // 1. 连续上报 50 条遥测帧
            for (int m = 1; m <= kMsgsPerDevice; ++m) {
                double temp = 36.0 + (m * 0.1);
                std::string payload = R"({"device_id":)" + std::to_string(device_id) +
                                      R"(,"temp":)" + std::to_string(temp) + "}";
                std::string frame = svc::pack_frame(payload);
                if (!write_all(sock.get(), frame.data(), frame.size())) {
                    return;
                }
                std::string ack;
                if (!recv_response(sock.get(), ack) || ack.find("\"OK\"") == std::string::npos) {
                    return;
                }
            }

            // 2. 发送 QUERY 查询历史记录总数
            std::string query = R"({"cmd":"QUERY","device_id":)" + std::to_string(device_id) + "}";
            std::string qframe = svc::pack_frame(query);
            if (!write_all(sock.get(), qframe.data(), qframe.size())) {
                return;
            }
            std::string qresp;
            if (!recv_response(sock.get(), qresp)) {
                return;
            }

            std::string expected_count = R"("count":)" + std::to_string(kMsgsPerDevice);
            if (qresp.find("\"OK\"") != std::string::npos &&
                qresp.find(expected_count) != std::string::npos) {
                ++passed_devices;
            } else {
                std::cerr << "[StressClient] 设备 " << device_id << " 校验失败: " << qresp << "\n";
            }
        });
    }

    for (auto& t : workers) {
        t.join();
    }

    std::cout << "[StressClient] 并发压测完成: " << passed_devices.load() << "/" << kNumDevices
              << " 台设备均通过上报与历史查询校验 (总计 " << kNumDevices * kMsgsPerDevice << " 条记录)\n";
    return (passed_devices.load() == kNumDevices) ? 0 : 1;
}