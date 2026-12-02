#include "fd_guard.hpp"
#include "protocol.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <string>
#include <sys/socket.h>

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

}  // namespace

int main(int argc, char* argv[]) {
    std::uint16_t port = (argc > 1) ? static_cast<std::uint16_t>(std::stoul(argv[1])) : 8080;
    int max_frames = (argc > 2) ? std::stoi(argv[2]) : 5;

    int raw_fd = ::socket(AF_INET, SOCK_STREAM, 0);
    if (raw_fd < 0) {
        std::cerr << "[TelemetryClient] socket failed\n";
        return 1;
    }
    FdGuard sock(raw_fd);

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = ::htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    if (::connect(sock.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        std::cerr << "[TelemetryClient] connect failed: " << std::strerror(errno) << "\n";
        return 1;
    }

    std::string sub_frame = svc::pack_frame(R"({"cmd":"SUB","topic":"sys/metrics"})");
    if (!write_all(sock.get(), sub_frame.data(), sub_frame.size())) {
        std::cerr << "[TelemetryClient] send SUB failed\n";
        return 1;
    }

    std::string ack;
    if (!recv_frame(sock.get(), ack) || ack.find("\"OK\"") == std::string::npos) {
        std::cerr << "[TelemetryClient] unexpected SUB ack: " << ack << "\n";
        return 1;
    }
    std::cout << "[TelemetryClient] 已订阅 sys/metrics，等待宿主机遥测推送...\n";

    for (int i = 1; i <= max_frames; ++i) {
        std::string msg;
        if (!recv_frame(sock.get(), msg)) {
            std::cerr << "[TelemetryClient] connection closed early\n";
            return 1;
        }
        std::uint64_t now_ns = svc::steady_now_ns();
        auto ts_opt = svc::extract_json_u64(msg, "ts_ns");
        double latency_us = (ts_opt && now_ns >= *ts_opt)
                                ? static_cast<double>(now_ns - *ts_opt) / 1000.0
                                : 0.0;

        std::cout << std::fixed << std::setprecision(1)
                  << "[" << i << "/" << max_frames << "] 延迟=" << latency_us
                  << " us | 报文=" << msg << "\n";
    }

    std::cout << "[TelemetryClient] 验收完成，断开连接。\n";
    return 0;
}