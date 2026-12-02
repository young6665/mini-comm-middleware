#include "config.hpp"
#include "device_store.hpp"
#include "fd_guard.hpp"
#include "../include/protocol.hpp"
#include "thread_pool.hpp"
#include "topic_broker.hpp"
#include "sys_metrics.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <csignal>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <mutex>
#include <queue>
#include <sstream>
#include <string>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <thread>
#include <unordered_map>
#include <vector>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <iomanip>

namespace {

volatile std::sig_atomic_t g_stop_flag = 0;

void handle_signal(int) {
    g_stop_flag = 1;
}

bool set_nonblocking(int fd) {
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return false;
    }
    return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

struct ClientConn {
    FdGuard fd;
    std::uint64_t conn_id = 0;
    std::string peer_addr;
    std::string read_buf;
    std::string write_buf;
    bool epollout_enabled = false;
};

struct OutboundFrame {
    int client_fd = -1;
    std::uint64_t conn_id = 0;
    std::string framed_bytes;
};

}  // namespace

int main(int argc, char* argv[]) {
    std::string config_path = (argc > 1) ? argv[1] : "config/server.conf";
    svc::ServerConfig cfg;
    if (!svc::load_config(config_path, cfg)) {
        std::cerr << "[Warn] 无法加载配置文件 " << config_path << "，使用默认配置\n";
    }

    ::signal(SIGPIPE, SIG_IGN);
    struct sigaction sa{};
    sa.sa_handler = handle_signal;
    ::sigemptyset(&sa.sa_mask);
    ::sigaction(SIGINT, &sa, nullptr);
    ::sigaction(SIGTERM, &sa, nullptr);

    FdGuard listen_fd(::socket(AF_INET, SOCK_STREAM, 0));
    if (!listen_fd || !set_nonblocking(listen_fd.get())) {
        std::cerr << "socket init failed\n";
        return 1;
    }

    int opt = 1;
    ::setsockopt(listen_fd.get(), SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = ::htonl(INADDR_ANY);
    addr.sin_port = ::htons(cfg.port);

    if (::bind(listen_fd.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0 ||
        ::listen(listen_fd.get(), 128) < 0) {
        std::cerr << "bind/listen failed: " << std::strerror(errno) << "\n";
        return 1;
    }

    FdGuard epoll_fd(::epoll_create1(0));
    FdGuard wake_fd(::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
    if (!epoll_fd || !wake_fd) {
        std::cerr << "epoll/eventfd create failed\n";
        return 1;
    }

    auto epoll_ctl_add = [&](int fd, std::uint32_t events) -> bool {
        epoll_event ev{};
        ev.events = events;
        ev.data.fd = fd;
        return ::epoll_ctl(epoll_fd.get(), EPOLL_CTL_ADD, fd, &ev) == 0;
    };

    if (!epoll_ctl_add(listen_fd.get(), EPOLLIN) || !epoll_ctl_add(wake_fd.get(), EPOLLIN)) {
        std::cerr << "epoll_ctl add failed\n";
        return 1;
    }

    // 注意生命期顺序：共享状态先于 ThreadPool 构造，退出时 ThreadPool 先析构回收线程
    svc::DeviceStore store(cfg.max_records_per_device);
    comm::TopicBroker broker;
    std::mutex out_mtx;
    std::queue<OutboundFrame> out_queue;
    ThreadPool pool(cfg.worker_threads);

    // 放在 ThreadPool pool(cfg.worker_threads); 之后：
    comm::MetricsConfig mcfg;
    mcfg.module_id = cfg.node_id;
    mcfg.cpu_warn_threshold = cfg.cpu_warn_threshold;
    mcfg.mem_warn_threshold = cfg.mem_warn_threshold;
    comm::SysMetricsCollector collector(mcfg);
    (void)collector.sample();  // 首次采样：建立 CPU 时间片基准

    std::atomic<bool> telemetry_stop{false};
    std::mutex telemetry_mtx;
    std::condition_variable telemetry_cv;
    std::uint64_t telemetry_sent_batches = 0;

    std::thread telemetry_thread([&]() {
        while (true) {
            // 1. 使用 std::unique_lock 加锁 telemetry_mtx，调用 telemetry_cv.wait_for
            //    等待 cfg.metrics_interval_ms 毫秒，唤醒条件为 telemetry_stop.load() == true；
            //    若唤醒后发现 telemetry_stop 为 true，直接 break 退出循环

            {
                std::unique_lock<std::mutex> lock(telemetry_mtx);
                telemetry_cv.wait_for(
                    lock,
                    std::chrono::milliseconds(cfg.metrics_interval_ms),
                    [&]() {return telemetry_stop.load(std::memory_order_acquire);}
                );
                if(telemetry_stop == true){break;}
            }
            // 2. 调用 auto snap = collector.sample();
            //    若 snap.has_error() 为 true，则跳过本轮（continue）
            auto snap = collector.sample();    
            if(snap.has_error()){
                continue;
            }
    
            // 3. 调用 auto subs = broker.get_subscribers("sys/metrics");
            //    若 subs.empty() 为 true（当前无人订阅），直接 continue 避免无效开销
            auto subs = broker.get_subscribers("sys/metrics");
            if(subs.empty()){
                continue;
            }
            // 4. 构造 payloads：
            //    - 先用 std::ostringstream 拼出 data 字段（如 "node=...,cpu_pct=...,cpu_avg=...,mem_pct=...,alert=..."）
            //    - 再拼出完整 JSON：R"({"cmd":"MSG","topic":"sys/metrics","ts_ns":)" << svc::steady_now_ns() << R"(,"data":")" << ... << R"("})"
            //    - 调用 svc::pack_frame(...) 打包成二进制帧
            std::ostringstream data_oss;
            data_oss << std::fixed << std::setprecision(1)
                    << "node=" << snap.module_id
                    << ",cpu_pct=" << snap.cpu_usage_pct
                    << ",mem_pct=" << snap.mem_usage_pct
                    << ",alert=" << (snap.has_alert() ? 1 : 0);
            
            std::ostringstream msg_oss;
            msg_oss << R"({"cmd":"MSG","topic":"sys/metrics","ts_ns":)"
                        << svc::steady_now_ns()
                        << R"(,"data":")" << data_oss.str() << R"("})";
            std::string packed = svc::pack_frame(msg_oss.str());

            // 5. 加锁 out_mtx，遍历 subs 将 OutboundFrame{sub.fd, sub.conn_id, packed} 推入 out_queue；
            //    解锁后递增 telemetry_sent_batches，并向 wake_fd 写入 std::uint64_t sig = 1 唤醒主线程
            {
                std::lock_guard<std::mutex> lock(out_mtx);
                for(const auto& sub : subs){
                    out_queue.push(OutboundFrame{sub.fd, sub.conn_id, packed});
                }
            }

            ++telemetry_sent_batches;
            std::uint64_t sig = 1;
            [[maybe_unused]] ssize_t w = ::write(wake_fd.get(),&sig,sizeof(sig));
        }
    });

    std::unordered_map<int, ClientConn> conns;
    std::uint64_t next_conn_id = 1;
    std::vector<epoll_event> events(64);

    auto flush_write_buf = [&](ClientConn& conn) -> bool {
        while (!conn.write_buf.empty()) {
            ssize_t n = ::send(conn.fd.get(), conn.write_buf.data(), conn.write_buf.size(), 0);
            if (n > 0) {
                conn.write_buf.erase(0, static_cast<std::size_t>(n));
            } else if (n < 0) {
                if (errno == EINTR) continue;
                if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                return false;
            }
        }
        bool need_out = !conn.write_buf.empty();
        if (need_out != conn.epollout_enabled) {
            epoll_event ev{};
            ev.events = EPOLLIN;
            if (need_out) {
                ev.events |= EPOLLOUT;
            }
            ev.data.fd = conn.fd.get();
            if (::epoll_ctl(epoll_fd.get(), EPOLL_CTL_MOD, conn.fd.get(), &ev) == 0) {
                conn.epollout_enabled = need_out;
            }
        }
        return true;
    };

    // 关键接入点：连接断开时自动清理 TopicBroker 中的全部订阅，防止死连接泄漏
    auto close_client = [&](int fd) {
        auto it = conns.find(fd);
        if (it != conns.end()) {
            broker.remove_client(it->second.conn_id);
        }
        ::epoll_ctl(epoll_fd.get(), EPOLL_CTL_DEL, fd, nullptr);
        conns.erase(fd);
    };

    std::cout << "[Main-IO] MiniCommMiddleware 启动成功 | 端口=" << cfg.port
              << " | 线程数=" << cfg.worker_threads
              << " | 单设备容量=" << cfg.max_records_per_device << "\n";

    while (!g_stop_flag) {
        int nready = ::epoll_wait(epoll_fd.get(), events.data(), static_cast<int>(events.size()), 500);
        if (nready < 0) {
            if (errno == EINTR) continue;
            break;
        }

        for (int i = 0; i < nready; ++i) {
            int fd = events[i].data.fd;
            std::uint32_t ev = events[i].events;

            if (fd == listen_fd.get()) {
                while (true) {
                    sockaddr_in caddr{};
                    socklen_t clen = sizeof(caddr);
                    int raw_cfd = ::accept(listen_fd.get(), reinterpret_cast<sockaddr*>(&caddr), &clen);
                    if (raw_cfd < 0) {
                        if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                        if (errno == EINTR) continue;
                        break;
                    }
                    FdGuard cfd(raw_cfd);
                    if (!set_nonblocking(cfd.get()) || !epoll_ctl_add(cfd.get(), EPOLLIN)) {
                        continue;
                    }
                    char ip[INET_ADDRSTRLEN] = {0};
                    ::inet_ntop(AF_INET, &caddr.sin_addr, ip, sizeof(ip));
                    int key = cfd.get();
                    ClientConn conn;
                    conn.fd = std::move(cfd);
                    conn.conn_id = next_conn_id++;
                    conn.peer_addr = std::string(ip) + ":" + std::to_string(::ntohs(caddr.sin_port));
                    conns.emplace(key, std::move(conn));
                }
            } else if (fd == wake_fd.get()) {
                std::uint64_t val = 0;
                while (::read(wake_fd.get(), &val, sizeof(val)) > 0) {}

                std::queue<OutboundFrame> local_out;
                {
                    std::lock_guard<std::mutex> lk(out_mtx);
                    std::swap(local_out, out_queue);
                }
                while (!local_out.empty()) {
                    auto item = std::move(local_out.front());
                    local_out.pop();
                    auto it = conns.find(item.client_fd);
                    if (it != conns.end() && it->second.conn_id == item.conn_id) {
                        it->second.write_buf.append(item.framed_bytes);
                        if (!flush_write_buf(it->second)) {
                            close_client(item.client_fd);
                        }
                    }
                }
            } else {
                auto it = conns.find(fd);
                if (it == conns.end()) continue;

                if (ev & (EPOLLERR | EPOLLHUP)) {
                    close_client(fd);
                    continue;
                }

                if (ev & EPOLLIN) {
                    bool disconnected = false;
                    char buf[4096];
                    while (true) {
                        ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
                        if (n > 0) {
                            it->second.read_buf.append(buf, static_cast<std::size_t>(n));
                        } else if (n == 0) {
                            disconnected = true;
                            break;
                        } else {
                            if (errno == EINTR) continue;
                            if (errno == EAGAIN || errno == EWOULDBLOCK) break;
                            disconnected = true;
                            break;
                        }
                    }

                    bool protocol_err = false;
                    while (!disconnected) {
                        if (it->second.read_buf.size() < sizeof(std::uint32_t)) break;
                        std::uint32_t net_len = 0;
                        std::memcpy(&net_len, it->second.read_buf.data(), sizeof(net_len));
                        std::uint32_t body_len = ntohl(net_len);
                        if (body_len == 0 || body_len > svc::kMaxFrameSize) {
                            protocol_err = true;
                            break;
                        }
                        if (it->second.read_buf.size() < sizeof(net_len) + body_len) break;

                        std::string payload = it->second.read_buf.substr(sizeof(net_len), body_len);
                        it->second.read_buf.erase(0, sizeof(net_len) + body_len);

                        int target_fd = fd;
                        std::uint64_t target_gen = it->second.conn_id;
                        pool.submit([&, target_fd, target_gen, payload = std::move(payload)]() {
                            auto req = svc::parse_device_request(payload);
                            std::vector<OutboundFrame> batch;

                            if (!req) {
                                batch.push_back(OutboundFrame{
                                    target_fd, target_gen,
                                    svc::pack_frame(R"({"status":"ERR","reason":"invalid_payload"})")});
                            } else if (req->type == svc::RequestType::kSub) {
                                bool ok = broker.subscribe(req->topic, target_fd, target_gen);
                                std::string ack = std::string(R"({"status":")") +
                                                  (ok ? "OK" : "ERR") +
                                                  R"(","op":"SUB","topic":")" + req->topic + R"("})";
                                batch.push_back(OutboundFrame{
                                    target_fd, target_gen, svc::pack_frame(ack)});
                            } else if (req->type == svc::RequestType::kUnsub) {
                                bool ok = broker.unsubscribe(req->topic, target_gen);
                                std::string ack = std::string(R"({"status":")") +
                                                  (ok ? "OK" : "ERR") +
                                                  R"(","op":"UNSUB","topic":")" + req->topic + R"("})";
                                batch.push_back(OutboundFrame{
                                    target_fd, target_gen, svc::pack_frame(ack)});
                            } else if (req->type == svc::RequestType::kPub) {
                                // 1. 读锁内获取订阅者快照并立刻解锁，绝不嵌套抢 out_mtx
                                auto subs = broker.get_subscribers(req->topic);

                                // 2. 广播帧只序列化打包一次，复用到所有订阅者
                                std::ostringstream msg_oss;
                                msg_oss << R"({"cmd":"MSG","topic":")" << req->topic
                                        << R"(","ts_ns":)" << req->ts_ns
                                        << R"(,"data":")" << req->data << R"("})";
                                std::string packed_broadcast = svc::pack_frame(msg_oss.str());

                                batch.reserve(subs.size() + 1);
                                for (const auto& sub : subs) {
                                    batch.push_back(OutboundFrame{
                                        sub.fd, sub.conn_id, packed_broadcast});
                                }

                                // 3. 回复发布端 ACK（携带实际投递人数）
                                std::ostringstream ack_oss;
                                ack_oss << R"({"status":"OK","op":"PUB","topic":")" << req->topic
                                        << R"(","delivered":)" << subs.size() << "}";
                                batch.push_back(OutboundFrame{
                                    target_fd, target_gen, svc::pack_frame(ack_oss.str())});
                            } else if (req->type == svc::RequestType::kReport) {
                                store.add_record(req->device_id, req->temp);
                                std::string ack = R"({"status":"OK","op":"REPORT","device_id":)" +
                                                  std::to_string(req->device_id) + "}";
                                batch.push_back(OutboundFrame{
                                    target_fd, target_gen, svc::pack_frame(ack)});
                            } else {
                                auto history = store.query_by_device(req->device_id);
                                double latest_temp = history.empty() ? 0.0 : history.back().temp;
                                std::ostringstream oss;
                                oss << R"({"status":"OK","op":"QUERY","device_id":)"
                                    << req->device_id << R"(,"count":)" << history.size()
                                    << R"(,"latest_temp":)" << latest_temp << "}";
                                batch.push_back(OutboundFrame{
                                    target_fd, target_gen, svc::pack_frame(oss.str())});
                            }

                            // 统一批量入队并仅按一次 eventfd 门铃
                            {
                                std::lock_guard<std::mutex> lk(out_mtx);
                                for (auto& frame : batch) {
                                    out_queue.push(std::move(frame));
                                }
                            }
                            std::uint64_t sig = 1;
                            [[maybe_unused]] ssize_t w = ::write(wake_fd.get(), &sig, sizeof(sig));
                        });
                    }

                    if (disconnected || protocol_err) {
                        close_client(fd);
                        continue;
                    }
                }

                if (ev & EPOLLOUT) {
                    auto it_out = conns.find(fd);
                    if (it_out != conns.end() && !flush_write_buf(it_out->second)) {
                        close_client(fd);
                    }
                }
            }
        }

    }
    {
        std::lock_guard<std::mutex> lk(telemetry_mtx);
        telemetry_stop.store(true, std::memory_order_release);
    }
    telemetry_cv.notify_all();
    if (telemetry_thread.joinable()) {
        telemetry_thread.join();
    }

    pool.shutdown();
    std::cout << "\n[Main-IO] 收到退出信号，遥测广播批次数=" << telemetry_sent_batches
                << "，累计设备记录=" << store.total_records()
                << " 条，活跃主题=" << broker.topic_count() << " 个，安全退出。\n";
    return 0;
}