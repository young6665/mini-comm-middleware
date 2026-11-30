#include "config.hpp"
#include "device_store.hpp"
#include "protocol.hpp"

#include <cassert>
#include <iostream>
#include <thread>
#include <vector>

int main() {
    // 1. 测试协议解析（REPORT 与 QUERY）
    auto r1 = svc::parse_device_request(R"({"device_id": 101, "temp": 37.2})");
    assert(r1.has_value() && r1->type == svc::RequestType::kReport && r1->device_id == 101);

    auto r2 = svc::parse_device_request(R"({"cmd":"QUERY","device_id":101})");
    assert(r2.has_value() && r2->type == svc::RequestType::kQuery && r2->device_id == 101);

    assert(!svc::parse_device_request(R"({"invalid": 123})").has_value());

    // 2. 测试 DeviceStore 容量淘汰与多线程并发读写安全（TSan 重点检测）
    svc::DeviceStore store(50);
    std::vector<std::thread> threads;
    for (int t = 0; t < 4; ++t) {
        threads.emplace_back([&store, t]() {
            for (int i = 0; i < 100; ++i) {
                store.add_record(200 + t, 36.5);
                auto hist = store.query_by_device(200 + t);
                assert(!hist.empty() && hist.size() <= 50);
            }
        });
    }
    for (auto& th : threads) {
        th.join();
    }
    assert(store.total_records() == 4 * 50);

    std::cout << "✅ All DeviceDataService unit tests passed!\n";
    return 0;
}