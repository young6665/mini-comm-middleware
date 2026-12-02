# MiniCommMiddleware

基于 **C++17** 与 **Linux 原生系统调用** 实现的轻量级分布式通信中间件与节点遥测系统。项目零第三方框架依赖，围绕**“跨机 Reactor 异步网络通道 + 同机无锁零拷贝共享内存通道”**双平面构建，集成 Pub/Sub 主题路由、分位数时延观测、`/proc` 宿主机实时性能探针及 ASan/UBSan + TSan 双消毒器自动化验证。

## 核心架构与特性

* **跨机异步网络平面（Reactor + ThreadPool）**
  * 主线程基于 `epoll` 非阻塞 I/O 处理连接管理与字节流收发，通过 `[4B 大端长度头 + JSON 负载]` 状态机解决 TCP 粘包与半包问题。
  * 业务解析与路由异步投递至定长 `ThreadPool` 执行，回包通过 `out_queue` + `eventfd` 跨线程唤醒主线程统一发送，并引入全局递增 `conn_id` 代际校验杜绝 fd 复用串包。
* **同机无锁零拷贝通道（POSIX SHM）**
  * 基于 `shm_open` + `ftruncate` + `mmap` 在 `/dev/shm` 构建纯 POD 扁平环形队列 `ShmRingBuffer`。
  * 读写指针通过 `alignas(64)` 独占 CPU 缓存行消除多核伪共享，采用无锁 SPSC（`relaxed` / `acquire` / `release`）内存序同步，并通过 `magic` 初始化魔数握手防止双进程启动竞态（规避 `SIGBUS`）。
* **并发 Pub/Sub 路由与时延统计**
  * `TopicBroker` 维护正反向双索引与 `std::shared_mutex` 读写锁，支持读锁快照解耦（避免锁嵌套死锁）、单次序列化扇出广播及客户端断线 $O(K)$ 自动退订。
  * `LatencyStats` 基于 `std::chrono::steady_clock` 实现热路径 $O(1)$ 定长环形覆盖写入、冷路径解锁排序计算 P50 / P95 / P99 / Max 延迟。
* **宿主机实时遥测闭环**
  * 后台遥测线程按配置周期解析 `/proc/stat` 与 `/proc/meminfo`，计算 CPU 滑动平均利用率、内存占用率及阈值告警状态，按需序列化（无订阅者时零空转）并自动推送至 `sys/metrics` 主题。
  * 通过 `std::condition_variable::wait_for` 响应 `SIGINT`/`SIGTERM`，实现毫秒级优雅停机与资源零残留。

## 双通道性能对比

在同宿主机 Ubuntu 环境、相近载荷（~128 Bytes）下的实测端到端延迟对比：

| 传输通道 | 测试场景与样本量 | 载荷大小 | P50 延迟 | P95 延迟 | P99 延迟 | Max 延迟 | 对比基线 |
| :--- | :--- | :--- | :--- | :--- | :--- | :--- | :--- |
| **TCP Pub/Sub 通道** | TSan 监控，3 订阅者并发扇出（1,500 帧） | ~128 Bytes | 155.60 µs | 378.20 µs | 622.70 µs | 3391.10 µs | 1.0x（基线） |
| **SHM 零拷贝通道** | 跨进程 `fork()` 压测，预热 500 帧 + 采样 10,000 帧 | 128 Bytes | **0.40 µs** | **3.23 µs** | **26.65 µs** | 2230.38 µs | **P50 降低 390 倍 / P99 降低 23.4 倍** |
| **TCP 实时遥测推送** | TSan 监控，后台 `/proc` 线程 500 ms 周期推送 | ~110 Bytes | 175.10 µs | — | — | 270.00 µs | 端到端闭环实测 |

## 目录结构

```text
mini-comm-middleware/
├── CMakeLists.txt              # 目标级 CMake 构建脚本（支持 ASan/UBSan 与 TSan 隔离构建）
├── config/
│   └── server.conf             # 服务端口、线程池、遥测周期与告警阈值配置
├── include/
│   ├── fd_guard.hpp            # RAII 文件描述符封装
│   ├── blocking_queue.hpp      # 线程安全阻塞队列
│   ├── thread_pool.hpp         # 定长异步线程池
│   ├── config.hpp              # 配置文件解析器
│   ├── device_store.hpp        # 读写锁保护的设备历史滑窗存储
│   ├── protocol.hpp            # 4B 长度前缀帧编解码与 JSON 字段解析
│   ├── sys_metrics.hpp         # Linux /proc CPU 与内存遥测探针
│   ├── topic_broker.hpp        # 正反向双索引 Pub/Sub 主题路由中心
│   ├── latency_stats.hpp       # 定长环形分位数延迟统计器
│   └── shm_ring_buffer.hpp     # POSIX 共享内存无锁 SPSC 环形缓冲区
├── src/
│   ├── server_main.cpp         # Reactor 服务端主程序（集成后台遥测线程）
│   ├── telemetry_sub_client.cpp# 实时遥测订阅客户端
│   ├── pubsub_bench.cpp        # TCP Pub/Sub 多订阅者广播压测工具
│   ├── shm_bench.cpp           # 同机共享内存零拷贝延迟基准压测
│   └── stress_client.cpp       # 多线程设备上报与查询压测客户端
└── tests/
    ├── unit_tests.cpp          # 配置、协议与设备存储单元测试
    ├── test_sys_metrics.cpp    # /proc 遥测边界、模拟告警与实机单测
    ├── test_pubsub_latency.cpp # TopicBroker 与 LatencyStats 并发单测
    └── test_shm_ring.cpp       # 跨进程共享内存完整性与零残留单测
```

## 环境要求

* Linux（Ubuntu 22.04+ 已验证）
* GCC 11+ / Clang（支持 C++17 与 Sanitizer）
* CMake 3.16+

## 快速构建与自动化测试

### 1. Debug 模式（ASan + UBSan 内存与未定义行为检测）

```bash
cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug -DENABLE_TSAN=OFF
cmake --build build/debug -j2
ctest --test-dir build/debug --output-on-failure
```

### 2. TSan 模式（ThreadSanitizer 多线程数据竞争检测）

```bash
cmake -S . -B build/tsan -DCMAKE_BUILD_TYPE=Debug -DENABLE_TSAN=ON
cmake --build build/tsan -j2
setarch $(uname -m) -R ctest --test-dir build/tsan --output-on-failure
```

*(注：高版本 Linux 内核启用高熵 ASLR 时，运行 TSan 目标需附加 `setarch $(uname -m) -R` 关闭当前进程地址随机化。)*

## 运行与联调示例

### 1. 实时遥测订阅闭环

```bash
# 终端 1：启动服务端（加载配置并开启后台 /proc 遥测采集）
./build/debug/device_service config/server.conf

# 终端 2：订阅 sys/metrics 主题并接收 5 帧实时宿主机指标
./build/debug/telemetry_sub_client 8080 5
```

### 2. 双通道端到端延迟压测

```bash
# TCP Pub/Sub 广播压测（需先在另一终端启动 device_service）
./build/debug/pubsub_bench 8080

# 同机共享内存零拷贝延迟压测（独立跨进程运行）
./build/debug/shm_bench
```

## 通信协议格式

应用层采用 `[4 字节大端无符号整数 BodyLen] + [UTF-8 JSON Body]` 帧结构，支持以下指令：

| 指令类型 | 请求 JSON 示例 | 说明 |
| :--- | :--- | :--- |
| **订阅主题** | `{"cmd":"SUB","topic":"sys/metrics"}` | 订阅指定主题，断线自动清理 |
| **退订主题** | `{"cmd":"UNSUB","topic":"sys/metrics"}` | 主动取消主题订阅 |
| **发布广播** | `{"cmd":"PUB","topic":"sys/metrics","ts_ns":123456,"data":"..."}` | 扇出广播至全部订阅者并返回投递数 |
| **设备上报** | `{"device_id":101,"temp":36.5}` | 写入设备滑动窗口历史记录 |
| **历史查询** | `{"cmd":"QUERY","device_id":101}` | 并发查询设备最新状态与累计条数 |