#pragma once

#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstring>
#include <fcntl.h>
#include <new>
#include <string>
#include <sys/mman.h>
#include <sys/stat.h>
#include <thread>
#include <type_traits>
#include <unistd.h>

namespace comm {

inline constexpr std::uint64_t kShmMagic = 0x4D434F4D53484D31ULL;  // "MCMSHM1"
inline constexpr std::size_t kMaxShmPayloadSize = 1024;            // 单槽最大载荷 1KB

// 共享内存控制头（全部为标准布局 + 原生无锁 atomic）
struct ShmHeader {
    std::atomic<std::uint64_t> magic{0};
    std::uint64_t capacity = 0;
    std::uint64_t slot_size = 0;

    alignas(64) std::atomic<std::uint64_t> write_idx{0};  // 仅生产者写，独占缓存行防伪共享
    alignas(64) std::atomic<std::uint64_t> read_idx{0};   // 仅消费者写，独占缓存行防伪共享
};

// 定长数据槽位（纯 POD 平凡可复制类型，严禁指针或 std::string）
struct ShmSlot {
    std::uint64_t seq = 0;
    std::uint64_t ts_ns = 0;
    std::uint32_t len = 0;
    char data[kMaxShmPayloadSize]{};
};

static_assert(std::atomic<std::uint64_t>::is_always_lock_free,
              "std::atomic<uint64_t> must be lock-free for cross-process shared memory");
static_assert(std::is_trivially_copyable_v<ShmSlot>,
              "ShmSlot must be trivially copyable POD");

class ShmRingBuffer {
public:
    ShmRingBuffer(std::string shm_name, bool create,
                  std::size_t capacity = 1024, int wait_timeout_ms = 2000)
        : shm_name_(normalize_name(std::move(shm_name))), create_(create) {
        if (shm_name_.size() <= 1 || capacity == 0) {
            return;
        }

        if (create_) {
            init_producer(capacity);
        } else {
            init_consumer(wait_timeout_ms);
        }
    }

    ~ShmRingBuffer() noexcept {
        if (addr_ != nullptr && addr_ != MAP_FAILED && total_bytes_ > 0) {
            ::munmap(addr_, total_bytes_);
        }
        if (create_ && !shm_name_.empty()) {
            ::shm_unlink(shm_name_.c_str());
        }
    }

    ShmRingBuffer(const ShmRingBuffer&) = delete;
    ShmRingBuffer& operator=(const ShmRingBuffer&) = delete;

    bool is_valid() const noexcept { return valid_; }

    std::size_t capacity() const noexcept {
        return valid_ ? static_cast<std::size_t>(header_->capacity) : 0;
    }

    std::size_t size() const noexcept {
        if (!valid_) {
            return 0;
        }
        const std::uint64_t w = header_->write_idx.load(std::memory_order_acquire);
        const std::uint64_t r = header_->read_idx.load(std::memory_order_acquire);
        return (w >= r) ? static_cast<std::size_t>(w - r) : 0;
    }

    // ==================== 填空任务 1：非阻塞写入一帧数据 ====================
    bool try_push(const void* data, std::uint32_t len, std::uint64_t ts_ns) noexcept {
        if (!valid_ || len > kMaxShmPayloadSize || (len > 0 && data == nullptr)) {
            return false;
        }
        const std::uint64_t w = header_ -> write_idx.load(std::memory_order_relaxed);
        const std::uint64_t r = header_ -> read_idx.load(std::memory_order_acquire);
        // 1. 读取当前写下标 w（生产者独占写，用 std::memory_order_relaxed）
        //    和当前读下标 r（跨进程读取消费者进度，用 std::memory_order_acquire）
        
        if((w - r) >= header_->capacity){return false;}
        // 2. 判断队列是否已满：若 (w - r) >= header_->capacity，非阻塞直接返回 false

        ShmSlot& slot = slots_[w % header_->capacity];
        slot.seq = w + 1;
        slot.ts_ns = ts_ns;
        slot.len = len;
        if(len > 0){
            std::memcpy(slot.data,data,len);
        }
        // 3. 定位目标槽位：ShmSlot& slot = slots_[w % header_->capacity];
        //    写入槽位字段：slot.seq = w + 1; slot.ts_ns = ts_ns; slot.len = len;
        //    若 len > 0，使用 std::memcpy(slot.data, data, len) 拷贝数据
        header_->write_idx.store(w+1,std::memory_order_release);
        return true;
        // 4. 使用 std::memory_order_release 更新 header_->write_idx 为 w + 1，并返回 true
    }

    // ==================== 填空任务 2：非阻塞读取一帧数据 ====================
bool try_pop(void* out_buf, std::uint32_t max_len,
                 std::uint32_t& out_len, std::uint64_t& out_ts_ns, std::uint64_t& out_seq) noexcept {
        if (!valid_ || out_buf == nullptr) {
            return false;
        }

        // 1. 读自己的 read_idx 用 relaxed，读对方的 write_idx 用 acquire
        const std::uint64_t r = header_->read_idx.load(std::memory_order_relaxed);
        const std::uint64_t w = header_->write_idx.load(std::memory_order_acquire);

        // 2. 只有读写下标相等（r == w）时，队列才为空
        if (r == w) {
            return false;
        }

        // 3. 只有数据长度大于缓冲区上限（slot.len > max_len）时，才拒绝读取
        const ShmSlot& slot = slots_[r % header_->capacity];
        if (slot.len > max_len) {
            return false;
        }

        out_seq = slot.seq;
        out_ts_ns = slot.ts_ns;
        out_len = slot.len;
        if (slot.len > 0) {
            std::memcpy(out_buf, slot.data, slot.len);
        }

        // 4. release 语义更新读下标，通知生产者槽位已释放
        header_->read_idx.store(r + 1, std::memory_order_release);
        return true;
    }

private:
    static std::string normalize_name(std::string name) {
        if (name.empty() || name[0] != '/') {
            name.insert(name.begin(), '/');
        }
        return name;
    }

    void init_producer(std::size_t cap) noexcept {
        ::shm_unlink(shm_name_.c_str());  // 清理历史异常退出残留

        int fd = ::shm_open(shm_name_.c_str(), O_CREAT | O_EXCL | O_RDWR, 0666);
        if (fd < 0) {
            return;
        }

        const std::size_t bytes = sizeof(ShmHeader) + cap * sizeof(ShmSlot);
        if (::ftruncate(fd, static_cast<off_t>(bytes)) < 0) {
            ::close(fd);
            ::shm_unlink(shm_name_.c_str());
            return;
        }

        void* ptr = ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        ::close(fd);
        if (ptr == MAP_FAILED) {
            ::shm_unlink(shm_name_.c_str());
            return;
        }

        addr_ = ptr;
        total_bytes_ = bytes;
        header_ = new (addr_) ShmHeader();  // 原地构造初始化原子变量
        slots_ = reinterpret_cast<ShmSlot*>(static_cast<char*>(addr_) + sizeof(ShmHeader));

        header_->capacity = cap;
        header_->slot_size = sizeof(ShmSlot);
        header_->magic.store(kShmMagic, std::memory_order_release);  // 最后挂牌就绪
        valid_ = true;
    }

    void init_consumer(int timeout_ms) noexcept {
        const auto deadline = std::chrono::steady_clock::now() +
                              std::chrono::milliseconds(timeout_ms > 0 ? timeout_ms : 1);

        int fd = -1;
        while (std::chrono::steady_clock::now() < deadline) {
            fd = ::shm_open(shm_name_.c_str(), O_RDWR, 0666);
            if (fd >= 0) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        if (fd < 0) {
            return;
        }

        // 等待发布者完成 ftruncate
        struct stat st {};
        while (std::chrono::steady_clock::now() < deadline) {
            if (::fstat(fd, &st) == 0 && st.st_size >= static_cast<off_t>(sizeof(ShmHeader))) {
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
        if (st.st_size < static_cast<off_t>(sizeof(ShmHeader))) {
            ::close(fd);
            return;
        }

        // 第一步：先映射控制头，等待 magic 就绪并读取实际 capacity
        void* hdr_ptr = ::mmap(nullptr, sizeof(ShmHeader), PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        if (hdr_ptr == MAP_FAILED) {
            ::close(fd);
            return;
        }

        auto* tmp_hdr = reinterpret_cast<ShmHeader*>(hdr_ptr);
        bool ready = false;
        while (std::chrono::steady_clock::now() < deadline) {
            if (tmp_hdr->magic.load(std::memory_order_acquire) == kShmMagic) {
                ready = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }

        const std::uint64_t actual_cap = ready ? tmp_hdr->capacity : 0;
        ::munmap(hdr_ptr, sizeof(ShmHeader));
        if (!ready || actual_cap == 0) {
            ::close(fd);
            return;
        }

        // 第二步：按完整大小映射控制头 + 所有槽位
        const std::size_t bytes = sizeof(ShmHeader) + static_cast<std::size_t>(actual_cap) * sizeof(ShmSlot);
        void* full_ptr = ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
        ::close(fd);
        if (full_ptr == MAP_FAILED) {
            return;
        }

        addr_ = full_ptr;
        total_bytes_ = bytes;
        header_ = reinterpret_cast<ShmHeader*>(addr_);
        slots_ = reinterpret_cast<ShmSlot*>(static_cast<char*>(addr_) + sizeof(ShmHeader));
        valid_ = true;
    }

    std::string shm_name_;
    bool create_ = false;
    bool valid_ = false;
    void* addr_ = nullptr;
    std::size_t total_bytes_ = 0;
    ShmHeader* header_ = nullptr;
    ShmSlot* slots_ = nullptr;
};

}  // namespace comm