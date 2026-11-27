#pragma once

#include <condition_variable>
#include <cstddef>
#include <mutex>
#include <queue>
#include <utility>

template <typename T>
class BlockingQueue {
public:
    BlockingQueue() = default;
    ~BlockingQueue() = default;

    // 同步原语（mutex / condition_variable）不可拷贝也不可移动
    BlockingQueue(const BlockingQueue&) = delete;
    BlockingQueue& operator=(const BlockingQueue&) = delete;

    // 生产者入队：若队列已关闭则拒绝接收并返回 false
    bool push(T item) {
        {
            std::lock_guard<std::mutex> lock(mtx_);
            if (closed_) {
                return false;
            }
            queue_.push(std::move(item));
        }
        // 锁释放后再 notify，避免被唤醒的消费者立刻撞上未释放的锁（减少上下文切换）
        cv_.notify_one();
        return true;
    }

    // 消费者阻塞出队：
    // - 成功取出元素存入 out，返回 true
    // - 队列已关闭且所有存量元素已消费完毕，返回 false（消费者据此安全退出）
    bool wait_pop(T& out) {
        std::unique_lock<std::mutex> lock(mtx_);
        cv_.wait(lock, [this] {
            return !queue_.empty() || closed_;
        });

        if (queue_.empty()) {
            // 能走到这里且队列为空，说明必然是 closed_ == true
            return false;
        }

        out = std::move(queue_.front());
        queue_.pop();
        return true;
    }

    bool try_pop(T& out){

        std::lock_guard<std::mutex> lock(mtx_);
        if(queue_.empty()){
            return false;
        }

        out = std::move(queue_.front());
        queue_.pop();
        return true;

    }

    // 关闭队列：幂等操作，唤醒所有阻塞中的消费者线程
    void close() {
        {
            std::lock_guard<std::mutex> lock(mtx_);
            if (closed_) {
                return;
            }
            closed_ = true;
        }
        cv_.notify_all();
    }

    bool is_closed() const {
        std::lock_guard<std::mutex> lock(mtx_);
        return closed_;
    }

    std::size_t size() const {
        std::lock_guard<std::mutex> lock(mtx_);
        return queue_.size();
    }

private:
    mutable std::mutex mtx_;
    std::condition_variable cv_;
    std::queue<T> queue_;
    bool closed_ = false;
};