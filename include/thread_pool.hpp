#pragma once

#include "blocking_queue.hpp"

#include <atomic>
#include <cstddef>
#include <functional>
#include <future>
#include <memory>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <utility>
#include <vector>

class ThreadPool {
public:
    explicit ThreadPool(std::size_t thread_count = std::thread::hardware_concurrency())
        : stopped_(false) {
        if (thread_count == 0) {
            thread_count = 1;
        }
        workers_.reserve(thread_count);
        for (std::size_t i = 0; i < thread_count; ++i) {
            workers_.emplace_back([this] { worker_loop(); });
        }
    }

    ~ThreadPool() noexcept {
        shutdown();
    }

    ThreadPool(const ThreadPool&) = delete;
    ThreadPool& operator=(const ThreadPool&) = delete;

    // 提交任意可调用任务，返回 std::future 获取结果
    template <typename F, typename... Args>
    auto submit(F&& f, Args&&... args)
        -> std::future<std::invoke_result_t<F, Args...>> {
        using ReturnType = std::invoke_result_t<F, Args...>;

        auto task = std::make_shared<std::packaged_task<ReturnType()>>(
            std::bind(std::forward<F>(f), std::forward<Args>(args)...)
        );
        std::future<ReturnType> res = task->get_future();

        // 将 packaged_task 擦除类型为 void() 放入阻塞队列
        if (!tasks_.push([task]() { (*task)(); })) {
            throw std::runtime_error("submit on stopped ThreadPool");
        }
        return res;
    }

    // 优雅关闭：关闭任务队列 -> 等待存量任务执行完毕 -> join 所有工作线程
    void shutdown() noexcept {
        bool expected = false;
        if (!stopped_.compare_exchange_strong(expected, true)) {
            return; // 保证幂等，多次调用安全
        }
        tasks_.close();
        for (auto& worker : workers_) {
            if (worker.joinable()) {
                worker.join();
            }
        }
    }

    std::size_t worker_count() const noexcept { return workers_.size(); }

private:
    void worker_loop() {
        std::function<void()> task;
        while (tasks_.wait_pop(task)) {
            task();
        }
    }

    // 注意声明顺序：tasks_ 必须先于 workers_ 声明
    BlockingQueue<std::function<void()>> tasks_;
    std::vector<std::thread> workers_;
    std::atomic<bool> stopped_;
};