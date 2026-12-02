#pragma once
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>
#include <unordered_map>
#include <mutex>
#include <unordered_set>
#include <shared_mutex>
namespace comm {

struct Subscriber {
    int fd = -1;
    std::uint64_t conn_id = 0;
};

class TopicBroker {
public:
    bool subscribe(const std::string& topic, int fd, std::uint64_t conn_id){
        if(topic.empty() || fd < 0 || conn_id == 0){
            return false;
        }
        std::unique_lock lock(mtx_);
        topic_to_subs_[topic][conn_id] = fd;
        conn_to_topics_[conn_id].insert(topic);
        return true;
    };

    bool unsubscribe(const std::string& topic, std::uint64_t conn_id){
        if(topic.empty() || conn_id == 0){
            return false;
        }
        std::unique_lock lock(mtx_);
        auto t_it = topic_to_subs_.find(topic);
        if(t_it == topic_to_subs_.end()){
            return false;
        }
        if(t_it->second.erase(conn_id) == 0){
            return false;
        }
        //主题下没有任何订阅者时顺手回收空的key，防止内存泄漏
        if(t_it->second.empty()){
            topic_to_subs_.erase(t_it);
        }
        auto c_it = conn_to_topics_.find(conn_id);
        if (c_it != conn_to_topics_.end()) {
            c_it->second.erase(topic);
            if (c_it->second.empty()) {
                conn_to_topics_.erase(c_it);
            }
        }
        return true;
    };
    std::size_t remove_client(std::uint64_t conn_id){
        if(conn_id == 0){
            return 0;
        }
        std::unique_lock lock(mtx_);
        auto c_it = conn_to_topics_.find(conn_id);
        if (c_it == conn_to_topics_.end()) {
            return 0;
        }

        std::size_t removed = 0;
        for (const auto& topic : c_it->second) {
            auto t_it = topic_to_subs_.find(topic);
            if (t_it != topic_to_subs_.end()) {
                removed += t_it->second.erase(conn_id);
                if (t_it->second.empty()) {
                    topic_to_subs_.erase(t_it);
                }
            }
        }
        conn_to_topics_.erase(c_it);
        return removed;
    }; // 断线时一次性清理所有订阅

    // 返回订阅者快照（内部用 shared_lock，返回前已解锁）
    std::vector<Subscriber> get_subscribers(const std::string& topic) const {
        std::shared_lock lock(mtx_);
        auto t_it = topic_to_subs_.find(topic);
        if (t_it == topic_to_subs_.end()) {
            return {};
        }

        std::vector<Subscriber> snapshot;
        snapshot.reserve(t_it->second.size());
        for (const auto& [conn_id, fd] : t_it->second) {
            snapshot.push_back(Subscriber{fd, conn_id});
        }
        return snapshot;
    };

    std::size_t client_topic_count(std::uint64_t conn_id) const {
    // 1. 加共享读锁（使用类里已有的 mtx_）
    std::shared_lock lock(mtx_);

    // 2. 在反向表查找 conn_id（迭代器用 auto 推导）
    auto it = conn_to_topics_.find(conn_id);
    if (it == conn_to_topics_.end()) {
        return 0;
    }

    // 3. it->second 就是对应的 unordered_set<std::string>
    return it->second.size();
    }

    std::size_t topic_count() const {
        std::shared_lock lock(mtx_);
        return topic_to_subs_.size();
    }

    std::size_t subscriber_count(const std::string& topic) const {
        std::shared_lock lock(mtx_);
        auto t_it = topic_to_subs_.find(topic);
        return (t_it != topic_to_subs_.end()) ? t_it->second.size() : 0;
    };

private:
    mutable std::shared_mutex mtx_;
    std::unordered_map<std::string, std::unordered_map<std::uint64_t, int>> topic_to_subs_;
    std::unordered_map<std::uint64_t, std::unordered_set<std::string>> conn_to_topics_;
};

} // namespace comm