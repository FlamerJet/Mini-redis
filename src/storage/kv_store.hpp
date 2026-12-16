#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <list>
#include <optional>
#include <string>
#include <unordered_map>

namespace mini_redis {

class KVStore {
public:
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;

    explicit KVStore(std::size_t max_keys = 100000);

    // Core operations
    void set(const std::string& key, const std::string& value,
             std::optional<int64_t> ttl_seconds = std::nullopt);
    std::optional<std::string> get(const std::string& key);
    bool del(const std::string& key);
    bool exists(const std::string& key);

    // Expiration operations
    bool expire(const std::string& key, int64_t ttl_seconds);
    int64_t ttl(const std::string& key); // -2: missing, -1: no expiry, >=0: seconds left

    // Stats / Debug
    std::size_t size() const;
    std::size_t eviction_count() const;
    void flush();

private:
    struct Node {
        std::string key;
        std::string value;
        std::optional<TimePoint> expires_at;
    };

    using ListIt = std::list<Node>::iterator;

    bool is_expired(const Node& node) const;
    void evict_if_needed();

    std::size_t max_keys_;
    std::size_t evictions_ = 0;
    std::list<Node> lru_list_;
    std::unordered_map<std::string, ListIt> index_;
};

} // namespace mini_redis
