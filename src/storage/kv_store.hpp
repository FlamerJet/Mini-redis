#pragma once

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <list>
#include <optional>
#include <random>
#include <string>
#include <unordered_map>
#include <vector>

namespace mini_redis {

class KVStore {
public:
    using Clock = std::chrono::steady_clock;
    using TimePoint = Clock::time_point;

    explicit KVStore(std::size_t max_keys = 0);

    void set(const std::string& key, const std::string& value,
             std::optional<int64_t> ttl_seconds = std::nullopt);
    std::optional<std::string> get(const std::string& key);
    bool del(const std::string& key);
    bool exists(const std::string& key);
    bool expire(const std::string& key, int64_t ttl_seconds);
    int64_t ttl(const std::string& key);

    // Redis-style active expiration: samples up to `sample_size` volatile keys,
    // repeating while >25% are expired (bounded by `max_iterations`).
    // Returns keys deleted so the server can propagate DEL to AOF/replicas.
    std::vector<std::string> active_expire_cycle(std::size_t sample_size = 20,
                                                 std::size_t max_iterations = 16);

    void flush();

    std::size_t size() const;
    std::size_t eviction_count() const;
    std::size_t expired_count() const;
    std::size_t volatile_count() const;

private:
    struct Node {
        std::string key;
        std::string value;
        std::optional<TimePoint> expires_at;
    };

    using ListIt = std::list<Node>::iterator;

    bool is_expired(const Node& node) const;
    void evict_if_needed();
    void track_volatile(const std::string& key);
    void untrack_volatile(const std::string& key);
    void erase_entry(std::unordered_map<std::string, ListIt>::iterator it);

    std::size_t max_keys_;
    std::size_t evictions_ = 0;
    std::size_t expired_keys_ = 0;

    std::list<Node> lru_list_;
    std::unordered_map<std::string, ListIt> index_;

    // O(1) random-access set of keys that have a TTL (swap-and-pop)
    std::vector<std::string> volatile_keys_;
    std::unordered_map<std::string, std::size_t> volatile_pos_;
    std::mt19937_64 rng_;
};

} // namespace mini_redis
