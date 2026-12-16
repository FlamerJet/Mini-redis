#include "storage/kv_store.hpp"

#include <algorithm>

namespace mini_redis {

KVStore::KVStore(std::size_t max_keys)
    : max_keys_(max_keys),
      rng_(std::random_device{}()) {}

bool KVStore::is_expired(const Node& node) const {
    return node.expires_at.has_value() && Clock::now() >= *node.expires_at;
}

void KVStore::track_volatile(const std::string& key) {
    if (volatile_pos_.contains(key)) {
        return;
    }
    volatile_pos_[key] = volatile_keys_.size();
    volatile_keys_.push_back(key);
}

void KVStore::untrack_volatile(const std::string& key) {
    auto it = volatile_pos_.find(key);
    if (it == volatile_pos_.end()) {
        return;
    }
    std::size_t idx = it->second;
    std::size_t last_idx = volatile_keys_.size() - 1;
    if (idx != last_idx) {
        std::string moved_key = std::move(volatile_keys_[last_idx]);
        volatile_keys_[idx] = moved_key;
        volatile_pos_[moved_key] = idx;
    }
    volatile_keys_.pop_back();
    volatile_pos_.erase(it);
}

void KVStore::erase_entry(std::unordered_map<std::string, ListIt>::iterator it) {
    std::string key = it->first;
    lru_list_.erase(it->second);
    index_.erase(it);
    untrack_volatile(key);
}

void KVStore::evict_if_needed() {
    while (max_keys_ > 0 && index_.size() >= max_keys_) {
        std::string key = lru_list_.back().key;
        index_.erase(key);
        lru_list_.pop_back();
        untrack_volatile(key);
        ++evictions_;
    }
}

void KVStore::set(const std::string& key, const std::string& value,
                  std::optional<int64_t> ttl_seconds) {
    std::optional<TimePoint> exp = std::nullopt;
    if (ttl_seconds.has_value()) {
        if (*ttl_seconds <= 0) {
            del(key);
            return;
        }
        exp = Clock::now() + std::chrono::seconds(*ttl_seconds);
    }

    auto it = index_.find(key);
    if (it != index_.end()) {
        it->second->value = value;
        it->second->expires_at = exp;
        if (exp.has_value()) {
            track_volatile(key);
        } else {
            untrack_volatile(key);
        }
        lru_list_.splice(lru_list_.begin(), lru_list_, it->second);
        return;
    }

    evict_if_needed();
    lru_list_.push_front(Node{key, value, exp});
    index_[key] = lru_list_.begin();
    if (exp.has_value()) {
        track_volatile(key);
    }
}

std::optional<std::string> KVStore::get(const std::string& key) {
    auto it = index_.find(key);
    if (it == index_.end()) {
        return std::nullopt;
    }
    if (is_expired(*it->second)) {
        erase_entry(it);
        ++expired_keys_;
        return std::nullopt;
    }
    lru_list_.splice(lru_list_.begin(), lru_list_, it->second);
    return it->second->value;
}

bool KVStore::del(const std::string& key) {
    auto it = index_.find(key);
    if (it == index_.end()) {
        return false;
    }
    erase_entry(it);
    return true;
}

bool KVStore::exists(const std::string& key) {
    auto it = index_.find(key);
    if (it == index_.end()) {
        return false;
    }
    if (is_expired(*it->second)) {
        erase_entry(it);
        ++expired_keys_;
        return false;
    }
    return true;
}

bool KVStore::expire(const std::string& key, int64_t ttl_seconds) {
    auto it = index_.find(key);
    if (it == index_.end()) {
        return false;
    }
    if (is_expired(*it->second)) {
        erase_entry(it);
        ++expired_keys_;
        return false;
    }
    if (ttl_seconds <= 0) {
        erase_entry(it);
        return true;
    }
    it->second->expires_at = Clock::now() + std::chrono::seconds(ttl_seconds);
    track_volatile(key);
    return true;
}

int64_t KVStore::ttl(const std::string& key) {
    auto it = index_.find(key);
    if (it == index_.end()) {
        return -2;
    }
    if (is_expired(*it->second)) {
        erase_entry(it);
        ++expired_keys_;
        return -2;
    }
    if (!it->second->expires_at.has_value()) {
        return -1;
    }
    auto remaining = std::chrono::duration_cast<std::chrono::seconds>(
        *it->second->expires_at - Clock::now()).count();
    return remaining > 0 ? remaining : 0;
}

std::vector<std::string> KVStore::active_expire_cycle(std::size_t sample_size,
                                                      std::size_t max_iterations) {
    std::vector<std::string> deleted_keys;

    for (std::size_t iter = 0; iter < max_iterations && !volatile_keys_.empty(); ++iter) {
        std::size_t to_check = std::min(sample_size, volatile_keys_.size());
        std::size_t expired_in_round = 0;

        for (std::size_t i = 0; i < to_check && !volatile_keys_.empty(); ++i) {
            std::size_t pick = rng_() % volatile_keys_.size();
            std::string key = volatile_keys_[pick];

            auto it = index_.find(key);
            if (it == index_.end()) {
                untrack_volatile(key);
                continue;
            }
            if (is_expired(*it->second)) {
                erase_entry(it);
                ++expired_keys_;
                ++expired_in_round;
                deleted_keys.push_back(std::move(key));
            }
        }

        if (expired_in_round * 4 <= to_check) {
            break;
        }
    }

    return deleted_keys;
}

void KVStore::for_each_live(
    const std::function<void(const std::string& key,
                             const std::string& value,
                             std::optional<int64_t> remaining_ttl_sec)>& fn) const {
    auto now = Clock::now();
    for (const auto& node : lru_list_) {
        if (node.expires_at.has_value()) {
            if (now >= *node.expires_at) {
                continue;
            }
            auto rem = std::chrono::duration_cast<std::chrono::seconds>(
                *node.expires_at - now).count();
            if (rem <= 0) {
                continue;
            }
            fn(node.key, node.value, rem);
        } else {
            fn(node.key, node.value, std::nullopt);
        }
    }
}

void KVStore::flush() {
    lru_list_.clear();
    index_.clear();
    volatile_keys_.clear();
    volatile_pos_.clear();
}

std::size_t KVStore::size() const {
    return index_.size();
}

std::size_t KVStore::eviction_count() const {
    return evictions_;
}

std::size_t KVStore::expired_count() const {
    return expired_keys_;
}

std::size_t KVStore::volatile_count() const {
    return volatile_keys_.size();
}

} // namespace mini_redis
