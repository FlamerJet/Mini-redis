#include "storage/kv_store.hpp"

namespace mini_redis {

KVStore::KVStore(std::size_t max_keys) : max_keys_(max_keys) {}

bool KVStore::is_expired(const Node& node) const {
    return node.expires_at.has_value() && Clock::now() >= *node.expires_at;
}

void KVStore::evict_if_needed() {
    while (max_keys_ > 0 && index_.size() >= max_keys_) {
        const auto& lru_node = lru_list_.back();
        index_.erase(lru_node.key);
        lru_list_.pop_back();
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
        lru_list_.splice(lru_list_.begin(), lru_list_, it->second);
        return;
    }

    evict_if_needed();
    lru_list_.push_front(Node{key, value, exp});
    index_[key] = lru_list_.begin();
}

std::optional<std::string> KVStore::get(const std::string& key) {
    auto it = index_.find(key);
    if (it == index_.end()) {
        return std::nullopt;
    }
    if (is_expired(*it->second)) {
        lru_list_.erase(it->second);
        index_.erase(it);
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
    lru_list_.erase(it->second);
    index_.erase(it);
    return true;
}

bool KVStore::exists(const std::string& key) {
    return get(key).has_value();
}

bool KVStore::expire(const std::string& key, int64_t ttl_seconds) {
    auto it = index_.find(key);
    if (it == index_.end() || is_expired(*it->second)) {
        if (it != index_.end()) {
            lru_list_.erase(it->second);
            index_.erase(it);
        }
        return false;
    }
    if (ttl_seconds <= 0) {
        lru_list_.erase(it->second);
        index_.erase(it);
        return true;
    }
    it->second->expires_at = Clock::now() + std::chrono::seconds(ttl_seconds);
    return true;
}

int64_t KVStore::ttl(const std::string& key) {
    auto it = index_.find(key);
    if (it == index_.end()) {
        return -2;
    }
    if (is_expired(*it->second)) {
        lru_list_.erase(it->second);
        index_.erase(it);
        return -2;
    }
    if (!it->second->expires_at.has_value()) {
        return -1;
    }
    auto remaining = std::chrono::duration_cast<std::chrono::seconds>(
        *it->second->expires_at - Clock::now()).count();
    return remaining > 0 ? remaining : 0;
}

std::size_t KVStore::size() const { return index_.size(); }
std::size_t KVStore::eviction_count() const { return evictions_; }

void KVStore::flush() {
    index_.clear();
    lru_list_.clear();
}

} // namespace mini_redis
