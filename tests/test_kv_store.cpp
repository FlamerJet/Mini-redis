#include "storage/kv_store.hpp"

#include <cassert>
#include <chrono>
#include <iostream>
#include <thread>

int main() {
    using namespace mini_redis;

    // 1. Basic SET / GET / DEL
    {
        KVStore store(10);
        store.set("a", "1");
        assert(store.get("a").value() == "1");
        assert(store.del("a"));
        assert(!store.get("a").has_value());
    }

    // 2. LRU Eviction
    {
        KVStore store(3);
        store.set("k1", "v1");
        store.set("k2", "v2");
        store.set("k3", "v3");
        assert(store.get("k1").value() == "v1"); // k1 becomes MRU; k2 is now LRU
        store.set("k4", "v4");                   // evicts k2
        assert(!store.get("k2").has_value());
        assert(store.get("k1").value() == "v1");
        assert(store.eviction_count() == 1);
    }

    // 3. Lazy TTL Expiration
    {
        KVStore store(10);
        store.set("temp", "val", 1);
        assert(store.ttl("temp") >= 0);
        std::this_thread::sleep_for(std::chrono::milliseconds(1100));
        assert(!store.get("temp").has_value());
        assert(store.ttl("temp") == -2);
    }

    // 4. Active TTL Expiration (50 untouched expired keys + 5 permanent keys)
    {
        KVStore store(100);
        for (int i = 0; i < 50; ++i) {
            store.set("exp_" + std::to_string(i), "v", 1);
        }
        for (int i = 0; i < 5; ++i) {
            store.set("perm_" + std::to_string(i), "v");
        }
        assert(store.size() == 55);
        assert(store.volatile_count() == 50);

        std::this_thread::sleep_for(std::chrono::milliseconds(1100));

        // Reap expired keys WITHOUT calling get()
        auto deleted = store.active_expire_cycle();
        assert(deleted.size() == 50);
        assert(store.size() == 5);
        assert(store.volatile_count() == 0);
        assert(store.expired_count() == 50);
    }

    std::cout << "[PASS] All KVStore (LRU + Lazy TTL + Active TTL) tests passed!\n";
    return 0;
}
