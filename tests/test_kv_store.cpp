#include "storage/kv_store.hpp"
#include <cassert>
#include <iostream>
#include <thread>

int main() {
    // 1. Basic SET / GET / DEL
    mini_redis::KVStore store(3);
    store.set("a", "1");
    store.set("b", "2");
    assert(store.get("a").value() == "1");
    assert(store.del("b") == true);
    assert(!store.get("b").has_value());

    // 2. O(1) LRU Eviction
    store.flush();
    store.set("k1", "v1");
    store.set("k2", "v2");
    store.set("k3", "v3");
    assert(store.get("k1").value() == "v1"); // k1 becomes Most Recently Used
    store.set("k4", "v4");                   // k2 is Least Recently Used -> evicted
    assert(!store.get("k2").has_value());
    assert(store.get("k1").value() == "v1");
    assert(store.eviction_count() == 1);

    // 3. TTL Expiration
    store.set("temp", "bye", 1);
    assert(store.ttl("temp") >= 0);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    assert(!store.get("temp").has_value());
    assert(store.ttl("temp") == -2);

    std::cout << "[PASS] All KVStore v0.1 tests passed!\n";
    return 0;
}
