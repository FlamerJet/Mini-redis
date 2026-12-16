#include "storage/aof.hpp"
#include "storage/kv_store.hpp"

#include <cassert>
#include <chrono>
#include <filesystem>
#include <iostream>
#include <thread>

int main() {
    using namespace mini_redis;
    namespace fs = std::filesystem;

    const std::string path = "/tmp/test_mini_redis_aof.aof";
    fs::remove(path);

    // 1. Basic AOF append + crash replay
    {
        AOF aof(path);
        aof.append({"SET", "user", "Mayank"});
        aof.append({"SET", "temp", "gone"});
        aof.append({"DEL", "temp"});
    }
    {
        KVStore store(100);
        AOF aof(path);
        std::size_t loaded = aof.replay(store);
        assert(loaded == 1);
        assert(store.get("user").value() == "Mayank");
        assert(!store.get("temp").has_value());
    }

    // 2. BGREWRITEAOF compaction + concurrent write buffering
    fs::remove(path);
    {
        KVStore store(100);
        AOF aof(path);

        // Overwrite the same key 500 times to bloat the AOF log
        for (int i = 0; i < 500; ++i) {
            std::string val = "value_" + std::to_string(i);
            store.set("hot_key", val);
            aof.append({"SET", "hot_key", val});
        }
        store.set("ttl_key", "alive", 60);
        aof.append({"SET", "ttl_key", "alive", "EX", "60"});

        auto size_before = fs::file_size(path);
        assert(size_before > 10000);

        // Fork background rewrite
        assert(aof.start_rewrite(store));

        // Simulate a write arriving while the child process is rewriting
        store.set("during_rewrite", "preserved");
        aof.append({"SET", "during_rewrite", "preserved"});

        // Poll until child completes and atomic rename() finishes
        bool completed = false;
        for (int tries = 0; tries < 200; ++tries) {
            if (aof.poll_rewrite()) {
                completed = true;
                break;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(10));
        }
        assert(completed);
        assert(aof.rewrite_count() == 1);

        auto size_after = fs::file_size(path);
        assert(size_after < 500); // >95% log size reduction
    }

    // 3. Replay compacted AOF into a fresh KVStore and verify all live data survived
    {
        KVStore recovered(100);
        AOF aof(path);
        std::size_t loaded = aof.replay(recovered);
        assert(loaded == 3);
        assert(recovered.get("hot_key").value() == "value_499");
        assert(recovered.get("ttl_key").value() == "alive");
        assert(recovered.ttl("ttl_key") > 0);
        assert(recovered.get("during_rewrite").value() == "preserved");
    }

    fs::remove(path);
    std::cout << "[PASS] All AOF (Replay + BGREWRITEAOF fork compaction) tests passed!\n";
    return 0;
}
