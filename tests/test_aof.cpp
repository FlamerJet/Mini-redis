#include "storage/aof.hpp"
#include "storage/kv_store.hpp"

#include <cassert>
#include <cstdio>
#include <iostream>

int main() {
    const std::string test_file = "test_recovery.aof";
    std::remove(test_file.c_str());

    // 1. Simulate server running and logging writes to disk
    {
        mini_redis::AOF aof(test_file);
        assert(aof.append({"SET", "user", "Mayank"}));
        assert(aof.append({"SET", "bio", "hello world\nline 2"}));
        assert(aof.append({"SET", "temp", "delete_me"}));
        assert(aof.append({"DEL", "temp"}));
        assert(aof.append({"SET", "session", "abc123", "EX", "60"}));
    } // AOF closes here -> simulating server shutdown/crash

    // 2. Simulate fresh server boot with an empty KVStore
    mini_redis::KVStore recovered_store(100);
    mini_redis::AOF aof(test_file);
    assert(aof.replay(recovered_store));

    // 3. Verify exact state was restored
    assert(recovered_store.get("user").value() == "Mayank");
    assert(recovered_store.get("bio").value() == "hello world\nline 2");
    assert(!recovered_store.get("temp").has_value());
    assert(recovered_store.get("session").value() == "abc123");
    assert(recovered_store.ttl("session") > 0);

    std::remove(test_file.c_str());
    std::cout << "[PASS] All AOF persistence & crash-recovery tests passed!\n";
    return 0;
}
