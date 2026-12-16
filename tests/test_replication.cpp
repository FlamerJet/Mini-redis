#include "net/server.hpp"
#include "storage/aof.hpp"
#include "storage/kv_store.hpp"

#include <arpa/inet.h>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <iostream>
#include <netinet/in.h>
#include <string>
#include <sys/socket.h>
#include <thread>
#include <unistd.h>
#include <vector>

#define REQUIRE(cond)                                                              \
    do {                                                                           \
        if (!(cond)) {                                                             \
            std::cerr << "[FAIL] " << __FILE__ << ":" << __LINE__                  \
                      << " assertion failed: " #cond "\n";                         \
            std::exit(1);                                                          \
        }                                                                          \
    } while (0)

namespace {

std::string send_cmd(uint16_t port, const std::vector<std::string>& args) {
    int fd = ::socket(AF_INET, SOCK_STREAM, 0);
    REQUIRE(fd >= 0);

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    ::inet_pton(AF_INET, "127.0.0.1", &addr.sin_addr);

    int rc = ::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
    REQUIRE(rc == 0);

    std::string req = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& a : args) {
        req += "$" + std::to_string(a.size()) + "\r\n" + a + "\r\n";
    }
    ssize_t sent = ::send(fd, req.data(), req.size(), 0);
    REQUIRE(sent == static_cast<ssize_t>(req.size()));

    char buf[4096];
    ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
    ::close(fd);
    REQUIRE(n > 0);
    return std::string(buf, static_cast<std::size_t>(n));
}

} // namespace

int main() {
    using namespace mini_redis;
    namespace fs = std::filesystem;

    const std::string primary_aof = "/tmp/test_repl_primary.aof";
    const std::string replica_aof = "/tmp/test_repl_replica.aof";
    fs::remove(primary_aof);
    fs::remove(replica_aof);

    KVStore primary_store(1000);
    AOF primary_log(primary_aof);
    Server primary(16379, primary_store, primary_log);

    KVStore replica_store(1000);
    AOF replica_log(replica_aof);
    Server replica(16380, replica_store, replica_log);

    std::thread t_primary([&] { primary.run(); });
    std::thread t_replica([&] { replica.run(); });
    std::this_thread::sleep_for(std::chrono::milliseconds(150));

    // 1. Seed primary BEFORE replication starts (tests full PSYNC snapshot)
    REQUIRE(send_cmd(16379, {"SET", "initial", "snapshot_val"}) == "+OK\r\n");

    // 2. Attach replica to primary
    REQUIRE(send_cmd(16380, {"REPLICAOF", "127.0.0.1", "16379"}) == "+OK\r\n");
    std::this_thread::sleep_for(std::chrono::milliseconds(100));

    REQUIRE(send_cmd(16380, {"GET", "initial"}) == "$12\r\nsnapshot_val\r\n");

    // 3. Stream live writes and deletes from primary to replica
    REQUIRE(send_cmd(16379, {"SET", "live", "streamed"}) == "+OK\r\n");
    std::this_thread::sleep_for(std::chrono::milliseconds(80));
    REQUIRE(send_cmd(16380, {"GET", "live"}) == "$8\r\nstreamed\r\n");

    REQUIRE(send_cmd(16379, {"DEL", "initial"}) == ":1\r\n");
    std::this_thread::sleep_for(std::chrono::milliseconds(80));
    REQUIRE(send_cmd(16380, {"GET", "initial"}) == "$-1\r\n");

    // 4. Verify replica rejects direct writes (READONLY)
    std::string ro = send_cmd(16380, {"SET", "illegal", "write"});
    REQUIRE(ro.find("-READONLY") == 0);

    // 5. Promote replica to primary (failover) and verify writes succeed
    REQUIRE(send_cmd(16380, {"REPLICAOF", "NO", "ONE"}) == "+OK\r\n");
    REQUIRE(send_cmd(16380, {"SET", "promoted", "master"}) == "+OK\r\n");
    REQUIRE(send_cmd(16380, {"GET", "promoted"}) == "$6\r\nmaster\r\n");

    primary.stop();
    replica.stop();
    t_primary.join();
    t_replica.join();

    fs::remove(primary_aof);
    fs::remove(replica_aof);

    std::cout << "[PASS] All Primary-Replica Replication (PSYNC + Stream + READONLY + Failover) tests passed!\n";
    return 0;
}
