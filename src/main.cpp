#include "net/server.hpp"
#include "storage/aof.hpp"
#include "storage/kv_store.hpp"

#include <csignal>
#include <cstdint>
#include <iostream>
#include <string>

namespace {
mini_redis::Server* g_server = nullptr;

void handle_signal(int) {
    if (g_server) {
        g_server->stop();
    }
}
} // namespace

int main(int argc, char* argv[]) {
    uint16_t port = 6379;
    std::size_t max_keys = 100000;
    std::string aof_file = "appendonly.aof";

    for (int i = 1; i + 1 < argc; i += 2) {
        std::string flag = argv[i];
        std::string val = argv[i + 1];
        if (flag == "--port") {
            port = static_cast<uint16_t>(std::stoul(val));
        } else if (flag == "--max-keys") {
            max_keys = std::stoull(val);
        } else if (flag == "--aof") {
            aof_file = val;
        }
    }

    std::signal(SIGPIPE, SIG_IGN);
    std::signal(SIGINT, handle_signal);
    std::signal(SIGTERM, handle_signal);

    mini_redis::KVStore store(max_keys);
    mini_redis::AOF aof(aof_file);

    if (!aof.replay(store)) {
        std::cerr << "Failed to replay AOF file: " << aof_file << "\n";
        return 1;
    }
    std::cout << "Loaded " << store.size() << " keys from " << aof_file << "\n";

    mini_redis::Server server(port, store, aof);
    g_server = &server;

    if (!server.run()) {
        return 1;
    }

    std::cout << "mini-redis shut down cleanly.\n";
    return 0;
}
