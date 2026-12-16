#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace mini_redis {

class KVStore;
class AOF;

class Server {
public:
    Server(uint16_t port, KVStore& store, AOF& aof);
    ~Server();

    bool run();
    void stop();

private:
    struct Connection {
        int fd;
        std::string read_buf;
        std::string write_buf;
        std::size_t write_offset = 0;
        bool close_after_write = false;
    };

    bool set_nonblocking(int fd) const;
    bool setup_listener();
    bool update_epoll_events(int fd, uint32_t events);

    void accept_clients();
    void handle_read(int fd);
    void handle_write(int fd);
    void close_client(int fd);

    // Replication helpers
    bool start_replication(const std::string& host, uint16_t port);
    void stop_replication();
    void handle_master_read();
    void propagate_to_replicas(const std::vector<std::string>& args);
    void apply_replicated_command(const std::vector<std::string>& args);
    void send_full_sync(int replica_fd);

    std::string execute_command(int client_fd, const std::vector<std::string>& args, bool& should_close);

    uint16_t port_;
    KVStore& store_;
    AOF& aof_;

    int listen_fd_ = -1;
    int epoll_fd_ = -1;
    std::atomic<bool> running_{false};

    std::unordered_map<int, Connection> clients_;

    // Primary state: connected replica sockets
    std::unordered_set<int> replica_fds_;

    // Replica state: upstream primary connection
    bool is_replica_ = false;
    std::string master_host_;
    uint16_t master_port_ = 0;
    int master_fd_ = -1;
    std::string master_read_buf_;
    std::size_t repl_applied_commands_ = 0;
};

} // namespace mini_redis
