#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>
#include <unordered_map>
#include <vector>

namespace mini_redis {

class KVStore;
class AOF;

class Server {
public:
    Server(uint16_t port, KVStore& store, AOF& aof);
    ~Server();

    // Starts the epoll event loop; runs until stop() is called
    bool run();
    void stop();

private:
    struct Connection {
        int fd = -1;
        std::string read_buf;
        std::string write_buf;
        std::size_t write_offset = 0;
        bool close_after_write = false;
    };

    bool setup_listener();
    bool set_nonblocking(int fd) const;
    bool update_epoll_events(int fd, uint32_t events);

    void accept_clients();
    void handle_read(int fd);
    void handle_write(int fd);
    void close_client(int fd);

    std::string execute_command(const std::vector<std::string>& args, bool& should_close);

    uint16_t port_;
    KVStore& store_;
    AOF& aof_;

    int listen_fd_ = -1;
    int epoll_fd_ = -1;
    std::atomic<bool> running_{false};
    std::unordered_map<int, Connection> clients_;
};

} // namespace mini_redis
