#include "net/server.hpp"
#include "protocol/resp.hpp"
#include "storage/aof.hpp"
#include "storage/kv_store.hpp"

#include <algorithm>
#include <array>
#include <cctype>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <fcntl.h>
#include <iostream>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <sys/epoll.h>
#include <sys/socket.h>
#include <unistd.h>

namespace mini_redis {

namespace {

std::string to_upper(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) {
        return static_cast<char>(std::toupper(c));
    });
    return s;
}

bool parse_int64(const std::string& s, int64_t& out) {
    try {
        std::size_t idx = 0;
        out = std::stoll(s, &idx);
        return idx == s.size();
    } catch (...) {
        return false;
    }
}

} // namespace

Server::Server(uint16_t port, KVStore& store, AOF& aof)
    : port_(port), store_(store), aof_(aof) {}

Server::~Server() {
    for (auto& [fd, conn] : clients_) {
        ::close(fd);
    }
    clients_.clear();
    if (listen_fd_ >= 0) {
        ::close(listen_fd_);
    }
    if (epoll_fd_ >= 0) {
        ::close(epoll_fd_);
    }
}

bool Server::set_nonblocking(int fd) const {
    int flags = ::fcntl(fd, F_GETFL, 0);
    if (flags < 0) {
        return false;
    }
    return ::fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

bool Server::setup_listener() {
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        std::cerr << "socket() failed: " << std::strerror(errno) << "\n";
        return false;
    }

    int opt = 1;
    ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    if (!set_nonblocking(listen_fd_)) {
        std::cerr << "fcntl(O_NONBLOCK) failed\n";
        return false;
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(port_);

    if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        std::cerr << "bind() failed on port " << port_ << ": " << std::strerror(errno) << "\n";
        return false;
    }

    if (::listen(listen_fd_, SOMAXCONN) < 0) {
        std::cerr << "listen() failed: " << std::strerror(errno) << "\n";
        return false;
    }

    epoll_fd_ = ::epoll_create1(0);
    if (epoll_fd_ < 0) {
        std::cerr << "epoll_create1() failed: " << std::strerror(errno) << "\n";
        return false;
    }

    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.fd = listen_fd_;
    if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, listen_fd_, &ev) < 0) {
        std::cerr << "epoll_ctl(ADD listen_fd) failed\n";
        return false;
    }

    return true;
}

bool Server::update_epoll_events(int fd, uint32_t events) {
    epoll_event ev{};
    ev.events = events;
    ev.data.fd = fd;
    return ::epoll_ctl(epoll_fd_, EPOLL_CTL_MOD, fd, &ev) == 0;
}

bool Server::run() {
    if (!setup_listener()) {
        return false;
    }

    running_ = true;
    std::cout << "mini-redis listening on 0.0.0.0:" << port_
              << " (epoll, single-threaded, active-ttl 10Hz, bgrewriteaof)\n";

    std::array<epoll_event, 128> events{};
    auto last_tick = std::chrono::steady_clock::now();

    while (running_) {
        int n = ::epoll_wait(epoll_fd_, events.data(), static_cast<int>(events.size()), 100);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            std::cerr << "epoll_wait() error: " << std::strerror(errno) << "\n";
            break;
        }

        for (int i = 0; i < n; ++i) {
            int fd = events[i].data.fd;
            uint32_t ev = events[i].events;

            if (fd == listen_fd_) {
                accept_clients();
                continue;
            }

            if (ev & (EPOLLERR | EPOLLHUP)) {
                close_client(fd);
                continue;
            }

            if (ev & EPOLLIN) {
                handle_read(fd);
            }

            if ((ev & EPOLLOUT) && clients_.contains(fd)) {
                handle_write(fd);
            }
        }

        // 10 Hz background maintenance: active TTL sweep + BGREWRITEAOF child reaping
        auto now = std::chrono::steady_clock::now();
        if (now - last_tick >= std::chrono::milliseconds(100)) {
            auto expired = store_.active_expire_cycle();
            for (const auto& key : expired) {
                aof_.append({"DEL", key});
            }
            if (aof_.poll_rewrite()) {
                std::cout << "Background AOF rewrite completed and swapped atomically.\n";
            }
            last_tick = now;
        }
    }

    return true;
}

void Server::stop() {
    running_ = false;
}

void Server::accept_clients() {
    while (true) {
        sockaddr_in client_addr{};
        socklen_t client_len = sizeof(client_addr);
        int client_fd = ::accept(listen_fd_, reinterpret_cast<sockaddr*>(&client_addr), &client_len);

        if (client_fd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            std::cerr << "accept() error: " << std::strerror(errno) << "\n";
            break;
        }

        if (!set_nonblocking(client_fd)) {
            ::close(client_fd);
            continue;
        }

        int nodelay = 1;
        ::setsockopt(client_fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));

        epoll_event ev{};
        ev.events = EPOLLIN;
        ev.data.fd = client_fd;
        if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, client_fd, &ev) < 0) {
            ::close(client_fd);
            continue;
        }

        clients_.emplace(client_fd, Connection{client_fd, {}, {}, 0, false});
    }
}

void Server::handle_read(int fd) {
    auto it = clients_.find(fd);
    if (it == clients_.end()) {
        return;
    }
    Connection& conn = it->second;

    char buf[4096];
    while (true) {
        ssize_t n = ::read(fd, buf, sizeof(buf));
        if (n > 0) {
            conn.read_buf.append(buf, static_cast<std::size_t>(n));
        } else if (n == 0) {
            close_client(fd);
            return;
        } else {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            close_client(fd);
            return;
        }
    }

    std::size_t offset = 0;
    while (offset < conn.read_buf.size()) {
        std::string_view remaining(conn.read_buf.data() + offset, conn.read_buf.size() - offset);
        ParseResult parsed = parse_command(remaining);

        if (parsed.status == ParseStatus::Incomplete) {
            break;
        }
        if (parsed.status == ParseStatus::Error) {
            conn.write_buf += encode_error("ERR protocol error");
            conn.close_after_write = true;
            offset = conn.read_buf.size();
            break;
        }

        offset += parsed.consumed;
        if (parsed.args.empty()) {
            continue;
        }

        bool should_close = false;
        conn.write_buf += execute_command(parsed.args, should_close);
        if (should_close) {
            conn.close_after_write = true;
            break;
        }
    }

    if (offset > 0) {
        conn.read_buf.erase(0, offset);
    }

    if (conn.write_offset < conn.write_buf.size()) {
        handle_write(fd);
    }
}

void Server::handle_write(int fd) {
    auto it = clients_.find(fd);
    if (it == clients_.end()) {
        return;
    }
    Connection& conn = it->second;

    while (conn.write_offset < conn.write_buf.size()) {
        const char* ptr = conn.write_buf.data() + conn.write_offset;
        std::size_t remaining = conn.write_buf.size() - conn.write_offset;

        ssize_t n = ::write(fd, ptr, remaining);
        if (n > 0) {
            conn.write_offset += static_cast<std::size_t>(n);
        } else if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            update_epoll_events(fd, EPOLLIN | EPOLLOUT);
            return;
        } else {
            close_client(fd);
            return;
        }
    }

    conn.write_buf.clear();
    conn.write_offset = 0;

    if (conn.close_after_write) {
        close_client(fd);
        return;
    }

    update_epoll_events(fd, EPOLLIN);
}

void Server::close_client(int fd) {
    ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, fd, nullptr);
    ::close(fd);
    clients_.erase(fd);
}

std::string Server::execute_command(const std::vector<std::string>& args, bool& should_close) {
    const std::string cmd = to_upper(args[0]);

    if (cmd == "PING") {
        if (args.size() == 1) {
            return encode_simple_string("PONG");
        }
        return encode_bulk_string(args[1]);
    }

    if (cmd == "ECHO") {
        if (args.size() != 2) {
            return encode_error("ERR wrong number of arguments for 'ECHO'");
        }
        return encode_bulk_string(args[1]);
    }

    if (cmd == "SET") {
        if (args.size() == 3) {
            store_.set(args[1], args[2]);
            aof_.append({"SET", args[1], args[2]});
            return encode_simple_string("OK");
        }
        if (args.size() == 5 && to_upper(args[3]) == "EX") {
            int64_t ttl_sec = 0;
            if (!parse_int64(args[4], ttl_sec)) {
                return encode_error("ERR value is not an integer or out of range");
            }
            store_.set(args[1], args[2], ttl_sec);
            aof_.append({"SET", args[1], args[2], "EX", args[4]});
            return encode_simple_string("OK");
        }
        return encode_error("ERR syntax error");
    }

    if (cmd == "GET") {
        if (args.size() != 2) {
            return encode_error("ERR wrong number of arguments for 'GET'");
        }
        return encode_bulk_string(store_.get(args[1]));
    }

    if (cmd == "DEL") {
        if (args.size() < 2) {
            return encode_error("ERR wrong number of arguments for 'DEL'");
        }
        int64_t deleted = 0;
        for (std::size_t i = 1; i < args.size(); ++i) {
            if (store_.del(args[i])) {
                aof_.append({"DEL", args[i]});
                ++deleted;
            }
        }
        return encode_integer(deleted);
    }

    if (cmd == "EXISTS") {
        if (args.size() != 2) {
            return encode_error("ERR wrong number of arguments for 'EXISTS'");
        }
        return encode_integer(store_.exists(args[1]) ? 1 : 0);
    }

    if (cmd == "EXPIRE") {
        if (args.size() != 3) {
            return encode_error("ERR wrong number of arguments for 'EXPIRE'");
        }
        int64_t ttl_sec = 0;
        if (!parse_int64(args[2], ttl_sec)) {
            return encode_error("ERR value is not an integer or out of range");
        }
        bool ok = store_.expire(args[1], ttl_sec);
        if (ok) {
            aof_.append({"EXPIRE", args[1], args[2]});
        }
        return encode_integer(ok ? 1 : 0);
    }

    if (cmd == "TTL") {
        if (args.size() != 2) {
            return encode_error("ERR wrong number of arguments for 'TTL'");
        }
        return encode_integer(store_.ttl(args[1]));
    }

    if (cmd == "DBSIZE") {
        return encode_integer(static_cast<int64_t>(store_.size()));
    }

    if (cmd == "FLUSHDB") {
        store_.flush();
        aof_.append({"FLUSHDB"});
        return encode_simple_string("OK");
    }

    if (cmd == "BGREWRITEAOF") {
        if (aof_.start_rewrite(store_)) {
            return encode_simple_string("Background append only file rewriting started");
        }
        return encode_error("ERR Background append only file rewriting already in progress");
    }

    if (cmd == "INFO") {
        std::string info =
            "keys:" + std::to_string(store_.size()) + "\r\n" +
            "volatile_keys:" + std::to_string(store_.volatile_count()) + "\r\n" +
            "expired_keys:" + std::to_string(store_.expired_count()) + "\r\n" +
            "evictions:" + std::to_string(store_.eviction_count()) + "\r\n" +
            "aof_rewrite_in_progress:" + std::string(aof_.is_rewriting() ? "1" : "0") + "\r\n" +
            "aof_rewrites:" + std::to_string(aof_.rewrite_count()) + "\r\n" +
            "connected_clients:" + std::to_string(clients_.size()) + "\r\n";
        return encode_bulk_string(info);
    }

    if (cmd == "COMMAND") {
        return "*0\r\n";
    }

    if (cmd == "QUIT") {
        should_close = true;
        return encode_simple_string("OK");
    }

    return encode_error("ERR unknown command '" + args[0] + "'");
}

} // namespace mini_redis
