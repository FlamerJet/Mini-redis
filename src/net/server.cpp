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
#include <netdb.h>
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

std::string encode_resp_array(const std::vector<std::string>& args) {
    std::string out = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& arg : args) {
        out += "$" + std::to_string(arg.size()) + "\r\n";
        out += arg;
        out += "\r\n";
    }
    return out;
}

} // namespace

Server::Server(uint16_t port, KVStore& store, AOF& aof)
    : port_(port), store_(store), aof_(aof) {}

Server::~Server() {
    stop_replication();
    for (auto& [fd, conn] : clients_) {
        ::close(fd);
    }
    clients_.clear();
    replica_fds_.clear();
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
              << " (epoll, active-ttl 10Hz, bgrewriteaof, replication)\n";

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

            if (fd == master_fd_) {
                if (ev & (EPOLLERR | EPOLLHUP)) {
                    ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, master_fd_, nullptr);
                    ::close(master_fd_);
                    master_fd_ = -1;
                    master_read_buf_.clear();
                } else if (ev & EPOLLIN) {
                    handle_master_read();
                }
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
            if (!is_replica_) {
                auto expired = store_.active_expire_cycle();
                for (const auto& key : expired) {
                    aof_.append({"DEL", key});
                    propagate_to_replicas({"DEL", key});
                }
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
        conn.write_buf += execute_command(fd, parsed.args, should_close);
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

        ssize_t n = ::send(fd, ptr, remaining, MSG_NOSIGNAL);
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
    replica_fds_.erase(fd);
}

bool Server::start_replication(const std::string& host, uint16_t port) {
    stop_replication();

    addrinfo hints{};
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;

    addrinfo* res = nullptr;
    std::string port_str = std::to_string(port);
    if (::getaddrinfo(host.c_str(), port_str.c_str(), &hints, &res) != 0 || !res) {
        return false;
    }

    int fd = ::socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (fd < 0) {
        ::freeaddrinfo(res);
        return false;
    }

    if (::connect(fd, res->ai_addr, res->ai_addrlen) < 0) {
        ::close(fd);
        ::freeaddrinfo(res);
        return false;
    }
    ::freeaddrinfo(res);

    int nodelay = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &nodelay, sizeof(nodelay));

    std::string psync = encode_resp_array({"PSYNC"});
    if (::send(fd, psync.data(), psync.size(), MSG_NOSIGNAL) != static_cast<ssize_t>(psync.size())) {
        ::close(fd);
        return false;
    }

    if (!set_nonblocking(fd)) {
        ::close(fd);
        return false;
    }

    epoll_event ev{};
    ev.events = EPOLLIN;
    ev.data.fd = fd;
    if (::epoll_ctl(epoll_fd_, EPOLL_CTL_ADD, fd, &ev) < 0) {
        ::close(fd);
        return false;
    }

    is_replica_ = true;
    master_host_ = host;
    master_port_ = port;
    master_fd_ = fd;
    master_read_buf_.clear();
    return true;
}

void Server::stop_replication() {
    if (master_fd_ >= 0) {
        if (epoll_fd_ >= 0) {
            ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, master_fd_, nullptr);
        }
        ::close(master_fd_);
        master_fd_ = -1;
    }
    is_replica_ = false;
    master_host_.clear();
    master_port_ = 0;
    master_read_buf_.clear();
}

void Server::handle_master_read() {
    char buf[4096];
    while (true) {
        ssize_t n = ::read(master_fd_, buf, sizeof(buf));
        if (n > 0) {
            master_read_buf_.append(buf, static_cast<std::size_t>(n));
        } else if (n == 0) {
            ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, master_fd_, nullptr);
            ::close(master_fd_);
            master_fd_ = -1;
            master_read_buf_.clear();
            return;
        } else {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                break;
            }
            ::epoll_ctl(epoll_fd_, EPOLL_CTL_DEL, master_fd_, nullptr);
            ::close(master_fd_);
            master_fd_ = -1;
            master_read_buf_.clear();
            return;
        }
    }

    std::size_t offset = 0;
    while (offset < master_read_buf_.size()) {
        std::string_view remaining(master_read_buf_.data() + offset, master_read_buf_.size() - offset);
        ParseResult parsed = parse_command(remaining);

        if (parsed.status == ParseStatus::Incomplete) {
            break;
        }
        if (parsed.status == ParseStatus::Error) {
            offset = master_read_buf_.size();
            break;
        }

        offset += parsed.consumed;
        if (!parsed.args.empty()) {
            apply_replicated_command(parsed.args);
        }
    }

    if (offset > 0) {
        master_read_buf_.erase(0, offset);
    }
}

void Server::apply_replicated_command(const std::vector<std::string>& args) {
    const std::string cmd = to_upper(args[0]);

    if (cmd == "SET") {
        if (args.size() == 3) {
            store_.set(args[1], args[2]);
            aof_.append({"SET", args[1], args[2]});
            ++repl_applied_commands_;
        } else if (args.size() == 5 && to_upper(args[3]) == "EX") {
            int64_t ttl_sec = 0;
            if (parse_int64(args[4], ttl_sec)) {
                store_.set(args[1], args[2], ttl_sec);
                aof_.append({"SET", args[1], args[2], "EX", args[4]});
                ++repl_applied_commands_;
            }
        }
    } else if (cmd == "DEL" && args.size() >= 2) {
        for (std::size_t i = 1; i < args.size(); ++i) {
            if (store_.del(args[i])) {
                aof_.append({"DEL", args[i]});
            }
        }
        ++repl_applied_commands_;
    } else if (cmd == "EXPIRE" && args.size() == 3) {
        int64_t ttl_sec = 0;
        if (parse_int64(args[2], ttl_sec) && store_.expire(args[1], ttl_sec)) {
            aof_.append({"EXPIRE", args[1], args[2]});
            ++repl_applied_commands_;
        }
    } else if (cmd == "FLUSHDB") {
        store_.flush();
        aof_.append({"FLUSHDB"});
        ++repl_applied_commands_;
    }
}

void Server::send_full_sync(int replica_fd) {
    auto it = clients_.find(replica_fd);
    if (it == clients_.end()) {
        return;
    }

    std::string snapshot = encode_resp_array({"FLUSHDB"});
    store_.for_each_live([&](const std::string& key,
                             const std::string& value,
                             std::optional<int64_t> rem_ttl) {
        if (rem_ttl.has_value()) {
            snapshot += encode_resp_array({"SET", key, value, "EX", std::to_string(*rem_ttl)});
        } else {
            snapshot += encode_resp_array({"SET", key, value});
        }
    });

    it->second.write_buf += snapshot;
    replica_fds_.insert(replica_fd);
}

void Server::propagate_to_replicas(const std::vector<std::string>& args) {
    if (replica_fds_.empty()) {
        return;
    }
    std::string payload = encode_resp_array(args);
    std::vector<int> targets(replica_fds_.begin(), replica_fds_.end());
    for (int rfd : targets) {
        auto it = clients_.find(rfd);
        if (it == clients_.end()) {
            replica_fds_.erase(rfd);
            continue;
        }
        it->second.write_buf += payload;
        handle_write(rfd);
    }
}

std::string Server::execute_command(int client_fd, const std::vector<std::string>& args, bool& should_close) {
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

    if (cmd == "REPLICAOF") {
        if (args.size() != 3) {
            return encode_error("ERR wrong number of arguments for 'REPLICAOF'");
        }
        if (to_upper(args[1]) == "NO" && to_upper(args[2]) == "ONE") {
            stop_replication();
            return encode_simple_string("OK");
        }
        int64_t port = 0;
        if (!parse_int64(args[2], port) || port <= 0 || port > 65535) {
            return encode_error("ERR invalid master port");
        }
        if (!start_replication(args[1], static_cast<uint16_t>(port))) {
            return encode_error("ERR failed to connect to master " + args[1] + ":" + args[2]);
        }
        return encode_simple_string("OK");
    }

    if (cmd == "PSYNC") {
        send_full_sync(client_fd);
        return "";
    }

    // Enforce read-only mode on replicas for all write commands
    if (is_replica_ && (cmd == "SET" || cmd == "DEL" || cmd == "EXPIRE" || cmd == "FLUSHDB")) {
        return encode_error("READONLY You can't write against a read only replica.");
    }

    if (cmd == "SET") {
        if (args.size() == 3) {
            store_.set(args[1], args[2]);
            aof_.append({"SET", args[1], args[2]});
            propagate_to_replicas({"SET", args[1], args[2]});
            return encode_simple_string("OK");
        }
        if (args.size() == 5 && to_upper(args[3]) == "EX") {
            int64_t ttl_sec = 0;
            if (!parse_int64(args[4], ttl_sec)) {
                return encode_error("ERR value is not an integer or out of range");
            }
            store_.set(args[1], args[2], ttl_sec);
            aof_.append({"SET", args[1], args[2], "EX", args[4]});
            propagate_to_replicas({"SET", args[1], args[2], "EX", args[4]});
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
                propagate_to_replicas({"DEL", args[i]});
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
            propagate_to_replicas({"EXPIRE", args[1], args[2]});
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
        propagate_to_replicas({"FLUSHDB"});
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
            "role:" + std::string(is_replica_ ? "slave" : "master") + "\r\n" +
            "connected_slaves:" + std::to_string(replica_fds_.size()) + "\r\n" +
            "keys:" + std::to_string(store_.size()) + "\r\n" +
            "volatile_keys:" + std::to_string(store_.volatile_count()) + "\r\n" +
            "expired_keys:" + std::to_string(store_.expired_count()) + "\r\n" +
            "evictions:" + std::to_string(store_.eviction_count()) + "\r\n" +
            "aof_rewrite_in_progress:" + std::string(aof_.is_rewriting() ? "1" : "0") + "\r\n" +
            "aof_rewrites:" + std::to_string(aof_.rewrite_count()) + "\r\n" +
            "connected_clients:" + std::to_string(clients_.size()) + "\r\n";
        if (is_replica_) {
            info += "master_host:" + master_host_ + "\r\n";
            info += "master_port:" + std::to_string(master_port_) + "\r\n";
            info += "master_link_status:" + std::string(master_fd_ >= 0 ? "up" : "down") + "\r\n";
            info += "repl_applied_commands:" + std::to_string(repl_applied_commands_) + "\r\n";
        }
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
