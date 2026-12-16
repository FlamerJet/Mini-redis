#include "storage/aof.hpp"
#include "protocol/resp.hpp"
#include "storage/kv_store.hpp"

#include <algorithm>
#include <cctype>
#include <cerrno>
#include <cstdio>
#include <fcntl.h>
#include <iostream>
#include <sstream>
#include <sys/wait.h>
#include <unistd.h>

namespace mini_redis {

namespace {

std::string to_upper(std::string s) {
    std::transform(s.begin(), s.end(), s.begin(), [](unsigned char c) {
        return static_cast<char>(std::toupper(c));
    });
    return s;
}

} // namespace

AOF::AOF(const std::string& filename) : filename_(filename) {
    open_append();
}

AOF::~AOF() {
    if (file_.is_open()) {
        file_.flush();
        file_.close();
    }
}

void AOF::open_append() {
    if (file_.is_open()) {
        file_.close();
    }
    file_.open(filename_, std::ios::out | std::ios::app | std::ios::binary);
}

std::string AOF::encode_resp_array(const std::vector<std::string>& args) {
    std::string out = "*" + std::to_string(args.size()) + "\r\n";
    for (const auto& arg : args) {
        out += "$" + std::to_string(arg.size()) + "\r\n";
        out += arg;
        out += "\r\n";
    }
    return out;
}

bool AOF::write_all(int fd, const char* data, std::size_t len) {
    std::size_t written = 0;
    while (written < len) {
        ssize_t n = ::write(fd, data + written, len - written);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        written += static_cast<std::size_t>(n);
    }
    return true;
}

void AOF::append(const std::vector<std::string>& args) {
    if (args.empty()) {
        return;
    }
    std::string encoded = encode_resp_array(args);
    if (file_.is_open()) {
        file_.write(encoded.data(), static_cast<std::streamsize>(encoded.size()));
        file_.flush();
    }
    if (rewrite_pid_ > 0) {
        rewrite_buffer_ += encoded;
    }
}

std::size_t AOF::replay(KVStore& store) {
    std::ifstream in(filename_, std::ios::in | std::ios::binary);
    if (!in.is_open()) {
        return 0;
    }

    std::ostringstream ss;
    ss << in.rdbuf();
    std::string content = ss.str();

    std::size_t offset = 0;
    while (offset < content.size()) {
        std::string_view remaining(content.data() + offset, content.size() - offset);
        ParseResult parsed = parse_command(remaining);
        if (parsed.status == ParseStatus::Incomplete || parsed.status == ParseStatus::Error) {
            break;
        }
        offset += parsed.consumed;
        if (parsed.args.empty()) {
            continue;
        }

        const std::string cmd = to_upper(parsed.args[0]);
        if (cmd == "SET") {
            if (parsed.args.size() == 3) {
                store.set(parsed.args[1], parsed.args[2]);
            } else if (parsed.args.size() == 5 && to_upper(parsed.args[3]) == "EX") {
                try {
                    int64_t ttl = std::stoll(parsed.args[4]);
                    store.set(parsed.args[1], parsed.args[2], ttl);
                } catch (...) {
                }
            }
        } else if (cmd == "DEL" && parsed.args.size() >= 2) {
            for (std::size_t i = 1; i < parsed.args.size(); ++i) {
                store.del(parsed.args[i]);
            }
        } else if (cmd == "EXPIRE" && parsed.args.size() == 3) {
            try {
                int64_t ttl = std::stoll(parsed.args[2]);
                store.expire(parsed.args[1], ttl);
            } catch (...) {
            }
        } else if (cmd == "FLUSHDB") {
            store.flush();
        }
    }

    return store.size();
}

bool AOF::start_rewrite(const KVStore& store) {
    if (rewrite_pid_ > 0) {
        return false;
    }

    // Flush streams before fork() so the child does not inherit buffered output
    if (file_.is_open()) {
        file_.flush();
    }
    std::cout.flush();
    std::cerr.flush();

    pid_t pid = ::fork();
    if (pid < 0) {
        return false;
    }

    if (pid == 0) {
        // Child process: write compacted snapshot of live keys using CoW memory
        std::string tmp = filename_ + ".rewrite." + std::to_string(::getpid());
        int fd = ::open(tmp.c_str(), O_WRONLY | O_CREAT | O_TRUNC, 0644);
        if (fd < 0) {
            ::_exit(1);
        }

        bool ok = true;
        store.for_each_live([&](const std::string& key,
                                const std::string& value,
                                std::optional<int64_t> rem_ttl) {
            if (!ok) {
                return;
            }
            std::string line;
            if (rem_ttl.has_value()) {
                line = encode_resp_array({"SET", key, value, "EX", std::to_string(*rem_ttl)});
            } else {
                line = encode_resp_array({"SET", key, value});
            }
            if (!write_all(fd, line.data(), line.size())) {
                ok = false;
            }
        });

        if (ok && ::fsync(fd) != 0) {
            ok = false;
        }
        ::close(fd);
        ::_exit(ok ? 0 : 1);
    }

    // Parent process: track child and begin buffering concurrent writes
    rewrite_pid_ = pid;
    temp_filename_ = filename_ + ".rewrite." + std::to_string(pid);
    rewrite_buffer_.clear();
    return true;
}

bool AOF::poll_rewrite() {
    if (rewrite_pid_ <= 0) {
        return false;
    }

    int status = 0;
    pid_t res = ::waitpid(rewrite_pid_, &status, WNOHANG);
    if (res == 0) {
        return false; // Child still running
    }

    rewrite_pid_ = -1;
    if (res < 0 || !WIFEXITED(status) || WEXITSTATUS(status) != 0) {
        ::unlink(temp_filename_.c_str());
        temp_filename_.clear();
        rewrite_buffer_.clear();
        return false;
    }

    // Append writes that arrived while the child was snapshotting, then fsync
    int fd = ::open(temp_filename_.c_str(), O_WRONLY | O_APPEND);
    if (fd < 0) {
        ::unlink(temp_filename_.c_str());
        temp_filename_.clear();
        rewrite_buffer_.clear();
        return false;
    }

    bool ok = true;
    if (!rewrite_buffer_.empty()) {
        ok = write_all(fd, rewrite_buffer_.data(), rewrite_buffer_.size());
    }
    if (ok && ::fsync(fd) != 0) {
        ok = false;
    }
    ::close(fd);

    if (!ok) {
        ::unlink(temp_filename_.c_str());
        temp_filename_.clear();
        rewrite_buffer_.clear();
        return false;
    }

    // Close old AOF stream, atomically swap new file in, and reopen for appends
    if (file_.is_open()) {
        file_.flush();
        file_.close();
    }

    if (::rename(temp_filename_.c_str(), filename_.c_str()) != 0) {
        ::unlink(temp_filename_.c_str());
        open_append();
        temp_filename_.clear();
        rewrite_buffer_.clear();
        return false;
    }

    open_append();
    temp_filename_.clear();
    rewrite_buffer_.clear();
    ++rewrite_count_;
    return true;
}

} // namespace mini_redis
