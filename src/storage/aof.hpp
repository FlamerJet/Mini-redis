#pragma once

#include <cstddef>
#include <fstream>
#include <string>
#include <sys/types.h>
#include <vector>

namespace mini_redis {

class KVStore;

class AOF {
public:
    explicit AOF(const std::string& filename);
    ~AOF();

    void append(const std::vector<std::string>& args);
    std::size_t replay(KVStore& store);

    // Forks a child process (CoW) to write a compacted snapshot of live keys.
    // Returns false if a rewrite is already in progress or fork() fails.
    bool start_rewrite(const KVStore& store);

    // Non-blocking poll (waitpid WNOHANG). When the child finishes, merges
    // buffered concurrent writes, fsyncs, and atomically rename()s the AOF.
    // Returns true on the tick a rewrite completes and swaps in.
    bool poll_rewrite();

    bool is_rewriting() const { return rewrite_pid_ > 0; }
    std::size_t rewrite_count() const { return rewrite_count_; }
    const std::string& path() const { return filename_; }

private:
    static std::string encode_resp_array(const std::vector<std::string>& args);
    static bool write_all(int fd, const char* data, std::size_t len);
    void open_append();

    std::string filename_;
    std::ofstream file_;

    pid_t rewrite_pid_ = -1;
    std::string temp_filename_;
    std::string rewrite_buffer_;
    std::size_t rewrite_count_ = 0;
};

} // namespace mini_redis
