#pragma once

#include <fstream>
#include <string>
#include <vector>

namespace mini_redis {

class KVStore;

class AOF {
public:
    explicit AOF(const std::string& filename);
    ~AOF();

    // Appends one command (e.g., {"SET", "k", "v"}) in RESP2 format
    bool append(const std::vector<std::string>& args);

    // Reads the AOF file from disk and replays all commands into `store`
    bool replay(KVStore& store) const;

private:
    std::string filename_;
    std::ofstream out_;
};

} // namespace mini_redis
