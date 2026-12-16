#include "storage/aof.hpp"
#include "storage/kv_store.hpp"

#include <cstddef>
#include <cstdint>

namespace mini_redis {

namespace {

bool read_crlf_line(std::ifstream& in, std::string& line) {
    if (!std::getline(in, line)) {
        return false;
    }
    if (!line.empty() && line.back() == '\r') {
        line.pop_back();
    }
    return true;
}

} // namespace

AOF::AOF(const std::string& filename)
    : filename_(filename),
      out_(filename, std::ios::app | std::ios::binary) {}

AOF::~AOF() {
    if (out_.is_open()) {
        out_.flush();
        out_.close();
    }
}

bool AOF::append(const std::vector<std::string>& args) {
    if (!out_.is_open() || args.empty()) {
        return false;
    }

    out_ << '*' << args.size() << "\r\n";
    for (const auto& arg : args) {
        out_ << '$' << arg.size() << "\r\n";
        out_.write(arg.data(), static_cast<std::streamsize>(arg.size()));
        out_ << "\r\n";
    }
    out_.flush();
    return out_.good();
}

bool AOF::replay(KVStore& store) const {
    std::ifstream in(filename_, std::ios::binary);
    if (!in.is_open()) {
        // Fresh start: no AOF file exists yet
        return true;
    }

    std::string line;
    while (read_crlf_line(in, line)) {
        if (line.empty()) {
            continue;
        }
        if (line[0] != '*') {
            return false;
        }

        std::size_t count = 0;
        try {
            count = std::stoull(line.substr(1));
        } catch (...) {
            return false;
        }

        std::vector<std::string> args;
        args.reserve(count);

        for (std::size_t i = 0; i < count; ++i) {
            if (!read_crlf_line(in, line) || line.empty() || line[0] != '$') {
                return false;
            }

            std::size_t len = 0;
            try {
                len = std::stoull(line.substr(1));
            } catch (...) {
                return false;
            }

            std::string arg(len, '\0');
            if (!in.read(arg.data(), static_cast<std::streamsize>(len))) {
                return false;
            }

            char crlf[2];
            if (!in.read(crlf, 2) || crlf[0] != '\r' || crlf[1] != '\n') {
                return false;
            }
            args.push_back(std::move(arg));
        }

        if (args.empty()) {
            continue;
        }

        const std::string& cmd = args[0];
        if (cmd == "SET" && args.size() == 3) {
            store.set(args[1], args[2]);
        } else if (cmd == "SET" && args.size() == 5 && args[3] == "EX") {
            store.set(args[1], args[2], std::stoll(args[4]));
        } else if (cmd == "DEL" && args.size() == 2) {
            store.del(args[1]);
        } else if (cmd == "EXPIRE" && args.size() == 3) {
            store.expire(args[1], std::stoll(args[2]));
        } else if (cmd == "FLUSHDB" && args.size() == 1) {
            store.flush();
        }
    }

    return true;
}

} // namespace mini_redis
