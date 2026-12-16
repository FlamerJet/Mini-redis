#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

namespace mini_redis {

enum class ParseStatus {
    Complete,
    Incomplete,
    Error
};

struct ParseResult {
    ParseStatus status = ParseStatus::Incomplete;
    std::vector<std::string> args;
    std::size_t consumed = 0; // Exact bytes consumed from input buffer (enables pipelining)
};

// Parses one RESP2 Array command (or inline command) from a raw TCP byte buffer
ParseResult parse_command(std::string_view input);

// RESP2 Encoders (server -> client responses)
std::string encode_simple_string(std::string_view msg);
std::string encode_error(std::string_view msg);
std::string encode_integer(int64_t value);
std::string encode_bulk_string(const std::optional<std::string>& value);

} // namespace mini_redis
