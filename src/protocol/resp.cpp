#include "protocol/resp.hpp"

#include <charconv>

namespace mini_redis {

namespace {

bool parse_uint(std::string_view sv, std::size_t& out) {
    if (sv.empty()) {
        return false;
    }
    const char* begin = sv.data();
    const char* end = sv.data() + sv.size();
    auto [ptr, ec] = std::from_chars(begin, end, out);
    return ec == std::errc{} && ptr == end;
}

ParseResult parse_inline(std::string_view input) {
    auto crlf = input.find("\r\n");
    if (crlf == std::string_view::npos) {
        return {ParseStatus::Incomplete, {}, 0};
    }

    std::string_view line = input.substr(0, crlf);
    std::vector<std::string> args;
    std::size_t pos = 0;

    while (pos < line.size()) {
        while (pos < line.size() && line[pos] == ' ') {
            ++pos;
        }
        if (pos >= line.size()) {
            break;
        }
        std::size_t start = pos;
        while (pos < line.size() && line[pos] != ' ') {
            ++pos;
        }
        args.emplace_back(line.substr(start, pos - start));
    }

    return {ParseStatus::Complete, std::move(args), crlf + 2};
}

} // namespace

ParseResult parse_command(std::string_view input) {
    if (input.empty()) {
        return {ParseStatus::Incomplete, {}, 0};
    }

    // Fallback for plain-text inline commands (e.g., "PING\r\n")
    if (input[0] != '*') {
        return parse_inline(input);
    }

    std::size_t pos = 0;
    auto line_end = input.find("\r\n", pos);
    if (line_end == std::string_view::npos) {
        return {ParseStatus::Incomplete, {}, 0};
    }

    std::size_t arg_count = 0;
    if (!parse_uint(input.substr(1, line_end - 1), arg_count) || arg_count == 0) {
        return {ParseStatus::Error, {}, 0};
    }

    pos = line_end + 2;
    std::vector<std::string> args;
    args.reserve(arg_count);

    for (std::size_t i = 0; i < arg_count; ++i) {
        if (pos >= input.size()) {
            return {ParseStatus::Incomplete, {}, 0};
        }
        if (input[pos] != '$') {
            return {ParseStatus::Error, {}, 0};
        }

        auto len_end = input.find("\r\n", pos);
        if (len_end == std::string_view::npos) {
            return {ParseStatus::Incomplete, {}, 0};
        }

        std::size_t bulk_len = 0;
        if (!parse_uint(input.substr(pos + 1, len_end - (pos + 1)), bulk_len)) {
            return {ParseStatus::Error, {}, 0};
        }

        pos = len_end + 2;
        if (input.size() - pos < bulk_len + 2) {
            return {ParseStatus::Incomplete, {}, 0};
        }

        if (input[pos + bulk_len] != '\r' || input[pos + bulk_len + 1] != '\n') {
            return {ParseStatus::Error, {}, 0};
        }

        args.emplace_back(input.substr(pos, bulk_len));
        pos += bulk_len + 2;
    }

    return {ParseStatus::Complete, std::move(args), pos};
}

std::string encode_simple_string(std::string_view msg) {
    return "+" + std::string(msg) + "\r\n";
}

std::string encode_error(std::string_view msg) {
    return "-" + std::string(msg) + "\r\n";
}

std::string encode_integer(int64_t value) {
    return ":" + std::to_string(value) + "\r\n";
}

std::string encode_bulk_string(const std::optional<std::string>& value) {
    if (!value.has_value()) {
        return "$-1\r\n";
    }
    return "$" + std::to_string(value->size()) + "\r\n" + *value + "\r\n";
}

} // namespace mini_redis
