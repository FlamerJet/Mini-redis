#include "protocol/resp.hpp"

#include <cassert>
#include <iostream>

int main() {
    using namespace mini_redis;

    // 1. Standard RESP2 SET command
    std::string raw = "*3\r\n$3\r\nSET\r\n$4\r\nname\r\n$6\r\nMayank\r\n";
    auto res = parse_command(raw);
    assert(res.status == ParseStatus::Complete);
    assert(res.args.size() == 3);
    assert(res.args[0] == "SET");
    assert(res.args[1] == "name");
    assert(res.args[2] == "Mayank");
    assert(res.consumed == raw.size());

    // 2. Partial TCP packet -> Incomplete
    auto partial = parse_command("*3\r\n$3\r\nSET\r\n$4\r\nna");
    assert(partial.status == ParseStatus::Incomplete);
    assert(partial.consumed == 0);

    // 3. Pipelined commands (2 commands in 1 TCP buffer)
    std::string pipe = "*1\r\n$4\r\nPING\r\n*2\r\n$3\r\nGET\r\n$1\r\na\r\n";
    auto p1 = parse_command(pipe);
    assert(p1.status == ParseStatus::Complete);
    assert(p1.args.size() == 1 && p1.args[0] == "PING");

    auto p2 = parse_command(std::string_view(pipe).substr(p1.consumed));
    assert(p2.status == ParseStatus::Complete);
    assert(p2.args.size() == 2 && p2.args[0] == "GET" && p2.args[1] == "a");
    assert(p1.consumed + p2.consumed == pipe.size());

    // 4. Inline command
    auto inl = parse_command("PING\r\n");
    assert(inl.status == ParseStatus::Complete);
    assert(inl.args.size() == 1 && inl.args[0] == "PING");

    // 5. Malformed command -> Error
    auto bad = parse_command("*2\r\n!bad\r\n");
    assert(bad.status == ParseStatus::Error);

    // 6. Encoders
    assert(encode_simple_string("OK") == "+OK\r\n");
    assert(encode_error("ERR unknown") == "-ERR unknown\r\n");
    assert(encode_integer(42) == ":42\r\n");
    assert(encode_bulk_string(std::string("hi")) == "$2\r\nhi\r\n");
    assert(encode_bulk_string(std::nullopt) == "$-1\r\n");

    std::cout << "[PASS] All RESP2 protocol tests passed!\n";
    return 0;
}
