#include "network/text_protocol.hpp"

#include <cstddef>

namespace kv {
namespace network {

namespace {

bool is_blank(char c) {
    return c == ' ' || c == '\t' || c == '\r';
}

std::string_view trim_left(std::string_view s) {
    std::size_t i = 0;
    while (i < s.size() && is_blank(s[i])) {
        ++i;
    }
    return s.substr(i);
}

std::string_view trim_right(std::string_view s) {
    std::size_t n = s.size();
    while (n > 0 && is_blank(s[n - 1])) {
        --n;
    }
    return s.substr(0, n);
}

// Splits off the first blank-delimited token of `s` (which must already be
// left-trimmed). Returns the token and stores the remainder, left-trimmed, in `rest`.
std::string_view next_token(std::string_view s, std::string_view& rest) {
    std::size_t end = 0;
    while (end < s.size() && !is_blank(s[end])) {
        ++end;
    }
    rest = trim_left(s.substr(end));
    return s.substr(0, end);
}

// ASCII-only case-insensitive comparison against an upper-case keyword.
bool equals_keyword(std::string_view token, std::string_view upper_keyword) {
    if (token.size() != upper_keyword.size()) {
        return false;
    }
    for (std::size_t i = 0; i < token.size(); ++i) {
        char c = token[i];
        if (c >= 'a' && c <= 'z') {
            c = static_cast<char>(c - 'a' + 'A');
        }
        if (c != upper_keyword[i]) {
            return false;
        }
    }
    return true;
}

// Parses "<key>" with no trailing arguments allowed (GET / DELETE).
ParseResult parse_single_key(CommandType type, std::string_view args, const char* usage) {
    std::string_view rest;
    std::string_view key = next_token(args, rest);
    if (key.empty()) {
        return ParseError{usage};
    }
    if (!rest.empty()) {
        return ParseError{std::string("Too many arguments. ") + usage};
    }
    return Command{type, std::string(key), std::string()};
}

}  // namespace

std::optional<ParseResult> parse_text_command(std::string_view line) {
    std::string_view trimmed = trim_right(trim_left(line));
    if (trimmed.empty()) {
        return std::nullopt;
    }

    std::string_view args;
    std::string_view verb = next_token(trimmed, args);

    if (equals_keyword(verb, "SET")) {
        constexpr const char* kUsage = "Usage: SET key value";
        std::string_view value;
        std::string_view key = next_token(args, value);
        // `value` is the rest of the line: may contain inner spaces, never
        // has leading/trailing blanks (both ends were trimmed above).
        if (key.empty() || value.empty()) {
            return ParseError{kUsage};
        }
        return Command{CommandType::Set, std::string(key), std::string(value)};
    }
    if (equals_keyword(verb, "GET")) {
        return parse_single_key(CommandType::Get, args, "Usage: GET key");
    }
    if (equals_keyword(verb, "DELETE")) {
        return parse_single_key(CommandType::Delete, args, "Usage: DELETE key");
    }
    return ParseError{"Unknown command"};
}

std::string format_text_response(const Response& response) {
    switch (response.status) {
        case ResponseStatus::Ok:
            // GET returns the value; SET / DELETE return no payload.
            return response.payload.empty() ? std::string("OK\n") : response.payload + "\n";
        case ResponseStatus::NotFound:
            return "NOT_FOUND\n";
        case ResponseStatus::Error:
            return "ERROR: " + response.payload + "\n";
    }
    return "ERROR: Internal error\n";  // Unreachable for valid enum values.
}

}  // namespace network
}  // namespace kv
