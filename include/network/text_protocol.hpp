#pragma once

#include <optional>
#include <string>
#include <string_view>
#include <variant>

#include "common/command.hpp"

namespace kv {
namespace network {

// Phase 1 human-readable text protocol. See docs/protocol.md for the grammar.

struct ParseError {
    std::string message;  // Human-readable reason, sent back as "ERROR: <message>".
};

using ParseResult = std::variant<Command, ParseError>;

// Parses ONE request line. The line must not contain the terminating '\n';
// a trailing '\r' (from "\r\n" line endings) is tolerated.
//
// Returns std::nullopt for blank / whitespace-only lines, which are ignored
// (no response is sent for them).
std::optional<ParseResult> parse_text_command(std::string_view line);

// Serializes a Response as a single '\n'-terminated line.
std::string format_text_response(const Response& response);

}  // namespace network
}  // namespace kv
