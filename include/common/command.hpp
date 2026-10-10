#pragma once

#include <string>

namespace kv {

// Protocol-independent representation of a client request.
// Produced by a protocol decoder (text protocol in Phase 1, binary in Phase 2)
// and consumed by the RequestHandler.
enum class CommandType { Set, Get, Delete };

struct Command {
    CommandType type;
    std::string key;
    std::string value;  // Only meaningful for CommandType::Set.
};

// Protocol-independent result of executing a Command.
enum class ResponseStatus { Ok, NotFound, Error };

struct Response {
    ResponseStatus status;
    std::string payload;  // Value for a successful GET, message for Error, empty otherwise.
};

}  // namespace kv
