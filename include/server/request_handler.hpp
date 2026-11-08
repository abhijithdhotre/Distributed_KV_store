#pragma once

#include "common/command.hpp"
#include "storage/storage_engine.hpp"

namespace kv {
namespace server {

// Executes protocol-independent Commands against the storage engine.
//
// This is the "Request Handler" layer from docs/architecture.md. In later
// phases it is where commands are routed through Raft instead of being
// applied directly to local storage.
//
// Thread-safe: the underlying StorageEngine is thread-safe and this class
// holds no mutable state of its own.
class RequestHandler {
public:
    explicit RequestHandler(storage::StorageEngine& engine) : engine_(engine) {}

    Response execute(const Command& command);

private:
    storage::StorageEngine& engine_;
};

}  // namespace server
}  // namespace kv
