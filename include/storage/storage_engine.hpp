#pragma once

#include <cstddef>
#include <filesystem>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

#include "storage/memtable.hpp"
#include "storage/wal.hpp"

namespace kv {
namespace storage {

// Thread-safe key-value storage engine: a sorted MemTable with optional Write-Ahead Log
// (WAL) persistence. Every write goes to the WAL first, then to the MemTable, under one
// mutex, so the WAL's record order always matches the order the MemTable applied them.
// All public methods may be called concurrently from any thread.
class StorageEngine {
public:
    // Pure in-memory constructor (no disk persistence).
    StorageEngine() = default;

    // Persistent constructor backed by a Write-Ahead Log at `wal_path`.
    // If `wal_path` is non-empty, opens/creates the WAL and replays existing records
    // on startup to rebuild the MemTable.
    explicit StorageEngine(const std::filesystem::path& wal_path,
                           SyncPolicy policy = SyncPolicy::EveryWrite);

    ~StorageEngine() = default;

    StorageEngine(const StorageEngine&) = delete;
    StorageEngine& operator=(const StorageEngine&) = delete;
    StorageEngine(StorageEngine&&) = delete;
    StorageEngine& operator=(StorageEngine&&) = delete;

    // Inserts or overwrites the value for `key` (writes to the WAL first if enabled).
    // If the write fails, throws and leaves the in-memory state unchanged.
    void set(const std::string& key, const std::string& value);

    // Returns a copy of the value for `key`, or std::nullopt if absent or deleted.
    std::optional<std::string> get(const std::string& key) const;

    // Deletes `key` (writes to the WAL first if enabled and the key exists).
    // Returns true if the key existed. If the write fails, throws and changes nothing.
    bool del(const std::string& key);

    // Explicitly flushes the WAL to disk if WAL is enabled.
    void sync();

    // Number of live keys (deleted keys are not counted).
    std::size_t size() const;

    // Returns true if backed by a Write-Ahead Log.
    bool has_wal() const noexcept { return wal_ != nullptr; }

private:
    mutable std::mutex mutex_;
    std::unique_ptr<Wal> wal_;
    MemTable memtable_;
};

}  // namespace storage
}  // namespace kv
