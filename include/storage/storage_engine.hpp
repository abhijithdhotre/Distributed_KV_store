#pragma once

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "storage/data_directory.hpp"
#include "storage/memtable.hpp"
#include "storage/sstable.hpp"
#include "storage/wal.hpp"

namespace kv {
namespace storage {

// Points in a flush at which a crash leaves the disk in a different state.
enum class FlushStep {
    Started,            // Nothing written yet.
    TableWritten,       // The SSTable is on disk, but the manifest does not list it.
    ManifestCommitted,  // The SSTable is valid; the WAL is still there.
    WalDeleted          // Done.
};

struct StorageOptions {
    // Directory for the WALs, SSTables and manifest; created if missing.
    // Empty = keep everything in memory only.
    std::filesystem::path data_dir = {};

    SyncPolicy sync_policy = SyncPolicy::EveryWrite;

    // Once the MemTable or its WAL reaches this size, the MemTable is flushed to an SSTable.
    // Up to two MemTables exist at a time, so memory use is about twice this.
    std::size_t memtable_bytes = 64 * 1024 * 1024;

    // How long to wait before retrying a failed flush (e.g. when the disk is full).
    std::chrono::milliseconds flush_retry_delay{1000};

    // For tests only: called by the flush thread after each step.
    std::function<void(FlushStep)> on_flush_step = {};
};

// Thread-safe key-value storage engine: a log-structured merge tree without compaction yet.
//
// Every write goes to the write-ahead log (WAL) and then to the MemTable, under one mutex, so
// the WAL's record order always matches the order the MemTable applied them. When the MemTable
// is full it becomes read-only, a new MemTable with its own WAL takes over, and a background
// thread writes the old one to an immutable SSTable and then deletes its WAL.
//
// Reads go from newest to oldest -- active MemTable, MemTable being flushed, SSTables -- and
// stop at the first value or tombstone. SSTables are read without holding the mutex.
//
// All public methods may be called concurrently from any thread.
class StorageEngine {
public:
    // Memory-only engine: nothing is written to disk.
    StorageEngine() : StorageEngine(StorageOptions{}) {}

    // Opens (or creates) the database in `options.data_dir` and recovers its contents.
    // Throws if the directory is in use by another engine or if its files are damaged.
    explicit StorageEngine(StorageOptions options);

    // Waits for a flush in progress. Data still in memory is recovered from the WAL.
    ~StorageEngine();

    StorageEngine(const StorageEngine&) = delete;
    StorageEngine& operator=(const StorageEngine&) = delete;
    StorageEngine(StorageEngine&&) = delete;
    StorageEngine& operator=(StorageEngine&&) = delete;

    // Inserts or overwrites the value for `key`. If the write fails, throws and leaves the
    // in-memory state unchanged. May wait for a flush if two MemTables are full.
    void set(const std::string& key, const std::string& value);

    // Returns a copy of the value for `key`, or std::nullopt if absent or deleted.
    // Throws if an SSTable cannot be read, rather than return an older value.
    std::optional<std::string> get(const std::string& key) const;

    // Deletes `key` and returns true, or returns false if it does not exist.
    // If the write fails, throws and changes nothing.
    bool del(const std::string& key);

    // Syncs the WAL to disk. Only useful with SyncPolicy::Manual.
    void sync();

    // Writes everything that is in memory to an SSTable and waits for it. Throws if the flush
    // fails; the data then stays in memory and in the WAL. Does nothing without a data_dir.
    void flush();

    // Number of live keys. For tests and diagnostics: once SSTables exist, this reads all of
    // them, since only a full merge can tell which entries are hidden by newer ones.
    std::size_t size() const;

    // Number of SSTables that reads may have to search.
    std::size_t sstable_count() const;

    // Returns true if the data survives a restart.
    bool is_persistent() const noexcept { return !options_.data_dir.empty(); }

private:
    // A MemTable together with the WAL that can rebuild it.
    struct Generation {
        MemTable table;
        std::unique_ptr<Wal> wal;  // Null without a data_dir, and for a recovered old MemTable.
        std::uint64_t number = 0;  // Number of that WAL.
    };
    using SSTables = std::vector<std::shared_ptr<const SSTable>>;  // Newest first.

    // Recovery; called by the constructor only.
    void recover();
    void load_or_create_manifest();
    void replay_wals();
    std::shared_ptr<Generation> new_generation();

    // The following require mutex_ to be held; those taking `lock` may release it to wait.
    bool active_is_full() const;
    bool make_room(std::unique_lock<std::mutex>& lock);
    void wait_for_flush(std::unique_lock<std::mutex>& lock);
    void rotate();
    MemTable::Lookup get_from_memory(std::string_view key) const;

    static MemTable::Lookup get_from_sstables(const SSTables& tables, std::string_view key,
                                              std::string* value_out);

    // Run on the flush thread, without the mutex.
    void flush_loop();
    void flush_generation(const Generation& generation);
    void delete_obsolete_wals() noexcept;
    void report_step(FlushStep step) const;

    const StorageOptions options_;
    std::optional<DirectoryLock> directory_lock_;

    mutable std::mutex mutex_;
    std::condition_variable flush_requested_;  // flushing_ was set, or stopping_.
    std::condition_variable flush_finished_;   // A flush succeeded or failed.

    // Guarded by mutex_. The objects behind flushing_ and sstables_ never change, so a reader
    // copies the pointers and then uses them without the mutex.
    std::shared_ptr<Generation> active_;
    std::shared_ptr<const Generation> flushing_;  // Null if no flush is pending.
    std::shared_ptr<const SSTables> sstables_ = std::make_shared<const SSTables>();
    std::uint64_t next_number_ = 1;
    std::string flush_error_;  // Why flushing_ could not be flushed yet; empty if not tried.
    bool stopping_ = false;

    Manifest manifest_;  // Used by the constructor, then by the flush thread only.
    std::thread flush_thread_;
};

}  // namespace storage
}  // namespace kv
