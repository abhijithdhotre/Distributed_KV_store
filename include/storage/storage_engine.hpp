#pragma once

#include <atomic>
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

#include "storage/compaction.hpp"
#include "storage/data_directory.hpp"
#include "storage/file_io.hpp"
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

// The same for a compaction.
enum class CompactionStep {
    Started,            // Nothing written yet.
    TableWritten,       // The merged SSTable is on disk, but the manifest does not list it.
    ManifestCommitted,  // The merged SSTable has replaced its inputs, which still exist.
    InputsDeleted       // Done.
};

struct StorageOptions {
    // Directory for the WALs, SSTables and manifest; created if missing.
    // Empty = keep everything in memory only.
    std::filesystem::path data_dir = {};

    SyncPolicy sync_policy = SyncPolicy::EveryWrite;

    // Once the MemTable or its WAL reaches this size, the MemTable is flushed to an SSTable.
    // Up to two MemTables exist at a time, so memory use is about twice this.
    std::size_t memtable_bytes = 64 * 1024 * 1024;

    // How long to wait before retrying a failed flush or compaction (e.g. when the disk is
    // full). For compactions, which are costly to repeat, it doubles each time up to a minute.
    std::chrono::milliseconds retry_delay{1000};

    // For tests only: called by the flush or compaction thread after each step.
    std::function<void(FlushStep)> on_flush_step = {};
    std::function<void(CompactionStep)> on_compaction_step = {};
};

struct StorageStats {
    std::size_t sstables = 0;         // SSTables that reads may have to search...
    std::uint64_t sstable_bytes = 0;  // ...and the size of their files.

    // Written to SSTables since the engine was opened. Their sum divided by the first is how
    // often an entry was written to an SSTable on average.
    std::uint64_t bytes_flushed = 0;
    std::uint64_t bytes_compacted = 0;
};

// Thread-safe key-value storage engine: a log-structured merge tree.
//
// Every write goes to the write-ahead log (WAL) and then to the MemTable, under one mutex, so
// the WAL's record order always matches the order the MemTable applied them. When the MemTable
// is full it becomes read-only, a new MemTable with its own WAL takes over, and a background
// thread writes the old one to an immutable SSTable and then deletes its WAL.
//
// A second background thread merges SSTables (see compaction.hpp), so that reads only have to
// search a few, and overwritten and deleted entries do not take up disk space forever.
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

    // Waits for a flush in progress; a compaction is abandoned. Data still in memory is
    // recovered from the WAL.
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

    // Flushes, then merges all SSTables into one without any overwritten or deleted entries,
    // and waits for it. Throws if that fails; nothing is lost then. Not needed in normal use,
    // since compactions start by themselves. Does nothing without a data_dir.
    void compact();

    // Number of live keys. For tests and diagnostics: once SSTables exist, this reads all of
    // them, since only a full merge can tell which entries are hidden by newer ones.
    std::size_t size() const;

    StorageStats stats() const;
    std::size_t sstable_count() const { return stats().sstables; }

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
    bool full_compaction_pending() const;
    std::optional<CompactionRange> choose_compaction() const;

    static MemTable::Lookup get_from_sstables(const SSTables& tables, std::string_view key,
                                              std::string* value_out);

    void stop_threads() noexcept;
    void delete_wals_before(std::uint64_t log_number) noexcept;

    // Run on the flush thread, without mutex_.
    void flush_loop();
    void flush_generation(const Generation& generation);

    // Run on the compaction thread, without mutex_.
    void compaction_loop();
    void compact_tables(const SSTables& inputs, bool includes_oldest);

    // Both require manifest_mutex_ to be held.
    void require_known_manifest() const;
    void commit(Manifest manifest);

    const StorageOptions options_;
    std::optional<DirectoryLock> directory_lock_;

    // Held while the flush or the compaction thread changes the set of SSTables, from reading
    // the current one until the new one is durable and published. Clients never wait for it.
    // Locked before mutex_ if both are needed.
    std::mutex manifest_mutex_;
    Manifest manifest_;  // Lists the same tables as sstables_, in the same order.
    std::optional<ReplaceOutcomeUnknown> manifest_failure_;  // If set, no more changes.

    mutable std::mutex mutex_;
    std::condition_variable flush_requested_;       // flushing_ was set, or stopping_.
    std::condition_variable flush_finished_;        // A flush succeeded or failed.
    std::condition_variable compaction_requested_;  // New SSTable, full_requested_ or stopping_.
    std::condition_variable compaction_finished_;   // A compaction succeeded or failed.

    // Guarded by mutex_. The objects behind flushing_ and sstables_ never change, so a reader
    // copies the pointers and then uses them without the mutex. sstables_ is only replaced
    // while manifest_mutex_ is held as well.
    std::shared_ptr<Generation> active_;
    std::shared_ptr<const Generation> flushing_;  // Null if no flush is pending.
    std::shared_ptr<const SSTables> sstables_ = std::make_shared<const SSTables>();
    std::uint64_t next_number_ = 1;
    std::string flush_error_;  // Why flushing_ could not be flushed yet; empty if not tried.
    std::uint64_t bytes_flushed_ = 0;
    std::uint64_t bytes_compacted_ = 0;

    // Calls of compact() are numbered. A full compaction covers every call made before it
    // started; these are the newest calls covered by a successful and by a failed one.
    std::uint64_t full_requested_ = 0;
    std::uint64_t full_succeeded_ = 0;
    std::uint64_t full_failed_ = 0;
    std::string compaction_error_;  // Of the last failed compaction.

    std::atomic<bool> stopping_{false};  // Set under mutex_, but a merge checks it without.

    std::thread flush_thread_;
    std::thread compaction_thread_;
};

}  // namespace storage
}  // namespace kv
