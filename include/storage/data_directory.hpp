#pragma once

#include <cstdint>
#include <filesystem>
#include <optional>
#include <vector>

#include "common/unique_fd.hpp"

namespace kv {
namespace storage {

// Layout of the directory that holds one server's data:
//
//   LOCK            held by the running server
//   MANIFEST        which SSTables are valid, and which WALs are still needed
//   wal-000007.log  one write-ahead log per MemTable
//   sst-000005.sst  one SSTable per flushed MemTable, or the result of merging several
//
// WALs and SSTables share one sequence of numbers, so no number is ever used twice. Among WALs,
// a higher number is newer. Among SSTables it need not be: a merged one has a high number but
// old data. Only the manifest knows their order.
std::filesystem::path wal_path(const std::filesystem::path& dir, std::uint64_t number);
std::filesystem::path sstable_path(const std::filesystem::path& dir, std::uint64_t number);

struct DataFiles {
    std::vector<std::uint64_t> wals;      // Ascending.
    std::vector<std::uint64_t> sstables;  // Ascending.
};

// Finds the WALs and SSTables in `dir`. Other files are ignored.
DataFiles list_data_files(const std::filesystem::path& dir);

// Keeps other servers out of a data directory for as long as it exists. Two servers sharing
// one would delete each other's files. The kernel releases the lock if the process dies.
class DirectoryLock {
public:
    // Throws std::runtime_error if the directory is already locked.
    explicit DirectoryLock(const std::filesystem::path& dir);

private:
    UniqueFd fd_;
};

// The durable list of what the database consists of. Files it does not mention are leftovers
// of an interrupted flush or compaction. Replacing the manifest is what commits either one:
// before that a restart uses the WAL or the unmerged SSTables, after it the new SSTable.
struct Manifest {
    // WALs with a smaller number are fully contained in the SSTables below.
    std::uint64_t log_number = 0;
    // Numbers of the valid SSTables, newest first: the order in which reads search them.
    std::vector<std::uint64_t> sstables;

    bool operator==(const Manifest&) const = default;
};

// Returns std::nullopt if there is no manifest. Throws std::runtime_error if it is corrupted.
std::optional<Manifest> load_manifest(const std::filesystem::path& dir);

// Atomically replaces the manifest and syncs it. Throws like replace_file_atomically():
// after ReplaceOutcomeUnknown, a restart may see either the old or the new manifest.
void commit_manifest(const std::filesystem::path& dir, const Manifest& manifest);

}  // namespace storage
}  // namespace kv
