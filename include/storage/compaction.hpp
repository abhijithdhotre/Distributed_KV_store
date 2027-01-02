#pragma once

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>

#include "storage/sstable.hpp"

namespace kv {
namespace storage {

// Compaction merges several SSTables into one that keeps only the newest entry of each key.
// This file decides which tables to merge and merges them; the StorageEngine runs it in the
// background and puts the result in place of its inputs.

struct TableSize {
    std::uint64_t entries = 0;
    std::uint64_t bytes = 0;
};

// Consecutive tables in a list ordered from newest to oldest.
struct CompactionRange {
    std::size_t first = 0;
    std::size_t count = 0;

    bool operator==(const CompactionRange&) const = default;
};

// Merging fewer tables than this rewrites a lot of data to get rid of few files.
inline constexpr std::size_t kMinCompactionTables = 4;

// Chooses the tables to merge next, given the sizes of all tables from newest to oldest.
// Returns std::nullopt if they are fine as they are. Only neighbours are ever chosen: merging
// around a table in between would lose track of which entries are newer than that table's.
//
// Space rule: merge everything once the newer tables together hold at least half as many
// entries as the oldest one, or as many bytes. An entry can make at most one entry of the
// oldest table obsolete, so this keeps dead data in proportion to live data.
//
// Count rule: otherwise, merge a group in which each next older table is at most twice as large
// as all newer ones in the group together. Data is then only rewritten along with a similar
// amount of other data, so each entry is rewritten a logarithmic number of times, and the
// tables that are left grow quickly with age, so there are only a few of them.
std::optional<CompactionRange> pick_compaction(std::span<const TableSize> tables);

class CompactionCancelled : public std::runtime_error {
public:
    CompactionCancelled() : std::runtime_error("The compaction was cancelled") {}
};

// Merges `tables`, ordered from newest to oldest, into a new SSTable at `output`. Returns its
// number of entries; if that is 0, no file is created.
//
// `drop_tombstones` may only be set if no older table exists than the ones given: otherwise
// the deleted keys could reappear with the values those older tables still hold.
//
// Keeps one block per input in memory. Throws if an input is damaged or the output can't be
// written, and CompactionCancelled soon after `cancelled` becomes true. In all of these cases
// `output` is deleted; the inputs are never changed.
std::uint64_t merge_sstables(std::span<const std::shared_ptr<const SSTable>> tables,
                             bool drop_tombstones, const std::filesystem::path& output,
                             const std::atomic<bool>& cancelled);

}  // namespace storage
}  // namespace kv
