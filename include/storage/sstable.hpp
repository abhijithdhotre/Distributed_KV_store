#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "common/unique_fd.hpp"
#include "storage/bloom_filter.hpp"
#include "storage/memtable.hpp"

namespace kv {
namespace storage {

// SSTable: an immutable file of entries sorted by key, written from one full MemTable or by
// merging older SSTables.
//
//   [data block]...  [Bloom filter]  [index]  [footer]
//
// Every part except the footer is followed by the CRC32 of its bytes. Integers are big-endian.
//
//   Data block: entries in key order. A block is closed once it holds kTargetBlockSize bytes,
//               so an entry larger than that gets a block of its own.
//     entry:    type (1: 0x01 value, 0x02 tombstone) | key_len (4) | value_len (4) | key | value
//   Filter:     the bits of a BloomFilter holding every key, tombstones included.
//   Index:      for each data block: key_len (4) | offset (8) | size (4) | last key in the block
//   Footer:     filter_offset (8) | filter_size (8) | index_offset (8) | index_size (8) |
//               entry_count (8) | version (4) | CRC32 of the preceding fields (4) | magic (8)
//
// Sizes exclude the CRC32. Keys are ordered by unsigned byte value, exactly like the MemTable.
inline constexpr std::size_t kTargetBlockSize = 4 * 1024;
inline constexpr std::size_t kSSTableFooterSize = 56;
// While writing, sync this often. One huge fsync() at the end would hold up the WAL's.
inline constexpr std::uint64_t kSyncInterval = 8 * 1024 * 1024;
inline constexpr std::uint32_t kSSTableVersion = 1;
inline constexpr std::uint64_t kSSTableMagic = 0x4B565353'5441424CULL;  // "KVSSTABL"

struct BlockHandle {
    std::string last_key;
    std::uint64_t offset = 0;
    std::uint32_t size = 0;  // Without the trailing CRC32.
};

// Writes one SSTable: add() every entry in key order, then finish().
// If anything throws, the file is incomplete and the caller should delete it.
class SSTableBuilder {
public:
    // Creates the file. Throws std::system_error if it already exists. `expected_entries`
    // determines the size of the Bloom filter and should not be exceeded.
    SSTableBuilder(const std::filesystem::path& path, std::uint64_t expected_entries);

    // Adds an entry; std::nullopt is a tombstone. Throws std::logic_error unless `key` is
    // greater than every key added before.
    void add(std::string_view key, std::optional<std::string_view> value);

    // Writes the remaining parts and syncs the file and its directory.
    void finish();

    std::uint64_t entry_count() const noexcept { return entry_count_; }

private:
    void finish_block();
    void write_with_crc(const std::vector<std::uint8_t>& bytes);

    std::filesystem::path path_;
    BloomFilter filter_;  // Before fd_: if there is no memory for it, no file is left behind.
    UniqueFd fd_;
    std::uint64_t offset_ = 0;
    std::uint64_t synced_offset_ = 0;
    std::vector<std::uint8_t> block_;
    std::string last_key_;
    std::uint64_t entry_count_ = 0;
    std::vector<BlockHandle> index_;
};

// Writes every entry of `table`, tombstones included, to a new SSTable at `path`.
// On failure, deletes the incomplete file and rethrows.
void write_sstable(const std::filesystem::path& path, const MemTable& table);

// Reads one SSTable. The index and the Bloom filter stay in memory; data blocks are read from
// the file (in practice, usually from the OS page cache) on every lookup.
//
// Corruption is always reported by throwing std::runtime_error, never by treating a key as
// absent: the caller would then go on to an older table and return a stale value.
//
// Thread-safe: nothing changes after construction.
class SSTable {
public:
    // Opens the file and verifies its footer, index and filter. Data blocks are verified
    // whenever they are read.
    explicit SSTable(const std::filesystem::path& path);

    // Same contract as MemTable::get().
    MemTable::Lookup get(std::string_view key, std::string* value_out = nullptr) const;

    // As above, for a caller that looks one key up in many tables and hashes it only once.
    MemTable::Lookup get(std::string_view key, std::uint64_t key_hash,
                         std::string* value_out) const;

    // Steps through the entries in key order, holding one block in memory. Throws like get().
    // The table must outlive it.
    class Iterator {
    public:
        explicit Iterator(const SSTable& table);  // At the first entry.

        Iterator(Iterator&&) = default;
        Iterator& operator=(Iterator&&) = default;
        Iterator(const Iterator&) = delete;  // key() and value() point into block_.
        Iterator& operator=(const Iterator&) = delete;

        bool valid() const noexcept { return valid_; }  // False once past the last entry.
        void next();                                    // Requires valid().

        // Require valid(); the results are only usable until next().
        std::string_view key() const noexcept { return key_; }
        std::optional<std::string_view> value() const noexcept { return value_; }

    private:
        const SSTable* table_;
        std::size_t next_block_ = 0;
        std::vector<std::uint8_t> block_;
        std::span<const std::uint8_t> rest_;  // The part of block_ after the current entry.
        bool valid_ = false;
        std::string_view key_;
        std::optional<std::string_view> value_;  // std::nullopt = tombstone.
    };

    // Calls fn for every entry in key order; the value is std::nullopt for a tombstone.
    // The arguments are only valid during the call.
    using EntryFn = std::function<void(std::string_view, std::optional<std::string_view>)>;
    void for_each(const EntryFn& fn) const;

    std::uint64_t entry_count() const noexcept { return entry_count_; }
    std::uint64_t file_bytes() const noexcept { return file_bytes_; }
    const std::filesystem::path& path() const noexcept { return path_; }

private:
    std::vector<std::uint8_t> read_verified(std::uint64_t offset, std::uint64_t size) const;
    void load_index(const std::vector<std::uint8_t>& bytes, std::uint64_t data_end);
    [[noreturn]] void throw_corrupt(const std::string& what) const;

    std::filesystem::path path_;
    UniqueFd fd_;
    std::uint64_t file_bytes_ = 0;
    std::uint64_t entry_count_ = 0;
    std::vector<BlockHandle> index_;
    std::optional<BloomFilter> filter_;  // Always set once constructed.
};

}  // namespace storage
}  // namespace kv
