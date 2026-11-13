#pragma once

#include <cstddef>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <string_view>

namespace kv {
namespace storage {

// Sorted in-memory table holding the most recent writes (Phase 4).
//
// * Keys are ordered by unsigned byte value, like memcmp() (std::string's own ordering).
//   On-disk tables (Phase 5) must use exactly this order, or their binary searches miss keys.
// * A delete is stored as a tombstone -- an entry with no value -- instead of erasing the key.
//   Once older data lives on disk (Phase 5), the tombstone is what keeps it hidden.
// * An empty value is a real value and is distinct from a tombstone.
//
// Exception safety: if put() or remove() throws (only std::bad_alloc is possible), the
// table and its counters are unchanged.
//
// Not thread-safe: the owning StorageEngine serializes all access.
class MemTable {
public:
    enum class Lookup {
        Found,    // The key has a value.
        Deleted,  // The key has a tombstone: callers must stop here, not search older data.
        Absent    // The table knows nothing about the key.
    };

    // Approximate bookkeeping cost of one entry beyond its key and value bytes:
    // the std::map node (~104 bytes with libstdc++) plus allocator overhead.
    static constexpr std::size_t kEntryOverhead = 128;

    // Inserts or overwrites the value for `key`, replacing a tombstone if there is one.
    void put(std::string key, std::string value);

    // Records a tombstone for `key`, whether or not the table currently holds the key.
    void remove(std::string key);

    // Looks up `key`. On Lookup::Found, copies the value into `*value_out` if non-null.
    Lookup get(std::string_view key, std::string* value_out = nullptr) const;

    // Approximate memory held: key bytes + value bytes + kEntryOverhead for every entry,
    // tombstones included. Phase 5 will flush the table to disk when this grows too large.
    std::size_t approximate_bytes() const noexcept { return approximate_bytes_; }

    // Number of keys that have a value (tombstones excluded).
    std::size_t live_count() const noexcept { return live_count_; }

    // Number of entries, tombstones included.
    std::size_t entry_count() const noexcept { return entries_.size(); }

    // Calls fn(const std::string& key, const std::optional<std::string>& value) for every
    // entry in key order; `value` is std::nullopt for a tombstone. Phase 5 flushes with this.
    template <typename Fn>
    void for_each(Fn&& fn) const {
        for (const auto& [key, value] : entries_) {
            fn(key, value);
        }
    }

private:
    // std::less<> allows lookups by std::string_view without building a std::string.
    std::map<std::string, std::optional<std::string>, std::less<>> entries_;
    std::size_t approximate_bytes_ = 0;
    std::size_t live_count_ = 0;
};

}  // namespace storage
}  // namespace kv
