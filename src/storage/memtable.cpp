#include "storage/memtable.hpp"

#include <utility>

namespace kv {
namespace storage {

// In put() and remove(), the only step that can throw is try_emplace() allocating a new
// node, and it leaves the map unchanged when it does. Every later step is non-throwing,
// and the counters are updated only after try_emplace() succeeds.

void MemTable::put(std::string key, std::string value) {
    const std::size_t key_size = key.size();
    const std::size_t value_size = value.size();

    // A newly inserted entry starts without a value, exactly like a tombstone.
    auto [it, inserted] = entries_.try_emplace(std::move(key));
    if (inserted) {
        approximate_bytes_ += key_size + kEntryOverhead;
    }
    if (it->second.has_value()) {
        approximate_bytes_ -= it->second->size();  // Overwrite: the old value's bytes go away.
    } else {
        ++live_count_;  // A new key, or a tombstone coming back to life.
    }
    it->second = std::move(value);
    approximate_bytes_ += value_size;
}

void MemTable::remove(std::string key) {
    const std::size_t key_size = key.size();

    // Unknown keys get a tombstone too: from Phase 5 on, the key may exist on disk.
    auto [it, inserted] = entries_.try_emplace(std::move(key));
    if (inserted) {
        approximate_bytes_ += key_size + kEntryOverhead;
        return;
    }
    if (it->second.has_value()) {
        approximate_bytes_ -= it->second->size();
        --live_count_;
        it->second.reset();
    }
}

MemTable::Lookup MemTable::get(std::string_view key, std::string* value_out) const {
    auto it = entries_.find(key);
    if (it == entries_.end()) {
        return Lookup::Absent;
    }
    if (!it->second.has_value()) {
        return Lookup::Deleted;
    }
    if (value_out != nullptr) {
        *value_out = *it->second;
    }
    return Lookup::Found;
}

}  // namespace storage
}  // namespace kv
