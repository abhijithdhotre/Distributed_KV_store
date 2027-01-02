#include "storage/compaction.hpp"

#include <unistd.h>

#include <algorithm>
#include <string_view>
#include <vector>

namespace kv {
namespace storage {

std::optional<CompactionRange> pick_compaction(std::span<const TableSize> tables) {
    if (tables.size() < kMinCompactionTables) {
        return std::nullopt;
    }

    const TableSize& oldest = tables.back();
    TableSize newer;
    for (const TableSize& table : tables.first(tables.size() - 1)) {
        newer.entries += table.entries;
        newer.bytes += table.bytes;
    }
    if (newer.entries >= oldest.entries / 2 || newer.bytes >= oldest.bytes) {
        return CompactionRange{0, tables.size()};
    }

    for (std::size_t first = 0; first + kMinCompactionTables <= tables.size(); ++first) {
        std::uint64_t group_bytes = tables[first].bytes;
        std::size_t end = first + 1;
        while (end < tables.size() && tables[end].bytes <= 2 * group_bytes) {
            group_bytes += tables[end].bytes;
            ++end;
        }
        if (end - first >= kMinCompactionTables) {
            return CompactionRange{first, end - first};
        }
    }
    return std::nullopt;
}

std::uint64_t merge_sstables(std::span<const std::shared_ptr<const SSTable>> tables,
                             bool drop_tombstones, const std::filesystem::path& output,
                             const std::atomic<bool>& cancelled) {
    std::uint64_t input_entries = 0;
    std::vector<SSTable::Iterator> inputs;
    inputs.reserve(tables.size());
    for (const auto& table : tables) {
        input_entries += table->entry_count();
        inputs.emplace_back(*table);
    }

    // A heap of the inputs that have entries left. On top is the one with the smallest key and,
    // among equal keys, the newest.
    const auto comes_later = [&inputs](std::size_t a, std::size_t b) {
        const int order = inputs[a].key().compare(inputs[b].key());
        return order != 0 ? order > 0 : a > b;
    };
    std::vector<std::size_t> heap;
    for (std::size_t i = 0; i < inputs.size(); ++i) {
        if (inputs[i].valid()) {
            heap.push_back(i);
        }
    }
    std::make_heap(heap.begin(), heap.end(), comes_later);

    const auto pop = [&] {
        std::pop_heap(heap.begin(), heap.end(), comes_later);
        const std::size_t input = heap.back();
        heap.pop_back();
        return input;
    };
    const auto advance = [&](std::size_t input) {
        inputs[input].next();
        if (inputs[input].valid()) {
            heap.push_back(input);
            std::push_heap(heap.begin(), heap.end(), comes_later);
        }
    };

    std::optional<SSTableBuilder> builder;  // Created once there is something to write.
    try {
        while (!heap.empty()) {
            if (cancelled.load(std::memory_order_relaxed)) {
                throw CompactionCancelled();
            }
            const std::size_t newest = pop();
            const std::string_view key = inputs[newest].key();
            const std::optional<std::string_view> value = inputs[newest].value();
            if (value || !drop_tombstones) {
                if (!builder) {
                    // Too many if keys repeat, which only makes the Bloom filter more precise.
                    builder.emplace(output, input_entries);
                }
                builder->add(key, value);
            }
            while (!heap.empty() && inputs[heap.front()].key() == key) {
                advance(pop());  // An older entry for the same key.
            }
            advance(newest);  // Last, because it invalidates `key`.
        }
        if (!builder) {
            return 0;
        }
        builder->finish();
        return builder->entry_count();
    } catch (...) {
        if (builder) {
            ::unlink(output.c_str());
        }
        throw;
    }
}

}  // namespace storage
}  // namespace kv
