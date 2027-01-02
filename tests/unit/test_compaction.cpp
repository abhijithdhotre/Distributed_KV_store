#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <set>
#include <stdexcept>
#include <string>
#include <system_error>
#include <vector>

#include "storage/compaction.hpp"
#include "support/sstable_test_utils.hpp"
#include "support/storage_test_utils.hpp"

using namespace kv::storage;
using kv::test::contents_of;
using kv::test::damage_file;
using kv::test::expect_lookups_match;
using kv::test::memtable_of;
using kv::test::Model;
using kv::test::ScopedFileSizeLimit;
using kv::test::TempDir;

namespace {

using Tables = std::vector<std::shared_ptr<const SSTable>>;

const std::atomic<bool> kNotCancelled{false};

// Writes one SSTable per model; the first is the newest.
Tables write_tables(const TempDir& tmp, const std::vector<Model>& models) {
    Tables tables;
    for (const Model& model : models) {
        const auto path = tmp.file("input" + std::to_string(tables.size()) + ".sst");
        std::filesystem::remove(path);
        write_sstable(path, memtable_of(model));
        tables.push_back(std::make_shared<const SSTable>(path));
    }
    return tables;
}

// What merging `models` (newest first) has to result in.
Model merged(const std::vector<Model>& models, bool drop_tombstones) {
    Model result;
    for (const Model& model : models) {
        result.insert(model.begin(), model.end());  // Keeps the newer entry if there is one.
    }
    if (drop_tombstones) {
        std::erase_if(result, [](const auto& entry) { return !entry.second.has_value(); });
    }
    return result;
}

std::vector<TableSize> sizes(const std::vector<std::uint64_t>& bytes) {
    std::vector<TableSize> out;
    for (std::uint64_t b : bytes) {
        out.push_back(TableSize{b, b});
    }
    return out;
}

}  // namespace

// ---------------------------------------------------------------------------------------------
// Which tables to merge

TEST(PickCompactionTest, LeavesAFewTablesAlone) {
    EXPECT_EQ(pick_compaction({}), std::nullopt);
    EXPECT_EQ(pick_compaction(sizes({100, 100, 100})), std::nullopt);
    EXPECT_EQ(pick_compaction(sizes({1, 10, 100, 1000})), std::nullopt);
}

TEST(PickCompactionTest, MergesEverythingOnceTheNewerTablesCouldHideMuchOfTheOldest) {
    EXPECT_EQ(pick_compaction(sizes({100, 100, 100, 100})), (CompactionRange{0, 4}));
    EXPECT_EQ(pick_compaction(sizes({1, 10, 489, 1000})), (CompactionRange{0, 4}));
    EXPECT_EQ(pick_compaction(sizes({1, 10, 488, 1000})), std::nullopt);

    // Tombstones are small, so what counts is how many there are...
    const std::vector<TableSize> tombstones = {{1, 1}, {10, 10}, {600, 90}, {1000, 100000}};
    EXPECT_EQ(pick_compaction(tombstones), (CompactionRange{0, 4}));
    // ...while a few large values can take up as much space as many small ones.
    const std::vector<TableSize> large_values = {{1, 10}, {1, 100}, {1, 99890}, {1000, 100000}};
    EXPECT_EQ(pick_compaction(large_values), (CompactionRange{0, 4}));
}

TEST(PickCompactionTest, MergesNeighboursOfSimilarSize) {
    EXPECT_EQ(pick_compaction(sizes({10, 10, 10, 10, 1000})), (CompactionRange{0, 4}));
    EXPECT_EQ(pick_compaction(sizes({10, 20, 60, 180, 9000})), (CompactionRange{0, 4}));
    EXPECT_EQ(pick_compaction(sizes({10, 21, 62, 188, 9000})), std::nullopt);
    // The newest table is too small to be worth merging with the group behind it.
    EXPECT_EQ(pick_compaction(sizes({1, 50, 50, 50, 50, 9000})), (CompactionRange{1, 4}));
}

namespace {

struct Write {
    int key;
    bool has_value;  // False: a delete.
};
using Workload = std::function<Write(int)>;  // Returns the i-th write.

struct SimulationResult {
    double write_amplification = 0;  // Bytes written to tables per byte written by the user.
    std::size_t max_tables = 0;
    double max_space = 0;  // Bytes in tables per byte of live data.
};

// Runs pick_compaction() on simulated tables of 150 keys per flush. A value takes up 100
// bytes, a tombstone 20.
SimulationResult simulate(const Workload& workload, int flushes) {
    using Table = std::map<int, bool>;  // Key -> does it have a value?
    const auto size_of = [](const Table& table) {
        TableSize size;
        for (const auto& [key, has_value] : table) {
            ++size.entries;
            size.bytes += has_value ? 100 : 20;
        }
        return size;
    };

    std::vector<Table> tables;
    std::vector<TableSize> table_sizes;
    std::set<int> live;
    double user_bytes = 0;
    double written_bytes = 0;
    SimulationResult result;
    int n = 0;
    for (int flush = 0; flush < flushes; ++flush) {
        Table memtable;
        while (memtable.size() < 150) {
            const auto [key, has_value] = workload(n++);
            memtable[key] = has_value;
            user_bytes += has_value ? 100 : 20;
            if (has_value) {
                live.insert(key);
            } else {
                live.erase(key);
            }
        }
        table_sizes.insert(table_sizes.begin(), size_of(memtable));
        tables.insert(tables.begin(), std::move(memtable));
        written_bytes += static_cast<double>(table_sizes[0].bytes);

        while (const auto range = pick_compaction(table_sizes)) {
            EXPECT_GE(range->count, 2U);
            EXPECT_LE(range->first + range->count, tables.size());
            const auto first = static_cast<std::ptrdiff_t>(range->first);
            const auto end = first + static_cast<std::ptrdiff_t>(range->count);
            Table output;
            for (auto it = tables.begin() + first; it != tables.begin() + end; ++it) {
                output.insert(it->begin(), it->end());
            }
            if (end == static_cast<std::ptrdiff_t>(tables.size())) {
                std::erase_if(output, [](const auto& entry) { return !entry.second; });
            }
            tables.erase(tables.begin() + first, tables.begin() + end);
            table_sizes.erase(table_sizes.begin() + first, table_sizes.begin() + end);
            if (!output.empty()) {
                table_sizes.insert(table_sizes.begin() + first, size_of(output));
                written_bytes += static_cast<double>(table_sizes[range->first].bytes);
                tables.insert(tables.begin() + first, std::move(output));
            }
        }

        result.max_tables = std::max(result.max_tables, tables.size());
        if (flush > 20) {
            double bytes = 0;
            for (const TableSize& size : table_sizes) {
                bytes += static_cast<double>(size.bytes);
            }
            // At least one MemTable of data: an almost empty database may have some overhead.
            const double live_bytes = static_cast<double>(std::max<std::size_t>(live.size(), 150));
            result.max_space = std::max(result.max_space, bytes / (live_bytes * 100));
        }
    }
    result.write_amplification = written_bytes / user_bytes;
    return result;
}

}  // namespace

TEST(PickCompactionTest, KeepsFilesSpaceAndRewritingLowForTypicalWorkloads) {
    std::mt19937 rng(1);
    const auto random_key = [&](unsigned keys) { return static_cast<int>(rng() % keys); };
    const std::map<std::string, Workload> workloads = {
        {"insert only", [](int i) { return Write{i, true}; }},
        {"update random keys", [&](int) { return Write{random_key(6000), true}; }},
        {"update mostly the same keys",
         [&](int) { return Write{random_key(rng() % 10 == 0 ? 6000 : 120), true}; }},
        {"queue: insert at one end, delete at the other",
         [](int i) { return i % 2 == 0 ? Write{i / 2, true} : Write{i / 2 - 450, false}; }},
        {"load, delete everything, start again",
         [](int i) { return i >= 30000 && i < 60000 ? Write{i - 30000, false} : Write{i, true}; }},
    };
    for (const auto& [name, workload] : workloads) {
        SCOPED_TRACE(name);
        const SimulationResult result = simulate(workload, 500);
        EXPECT_LE(result.max_tables, 10U);
        EXPECT_LE(result.write_amplification, 8.0);
        EXPECT_LE(result.max_space, 2.6);
    }
}

TEST(PickCompactionTest, KeepsFilesAndRewritingLowForAnyOrderOfSizes) {
    // No key repeats here, so sizes are all that matters and a terabyte is quick to simulate.
    constexpr int kFlushes = 16000;
    std::mt19937 rng(2);
    const std::map<std::string, std::function<std::uint64_t(int)>> flush_sizes = {
        {"equal", [](int) { return 1000; }},
        {"random", [&](int) { return 10 + rng() % 990; }},
        {"slowly shrinking",
         [](int i) { return static_cast<std::uint64_t>(std::max(20, 1000 - i / 16)); }},
        {"slowly growing", [](int i) { return static_cast<std::uint64_t>(20 + i / 16); }},
        {"alternating", [](int i) { return i % 2 == 0 ? 1000 : 10; }},
        {"mostly tiny", [](int i) { return i % 100 == 0 ? 1000 : 10; }},
    };
    for (const auto& [name, flush_size] : flush_sizes) {
        SCOPED_TRACE(name);
        std::vector<TableSize> tables;
        double user_bytes = 0;
        double written_bytes = 0;
        std::size_t max_tables = 0;
        for (int i = 0; i < kFlushes; ++i) {
            const std::uint64_t size = flush_size(i);
            tables.insert(tables.begin(), TableSize{size, size});
            user_bytes += static_cast<double>(size);
            written_bytes += static_cast<double>(size);
            while (const auto range = pick_compaction(tables)) {
                TableSize output;
                for (std::size_t t = range->first; t < range->first + range->count; ++t) {
                    output.entries += tables[t].entries;
                    output.bytes += tables[t].bytes;
                }
                const auto first = tables.begin() + static_cast<std::ptrdiff_t>(range->first);
                *first = output;
                tables.erase(first + 1, first + static_cast<std::ptrdiff_t>(range->count));
                written_bytes += static_cast<double>(output.bytes);
            }
            max_tables = std::max(max_tables, tables.size());
        }
        EXPECT_LE(max_tables, 15U);
        EXPECT_LE(written_bytes / user_bytes, 11.0);
    }
}

// ---------------------------------------------------------------------------------------------
// Merging

TEST(MergeTest, KeepsTheNewestEntryOfEachKey) {
    TempDir tmp;
    const Tables tables = write_tables(tmp, {{{"city", "Pune"}, {"name", std::nullopt}},
                                             {{"age", "21"}, {"name", "Sita"}},
                                             {{"city", "Delhi"}, {"name", "Ram"}}});

    // An older table could still hold "name", so the tombstone has to stay.
    EXPECT_EQ(merge_sstables(tables, false, tmp.file("partial.sst"), kNotCancelled), 3U);
    const SSTable partial(tmp.file("partial.sst"));
    EXPECT_EQ(contents_of(partial),
              (Model{{"age", "21"}, {"city", "Pune"}, {"name", std::nullopt}}));
    EXPECT_EQ(partial.get("name"), MemTable::Lookup::Deleted);

    // Nothing is left for it to hide.
    EXPECT_EQ(merge_sstables(tables, true, tmp.file("full.sst"), kNotCancelled), 2U);
    EXPECT_EQ(contents_of(SSTable(tmp.file("full.sst"))), (Model{{"age", "21"}, {"city", "Pune"}}));
}

TEST(MergeTest, CreatesNoFileIfNothingIsLeft) {
    TempDir tmp;
    const Tables tables = write_tables(
        tmp, {{{"a", std::nullopt}, {"b", std::nullopt}}, {{"a", "1"}, {"c", std::nullopt}}, {}});
    EXPECT_EQ(merge_sstables(tables, true, tmp.file("out.sst"), kNotCancelled), 0U);
    EXPECT_FALSE(std::filesystem::exists(tmp.file("out.sst")));
    EXPECT_EQ(merge_sstables({}, true, tmp.file("out.sst"), kNotCancelled), 0U);
    EXPECT_FALSE(std::filesystem::exists(tmp.file("out.sst")));
}

TEST(MergeTest, MatchesReferenceModelForRandomTables) {
    TempDir tmp;
    std::mt19937 rng(77);  // Fixed seed: any failure reproduces exactly.
    for (int round = 0; round < 60; ++round) {
        SCOPED_TRACE("round " + std::to_string(round));
        // Between "almost every key repeats" and "hardly any does".
        const unsigned key_range = round % 3 == 0 ? 30 : (round % 3 == 1 ? 600 : 100000);
        std::vector<Model> models(1 + rng() % 7);
        for (Model& model : models) {
            const unsigned entries = rng() % 400;
            for (unsigned i = 0; i < entries; ++i) {
                std::string key = std::to_string(rng() % key_range);
                if (rng() % 8 == 0) {
                    key.insert(0, 1, static_cast<char>(rng() % 256));  // Any byte may occur.
                }
                if (rng() % 3 == 0) {
                    model[key] = std::nullopt;
                } else {
                    const std::size_t length = rng() % 50 == 0 ? 9000 : rng() % 60;
                    model[key] = std::string(length, static_cast<char>('a' + rng() % 26));
                }
            }
            if (rng() % 4 == 0) {
                model[""] = "the empty key";
            }
        }
        const Tables tables = write_tables(tmp, models);
        for (const bool drop_tombstones : {false, true}) {
            SCOPED_TRACE(drop_tombstones ? "dropping tombstones" : "keeping tombstones");
            const auto path = tmp.file("out.sst");
            std::filesystem::remove(path);
            const Model expected = merged(models, drop_tombstones);
            ASSERT_EQ(merge_sstables(tables, drop_tombstones, path, kNotCancelled), expected.size());
            ASSERT_EQ(std::filesystem::exists(path), !expected.empty());
            if (!expected.empty()) {
                const SSTable output(path);
                ASSERT_EQ(output.entry_count(), expected.size());
                ASSERT_EQ(contents_of(output), expected);
                expect_lookups_match(output, expected);
            }
        }
    }
}

TEST(MergeTest, FailureDeletesTheOutputAndKeepsTheInputs) {
    TempDir tmp;
    std::vector<Model> models(2);
    for (int i = 0; i < 2000; ++i) {
        models[static_cast<std::size_t>(i % 2)]["key" + std::to_string(i)] = std::string(40, 'v');
    }
    const Tables tables = write_tables(tmp, models);
    const auto output = tmp.file("out.sst");
    {
        ScopedFileSizeLimit disk_full(20000);
        EXPECT_THROW(merge_sstables(tables, true, output, kNotCancelled), std::system_error);
        EXPECT_FALSE(std::filesystem::exists(output));
    }
    const std::atomic<bool> cancelled{true};
    EXPECT_THROW(merge_sstables(tables, true, output, cancelled), CompactionCancelled);
    EXPECT_FALSE(std::filesystem::exists(output));

    EXPECT_EQ(merge_sstables(tables, true, output, kNotCancelled), 2000U);
    std::filesystem::remove(output);

    damage_file(tables[1]->path(), 30000);  // In one of the last data blocks.
    EXPECT_THROW(merge_sstables(tables, true, output, kNotCancelled), std::runtime_error);
    EXPECT_FALSE(std::filesystem::exists(output));
    EXPECT_EQ(contents_of(*tables[0]), models[0]);
    EXPECT_TRUE(std::filesystem::exists(tables[1]->path()));
}
