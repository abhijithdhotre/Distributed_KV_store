#include <gtest/gtest.h>

#include <algorithm>
#include <cstddef>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "storage/memtable.hpp"

using kv::storage::MemTable;
using Lookup = MemTable::Lookup;

namespace {

using Entries = std::vector<std::pair<std::string, std::optional<std::string>>>;

// Every entry in key order, with std::nullopt for a tombstone.
Entries entries_of(const MemTable& table) {
    Entries out;
    table.for_each([&](const std::string& key, const std::optional<std::string>& value) {
        out.emplace_back(key, value);
    });
    return out;
}

// Recomputes approximate_bytes() from the table's contents.
std::size_t recomputed_bytes(const MemTable& table) {
    std::size_t bytes = 0;
    table.for_each([&](const std::string& key, const std::optional<std::string>& value) {
        bytes += key.size() + (value ? value->size() : 0) + MemTable::kEntryOverhead;
    });
    return bytes;
}

}  // namespace

TEST(MemTableTest, PutGetAndOverwrite) {
    MemTable table;
    std::string value;
    EXPECT_EQ(table.get("k", &value), Lookup::Absent);

    table.put("k", "v1");
    ASSERT_EQ(table.get("k", &value), Lookup::Found);
    EXPECT_EQ(value, "v1");

    table.put("k", "v2");
    ASSERT_EQ(table.get("k", &value), Lookup::Found);
    EXPECT_EQ(value, "v2");
    EXPECT_EQ(table.live_count(), 1U);
    EXPECT_EQ(table.entry_count(), 1U);
}

TEST(MemTableTest, EmptyValueIsAValueNotADeletion) {
    MemTable table;
    table.put("k", "");

    std::string value = "unchanged";
    ASSERT_EQ(table.get("k", &value), Lookup::Found);
    EXPECT_EQ(value, "");
    EXPECT_EQ(table.live_count(), 1U);
}

TEST(MemTableTest, EmptyKeyIsAValidKey) {
    MemTable table;
    table.put("", "v");

    std::string value;
    ASSERT_EQ(table.get("", &value), Lookup::Found);
    EXPECT_EQ(value, "v");
}

TEST(MemTableTest, RemoveLeavesATombstone) {
    MemTable table;
    table.put("k", "v");
    table.remove("k");

    EXPECT_EQ(table.get("k"), Lookup::Deleted);  // Not Absent: older data must stay hidden.
    EXPECT_EQ(table.live_count(), 0U);
    EXPECT_EQ(table.entry_count(), 1U);
}

TEST(MemTableTest, RemoveOfUnknownKeyStillRecordsATombstone) {
    MemTable table;
    table.remove("only-on-disk");  // From Phase 5 on, the key may exist in an on-disk table.

    EXPECT_EQ(table.get("only-on-disk"), Lookup::Deleted);
    EXPECT_EQ(table.live_count(), 0U);
    EXPECT_EQ(table.entry_count(), 1U);
}

TEST(MemTableTest, PutAfterRemoveRevivesTheKey) {
    MemTable table;
    table.put("k", "old");
    table.remove("k");
    table.put("k", "new");

    std::string value;
    ASSERT_EQ(table.get("k", &value), Lookup::Found);
    EXPECT_EQ(value, "new");
    EXPECT_EQ(table.live_count(), 1U);
    EXPECT_EQ(table.entry_count(), 1U);
}

TEST(MemTableTest, IteratesInUnsignedByteOrderIncludingTombstones) {
    MemTable table;
    // Inserted out of order. Includes the empty key, an embedded NUL and bytes >= 0x80, which
    // a signed-char comparison would wrongly sort before "a".
    for (const std::string& key : {std::string("b"), std::string("\xff"), std::string("a"),
                                   std::string("ab"), std::string("\x80"),
                                   std::string("a\0", 2), std::string("")}) {
        table.put(key, "v");
    }
    table.remove("ab");

    const Entries expected = {
        {"", "v"},  {"a", "v"},    {std::string("a\0", 2), "v"}, {"ab", std::nullopt},
        {"b", "v"}, {"\x80", "v"}, {"\xff", "v"},
    };
    EXPECT_EQ(entries_of(table), expected);
}

TEST(MemTableTest, TracksApproximateBytes) {
    constexpr std::size_t kOverhead = MemTable::kEntryOverhead;
    MemTable table;
    EXPECT_EQ(table.approximate_bytes(), 0U);

    table.put("ab", "xyz");  // New entry.
    EXPECT_EQ(table.approximate_bytes(), 2 + 3 + kOverhead);

    table.put("ab", "x");  // Overwrite with a shorter value.
    EXPECT_EQ(table.approximate_bytes(), 2 + 1 + kOverhead);

    table.remove("ab");  // The value's bytes go away; the key stays as a tombstone.
    EXPECT_EQ(table.approximate_bytes(), 2 + kOverhead);

    table.remove("ab");  // Removing a tombstone again changes nothing.
    EXPECT_EQ(table.approximate_bytes(), 2 + kOverhead);

    table.put("ab", "1234");  // Revive.
    EXPECT_EQ(table.approximate_bytes(), 2 + 4 + kOverhead);

    table.remove("k");  // Tombstone for a key the table never held.
    EXPECT_EQ(table.approximate_bytes(), (2 + 4 + kOverhead) + (1 + kOverhead));
}

TEST(MemTableTest, RandomOperationsMatchReferenceModel) {
    // Few keys and values, so overwrites, deletes and revivals happen constantly.
    const std::vector<std::string> keys = {"",     "a",      "b",      "ab",  std::string("a\0", 2),
                                           "\x7f", "\x80",   "\xff",   "key"};
    const std::vector<std::string> values = {"", "v", "value", std::string("\0\0", 2),
                                             std::string(200, 'x')};

    std::mt19937 rng(20261113);  // Fixed seed: any failure reproduces exactly.
    MemTable table;
    std::map<std::string, std::optional<std::string>> model;  // std::nullopt = tombstone

    for (int op = 0; op < 20000; ++op) {
        const std::string& key = keys[rng() % keys.size()];
        if (rng() % 3 == 0) {
            table.remove(key);
            model[key] = std::nullopt;
        } else {
            const std::string& value = values[rng() % values.size()];
            table.put(key, value);
            model[key] = value;
        }

        std::string got;
        const Lookup lookup = table.get(key, &got);
        if (model[key].has_value()) {
            ASSERT_EQ(lookup, Lookup::Found) << "after operation " << op;
            ASSERT_EQ(got, *model[key]) << "after operation " << op;
        } else {
            ASSERT_EQ(lookup, Lookup::Deleted) << "after operation " << op;
        }

        const auto live = static_cast<std::size_t>(std::count_if(
            model.begin(), model.end(), [](const auto& entry) { return entry.second.has_value(); }));
        ASSERT_EQ(table.live_count(), live) << "after operation " << op;
        ASSERT_EQ(table.entry_count(), model.size()) << "after operation " << op;
        ASSERT_EQ(table.approximate_bytes(), recomputed_bytes(table)) << "after operation " << op;
    }

    EXPECT_EQ(entries_of(table), Entries(model.begin(), model.end()));
}
