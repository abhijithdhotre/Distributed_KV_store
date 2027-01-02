#include <gtest/gtest.h>

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <map>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include "storage/bloom_filter.hpp"
#include "storage/sstable.hpp"
#include "support/storage_test_utils.hpp"

using namespace kv::storage;
using kv::test::ScopedFileSizeLimit;
using kv::test::TempDir;
using Lookup = MemTable::Lookup;

namespace {

using Model = std::map<std::string, std::optional<std::string>>;  // std::nullopt = tombstone

MemTable memtable_of(const Model& model) {
    MemTable table;
    for (const auto& [key, value] : model) {
        if (value) {
            table.put(key, *value);
        } else {
            table.remove(key);
        }
    }
    return table;
}

Model contents_of(const SSTable& table) {
    Model out;
    table.for_each([&](std::string_view key, std::optional<std::string_view> value) {
        out.emplace(key, value ? std::optional<std::string>(*value) : std::nullopt);
    });
    return out;
}

// Every key of `model` must be found with its value, or reported as deleted.
void expect_lookups_match(const SSTable& table, const Model& model) {
    for (const auto& [key, expected] : model) {
        std::string value = "unset";
        const Lookup lookup = table.get(key, &value);
        if (expected) {
            ASSERT_EQ(lookup, Lookup::Found) << ::testing::PrintToString(key);
            ASSERT_EQ(value, *expected) << ::testing::PrintToString(key);
        } else {
            ASSERT_EQ(lookup, Lookup::Deleted) << ::testing::PrintToString(key);
        }
    }
}

std::string numbered_key(int i) {
    std::string digits = std::to_string(i);
    return "key" + std::string(6 - digits.size(), '0') + digits;
}

}  // namespace

TEST(BloomFilterTest, NeverMissesAKeyAndRarelyReportsOthers) {
    constexpr int kKeys = 10000;
    BloomFilter built = BloomFilter::with_capacity(kKeys);
    for (int i = 0; i < kKeys; ++i) {
        built.add(BloomFilter::hash("present" + std::to_string(i)));
    }
    EXPECT_EQ(built.bytes().size(), kKeys * BloomFilter::kBitsPerKey / 8);
    const BloomFilter filter(built.bytes());  // Restored from its bytes, as a reader does.

    int false_positives = 0;
    for (int i = 0; i < kKeys; ++i) {
        ASSERT_TRUE(filter.may_contain(BloomFilter::hash("present" + std::to_string(i))));
        false_positives += filter.may_contain(BloomFilter::hash("absent" + std::to_string(i)));
    }
    EXPECT_LT(false_positives, kKeys * 2 / 100);
}

TEST(BloomFilterTest, HashIsPinnedBecauseItIsPartOfTheFileFormat) {
    // Computed independently of this implementation.
    EXPECT_EQ(BloomFilter::hash(""), 0xEFD01F60BA992926ULL);
    EXPECT_EQ(BloomFilter::hash("a"), 0x82A2A958A9BECE5BULL);
    EXPECT_EQ(BloomFilter::hash("\xffkey"), 0x93F171CE1BBC71E2ULL);
}

TEST(BloomFilterTest, EmptySetAndEmptyBits) {
    EXPECT_FALSE(BloomFilter::with_capacity(0).may_contain(BloomFilter::hash("a")));
    EXPECT_THROW(BloomFilter(std::vector<std::uint8_t>{}), std::invalid_argument);
}

TEST(SSTableTest, RoundTripsUnusualKeysAndValues) {
    const Model model = {
        {"", "empty key"},
        {"a", ""},  // An empty value is a value...
        {"ab", std::nullopt},  // ...and a tombstone is not.
        {std::string("a\0", 2), std::string("\0\n\0", 3)},
        {"\x7f", "v"},
        {"\x80", "high byte"},
        {"\xff\xff", std::nullopt},
    };
    TempDir tmp;
    write_sstable(tmp.file("t.sst"), memtable_of(model));

    const SSTable table(tmp.file("t.sst"));
    EXPECT_EQ(table.entry_count(), model.size());
    EXPECT_EQ(contents_of(table), model);
    expect_lookups_match(table, model);
    for (const char* missing : {"0", "aa", "b", "\x81", "\xff", "\xff\xff\xff"}) {
        EXPECT_EQ(table.get(missing), Lookup::Absent) << ::testing::PrintToString(missing);
    }
}

TEST(SSTableTest, FindsEveryKeyAcrossManyBlocks) {
    // Only even numbers are stored, so every odd one falls between two entries, including
    // between the last entry of one block and the first of the next.
    constexpr int kEntries = 5000;
    Model model;
    for (int i = 0; i < kEntries; ++i) {
        model[numbered_key(2 * i)] =
            i % 7 == 0 ? std::nullopt : std::optional<std::string>("value" + std::to_string(i));
    }
    TempDir tmp;
    write_sstable(tmp.file("t.sst"), memtable_of(model));

    const SSTable table(tmp.file("t.sst"));
    ASSERT_GT(table.file_bytes(), 10 * kTargetBlockSize);
    EXPECT_EQ(contents_of(table), model);
    expect_lookups_match(table, model);
    for (int i = 0; i < kEntries; ++i) {
        ASSERT_EQ(table.get(numbered_key(2 * i + 1)), Lookup::Absent) << i;
    }
    EXPECT_EQ(table.get("a"), Lookup::Absent);  // Before the first key.
    EXPECT_EQ(table.get("z"), Lookup::Absent);  // After the last key.
}

TEST(SSTableTest, StoresTheLargestKeyAndValue) {
    const Model model = {
        {"a", "small"},
        {std::string(64 * 1024, 'k'), std::string(16 * 1024 * 1024, 'v')},
        {"z", "small"},
    };
    TempDir tmp;
    write_sstable(tmp.file("t.sst"), memtable_of(model));
    expect_lookups_match(SSTable(tmp.file("t.sst")), model);
}

TEST(SSTableTest, IteratorStepsThroughEntriesAndCanBeMoved) {
    TempDir tmp;
    write_sstable(tmp.file("t.sst"),
                  memtable_of({{"a", "1"}, {"b", std::nullopt}, {"c", std::string(9000, 'x')}, {"d", ""}}));
    const SSTable table(tmp.file("t.sst"));

    SSTable::Iterator first(table);
    ASSERT_TRUE(first.valid());
    EXPECT_EQ(first.key(), "a");
    EXPECT_EQ(first.value(), "1");

    SSTable::Iterator it = std::move(first);  // Keeps its place and its data.
    EXPECT_EQ(it.key(), "a");
    EXPECT_EQ(it.value(), "1");
    it.next();
    EXPECT_EQ(it.key(), "b");
    EXPECT_EQ(it.value(), std::nullopt);
    it.next();
    EXPECT_EQ(it.key(), "c");
    EXPECT_EQ(it.value()->size(), 9000U);
    it.next();
    EXPECT_EQ(it.key(), "d");
    EXPECT_EQ(it.value(), "");
    it.next();
    EXPECT_FALSE(it.valid());
}

TEST(SSTableTest, EmptyTable) {
    TempDir tmp;
    write_sstable(tmp.file("t.sst"), MemTable());
    const SSTable table(tmp.file("t.sst"));
    EXPECT_EQ(table.entry_count(), 0U);
    EXPECT_EQ(table.get("a"), Lookup::Absent);
    EXPECT_TRUE(contents_of(table).empty());
    EXPECT_FALSE(SSTable::Iterator(table).valid());
}

TEST(SSTableTest, BuilderRejectsUnsortedKeysAndExistingFiles) {
    TempDir tmp;
    SSTableBuilder builder(tmp.file("t.sst"), 2);
    builder.add("b", "1");
    EXPECT_THROW(builder.add("a", "2"), std::logic_error);
    EXPECT_THROW(builder.add("b", "2"), std::logic_error);  // Duplicates would be unreachable.
    builder.add("\x80", "3");                               // Bytes compare as unsigned.

    EXPECT_THROW(SSTableBuilder(tmp.file("t.sst"), 2), std::system_error);
}

TEST(SSTableTest, FailedWriteLeavesNoFileBehind) {
    TempDir tmp;
    const MemTable table = memtable_of({{"k", std::string(64 * 1024, 'x')}});
    {
        ScopedFileSizeLimit disk_full(1000);
        EXPECT_THROW(write_sstable(tmp.file("t.sst"), table), std::system_error);
    }
    EXPECT_FALSE(std::filesystem::exists(tmp.file("t.sst")));
}

TEST(SSTableTest, AnyDamagedByteIsAnErrorAndNeverAWrongAnswer) {
    Model model;
    for (int i = 0; i < 60; ++i) {
        model[numbered_key(i)] =
            i % 5 == 0 ? std::nullopt : std::optional<std::string>(std::string(100, 'v'));
    }
    TempDir tmp;
    write_sstable(tmp.file("good.sst"), memtable_of(model));
    std::string good;
    {
        std::ifstream in(tmp.file("good.sst"), std::ios::binary);
        good.assign(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    }
    const auto bad_path = tmp.file("bad.sst");
    auto write_bad = [&](const std::string& bytes) {
        std::ofstream(bad_path, std::ios::binary | std::ios::trunc) << bytes;
    };

    // Every byte of the filter, index and footer, and a sample of the data blocks.
    for (std::size_t pos = 0; pos < good.size(); pos += pos + 1000 < good.size() ? 13 : 1) {
        std::string bad = good;
        bad[pos] = static_cast<char>(bad[pos] ^ 0x10);
        write_bad(bad);

        // Lookups of keys in undamaged blocks may still succeed, but only with the right
        // answer. Reading everything must fail.
        EXPECT_THROW(
            {
                const SSTable table(bad_path);
                for (const auto& [key, expected] : model) {
                    std::string value;
                    try {
                        const Lookup lookup = table.get(key, &value);
                        ASSERT_EQ(lookup, expected ? Lookup::Found : Lookup::Deleted)
                            << "byte " << pos;
                        if (expected) {
                            ASSERT_EQ(value, *expected) << "byte " << pos;
                        }
                    } catch (const std::runtime_error&) {
                    }
                }
                contents_of(table);
            },
            std::runtime_error)
            << "byte " << pos;
    }

    for (std::size_t size = 0; size < good.size(); size += 37) {
        write_bad(good.substr(0, size));
        EXPECT_THROW(SSTable{bad_path}, std::runtime_error) << "truncated to " << size;
    }
}

TEST(SSTableTest, RandomTablesMatchReferenceModel) {
    std::mt19937 rng(20261226);  // Fixed seed: any failure reproduces exactly.
    auto random_text = [&](std::size_t max_len) {
        std::string text(rng() % (max_len + 1), '\0');
        for (char& c : text) {
            c = static_cast<char>(rng());
        }
        return text;
    };
    TempDir tmp;
    for (int round = 0; round < 30; ++round) {
        Model model;
        for (unsigned i = rng() % 400; i > 0; --i) {
            const std::string key = random_text(3);
            const std::size_t max_value = rng() % 20 == 0 ? 3 * kTargetBlockSize : 60;
            model[key] = rng() % 4 == 0 ? std::nullopt
                                        : std::optional<std::string>(random_text(max_value));
        }
        const auto path = tmp.file(std::to_string(round) + ".sst");
        write_sstable(path, memtable_of(model));

        const SSTable table(path);
        ASSERT_EQ(contents_of(table), model) << "round " << round;
        expect_lookups_match(table, model);
        for (int i = 0; i < 300; ++i) {
            const std::string key = random_text(3);
            if (!model.contains(key)) {
                ASSERT_EQ(table.get(key), Lookup::Absent) << "round " << round;
            }
        }
    }
}
