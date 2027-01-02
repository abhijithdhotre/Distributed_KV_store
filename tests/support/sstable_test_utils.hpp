#pragma once

#include <gtest/gtest.h>

#include <map>
#include <optional>
#include <string>
#include <string_view>

#include "storage/memtable.hpp"
#include "storage/sstable.hpp"

namespace kv {
namespace test {

using Model = std::map<std::string, std::optional<std::string>>;  // std::nullopt = tombstone

inline storage::MemTable memtable_of(const Model& model) {
    storage::MemTable table;
    for (const auto& [key, value] : model) {
        if (value) {
            table.put(key, *value);
        } else {
            table.remove(key);
        }
    }
    return table;
}

inline Model contents_of(const storage::SSTable& table) {
    Model out;
    table.for_each([&](std::string_view key, std::optional<std::string_view> value) {
        out.emplace(key, value ? std::optional<std::string>(*value) : std::nullopt);
    });
    return out;
}

// Every key of `model` must be found with its value, or reported as deleted.
inline void expect_lookups_match(const storage::SSTable& table, const Model& model) {
    using Lookup = storage::MemTable::Lookup;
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

}  // namespace test
}  // namespace kv
