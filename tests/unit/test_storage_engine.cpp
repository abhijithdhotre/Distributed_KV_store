#include <gtest/gtest.h>

#include <thread>
#include <vector>

#include "storage/storage_engine.hpp"

using namespace kv::storage;

TEST(StorageEngineTest, BasicOperations) {
    StorageEngine engine;
    EXPECT_EQ(engine.size(), 0);

    // Initial get on missing key
    EXPECT_FALSE(engine.get("k1").has_value());

    // Set and get
    engine.set("k1", "v1");
    EXPECT_EQ(engine.size(), 1);
    auto val = engine.get("k1");
    ASSERT_TRUE(val.has_value());
    EXPECT_EQ(*val, "v1");

    // Overwrite
    engine.set("k1", "v2");
    EXPECT_EQ(engine.size(), 1);
    EXPECT_EQ(*engine.get("k1"), "v2");

    // Delete existing
    EXPECT_TRUE(engine.del("k1"));
    EXPECT_EQ(engine.size(), 0);
    EXPECT_FALSE(engine.get("k1").has_value());

    // Delete non-existing
    EXPECT_FALSE(engine.del("k1"));
}

TEST(StorageEngineTest, ConcurrentOperations) {
    StorageEngine engine;
    constexpr int kThreads = 8;
    constexpr int kOpsPerThread = 5000;

    std::vector<std::thread> workers;
    workers.reserve(kThreads);

    for (int t = 0; t < kThreads; ++t) {
        workers.emplace_back([&engine, t]() {
            for (int i = 0; i < kOpsPerThread; ++i) {
                std::string key = "key_" + std::to_string(t) + "_" + std::to_string(i);
                std::string val = "val_" + std::to_string(i);
                engine.set(key, val);
                auto res = engine.get(key);
                ASSERT_TRUE(res.has_value());
                EXPECT_EQ(*res, val);
                if (i % 2 == 0) {
                    engine.del(key);
                }
            }
        });
    }

    for (auto& w : workers) {
        w.join();
    }

    // Half of the keys were deleted
    EXPECT_EQ(engine.size(), (kThreads * kOpsPerThread) / 2);
}

TEST(StorageEngineTest, MemoryOnlyEngineNeverFlushes) {
    StorageOptions options;
    options.memtable_bytes = 1;
    StorageEngine engine(options);
    EXPECT_FALSE(engine.is_persistent());
    for (int i = 0; i < 100; ++i) {
        engine.set(std::to_string(i), "v");
    }
    engine.flush();
    engine.sync();
    EXPECT_EQ(engine.sstable_count(), 0U);
    EXPECT_EQ(engine.size(), 100U);
}
