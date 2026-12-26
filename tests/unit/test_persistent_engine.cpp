#include <gtest/gtest.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "storage/data_directory.hpp"
#include "storage/storage_engine.hpp"
#include "storage/wal.hpp"
#include "support/storage_test_utils.hpp"

using namespace kv::storage;
using kv::test::eventually;
using kv::test::ScopedFileSizeLimit;
using kv::test::TempDir;

namespace {

using Value = std::optional<std::string>;

constexpr std::size_t kNeverFull = 1024 * 1024 * 1024;

StorageOptions options_for(const TempDir& dir, std::size_t memtable_bytes = kNeverFull) {
    StorageOptions options;
    options.data_dir = dir.path();
    options.memtable_bytes = memtable_bytes;
    options.flush_retry_delay = std::chrono::milliseconds(5);
    return options;
}

// Flips one bit of the byte at `offset`.
void damage_file(const std::filesystem::path& path, std::uint64_t offset) {
    std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
    file.seekg(static_cast<std::streamoff>(offset));
    const char byte = static_cast<char>(file.get() ^ 0x01);
    file.seekp(static_cast<std::streamoff>(offset));
    file.put(byte);
    ASSERT_TRUE(file.good());
}

// Lets a test hold the flush thread at one step for as long as it needs.
class FlushGate {
public:
    explicit FlushGate(FlushStep step) : step_(step) {}

    std::function<void(FlushStep)> hook() {
        return [this](FlushStep step) {
            if (step == step_) {
                std::unique_lock<std::mutex> lock(mutex_);
                reached_ = true;
                changed_.notify_all();
                changed_.wait(lock, [this] { return open_; });
            }
        };
    }
    void wait_until_reached() {
        std::unique_lock<std::mutex> lock(mutex_);
        changed_.wait(lock, [this] { return reached_; });
    }
    void open() {
        std::lock_guard<std::mutex> lock(mutex_);
        open_ = true;
        changed_.notify_all();
    }

private:
    const FlushStep step_;
    std::mutex mutex_;
    std::condition_variable changed_;
    bool reached_ = false;
    bool open_ = false;
};

}  // namespace

// ---------------------------------------------------------------------------------------------
// Recovery from the WAL alone

TEST(PersistentEngineTest, ReconstructsStateAcrossRestarts) {
    TempDir dir;
    {
        StorageEngine engine(options_for(dir));
        EXPECT_TRUE(engine.is_persistent());
        engine.set("A", "10");
        engine.set("B", "20");
        engine.set("C", "30");
        engine.set("A", "10_updated");
        EXPECT_TRUE(engine.del("B"));
        EXPECT_FALSE(engine.del("nonexistent"));
        EXPECT_EQ(engine.size(), 2U);
    }
    StorageEngine recovered(options_for(dir));
    EXPECT_EQ(recovered.size(), 2U);
    EXPECT_EQ(recovered.get("A"), Value("10_updated"));
    EXPECT_EQ(recovered.get("B"), std::nullopt);
    EXPECT_EQ(recovered.get("C"), Value("30"));
    EXPECT_EQ(recovered.sstable_count(), 0U);
}

TEST(PersistentEngineTest, FailedWriteIsNotAppliedAndLaterWritesSurviveRestart) {
    TempDir dir;
    {
        StorageEngine engine(options_for(dir));
        engine.set("A", "10");
        {
            ScopedFileSizeLimit disk_full(std::filesystem::file_size(wal_path(dir.path(), 1)) +
                                          100);
            EXPECT_THROW(engine.set("big", std::string(4096, 'x')), std::system_error);
        }
        EXPECT_EQ(engine.get("big"), std::nullopt);
        engine.set("B", "20");  // Acknowledged to the client after the failed write.
    }
    StorageEngine recovered(options_for(dir));
    EXPECT_EQ(recovered.size(), 2U);
    EXPECT_EQ(recovered.get("A"), Value("10"));
    EXPECT_EQ(recovered.get("B"), Value("20"));
    EXPECT_EQ(recovered.get("big"), std::nullopt);
}

// ---------------------------------------------------------------------------------------------
// Flushing and reading across levels

TEST(PersistentEngineTest, FlushMovesDataFromTheWalToAnSSTable) {
    TempDir dir;
    {
        StorageEngine engine(options_for(dir));
        engine.flush();  // Nothing to write.
        EXPECT_EQ(engine.sstable_count(), 0U);

        engine.set("a", "1");
        engine.set("empty", "");
        engine.flush();
        EXPECT_EQ(engine.sstable_count(), 1U);
        EXPECT_EQ(engine.get("a"), Value("1"));
        EXPECT_EQ(engine.get("empty"), Value(""));
        EXPECT_EQ(engine.get("b"), std::nullopt);
        EXPECT_EQ(engine.size(), 2U);
        EXPECT_TRUE(
            eventually([&] { return !std::filesystem::exists(wal_path(dir.path(), 1)); }));
    }
    // Only the SSTable is left to recover from.
    const DataFiles files = list_data_files(dir.path());
    ASSERT_EQ(files.wals.size(), 1U);
    EXPECT_EQ(std::filesystem::file_size(wal_path(dir.path(), files.wals[0])), 0U);

    StorageEngine recovered(options_for(dir));
    EXPECT_EQ(recovered.sstable_count(), 1U);
    EXPECT_EQ(recovered.get("a"), Value("1"));
    EXPECT_EQ(recovered.get("empty"), Value(""));
    EXPECT_EQ(recovered.size(), 2U);
}

TEST(PersistentEngineTest, DeletedKeyStaysDeletedWhenItsValueIsInAnOlderSSTable) {
    TempDir dir;
    {
        StorageEngine engine(options_for(dir));
        engine.set("name", "Ram");
        engine.set("other", "x");
        engine.flush();  // SSTable 1: name = "Ram"
        EXPECT_TRUE(engine.del("name"));
        EXPECT_EQ(engine.get("name"), std::nullopt);  // The tombstone is in memory...
        engine.flush();
        EXPECT_EQ(engine.sstable_count(), 2U);
        EXPECT_EQ(engine.get("name"), std::nullopt);  // ...and now in SSTable 2.
        EXPECT_FALSE(engine.del("name"));
        EXPECT_EQ(engine.size(), 1U);
    }
    StorageEngine engine(options_for(dir));
    EXPECT_EQ(engine.get("name"), std::nullopt);
    EXPECT_EQ(engine.size(), 1U);

    engine.set("name", "Sita");
    EXPECT_EQ(engine.get("name"), Value("Sita"));
    engine.flush();
    EXPECT_EQ(engine.get("name"), Value("Sita"));
    EXPECT_EQ(engine.size(), 2U);
}

TEST(PersistentEngineTest, DeleteFindsKeysThatExistOnlyOnDisk) {
    TempDir dir;
    StorageEngine engine(options_for(dir));
    engine.set("k", "v");
    engine.flush();

    EXPECT_FALSE(engine.del("unknown"));
    EXPECT_TRUE(engine.del("k"));
    EXPECT_FALSE(engine.del("k"));
    EXPECT_EQ(engine.get("k"), std::nullopt);
}

TEST(PersistentEngineTest, FullMemTableIsFlushedInTheBackground) {
    TempDir dir;
    StorageEngine engine(options_for(dir, 10 * 1024));
    for (int i = 0; i < 1000; ++i) {
        engine.set("key" + std::to_string(i), "value" + std::to_string(i));
    }
    EXPECT_GE(engine.sstable_count(), 5U);
    EXPECT_EQ(engine.size(), 1000U);
    for (int i = 0; i < 1000; ++i) {
        ASSERT_EQ(engine.get("key" + std::to_string(i)), Value("value" + std::to_string(i)));
    }
    // Old WALs do not pile up: at most the active one, one being flushed, and one that is
    // just about to be deleted.
    EXPECT_LE(list_data_files(dir.path()).wals.size(), 3U);
}

TEST(PersistentEngineTest, OverwritingTheSameKeyStillLimitsTheWal) {
    TempDir dir;
    StorageEngine engine(options_for(dir, 10 * 1024));
    for (int i = 0; i < 2000; ++i) {
        engine.set("counter", std::to_string(i));  // The MemTable never holds more than this.
    }
    EXPECT_GE(engine.sstable_count(), 1U);
    EXPECT_EQ(engine.get("counter"), Value("1999"));
    for (std::uint64_t number : list_data_files(dir.path()).wals) {
        std::error_code ec;  // The file may be deleted at any moment.
        const auto bytes = std::filesystem::file_size(wal_path(dir.path(), number), ec);
        if (!ec) {
            EXPECT_LT(bytes, 11 * 1024U);
        }
    }
}

TEST(PersistentEngineTest, ServesReadsAndWritesWhileFlushing) {
    TempDir dir;
    FlushGate gate(FlushStep::Started);
    StorageOptions options = options_for(dir, 1000);  // Full after 8 small entries.
    options.on_flush_step = gate.hook();
    StorageEngine engine(options);

    engine.set("first", "1");
    engine.set("second", "2");
    std::thread flusher([&] { engine.flush(); });
    gate.wait_until_reached();

    // The data is now only in the read-only MemTable.
    EXPECT_EQ(engine.get("first"), Value("1"));
    EXPECT_EQ(engine.get("unknown"), std::nullopt);
    EXPECT_EQ(engine.size(), 2U);
    EXPECT_TRUE(engine.del("first"));
    EXPECT_FALSE(engine.del("first"));
    engine.set("second", "2b");
    EXPECT_EQ(engine.get("first"), std::nullopt);
    EXPECT_EQ(engine.get("second"), Value("2b"));
    EXPECT_EQ(engine.size(), 1U);

    // Fill the second MemTable too. The next write has to wait instead of using more memory.
    std::atomic<int> written{0};
    std::thread writer([&] {
        for (int i = 0; i < 20; ++i) {
            engine.set("k" + std::to_string(i), "v");
            ++written;
        }
    });
    EXPECT_TRUE(eventually([&] { return written.load() >= 5; }));
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    EXPECT_LT(written.load(), 10);
    EXPECT_EQ(engine.get("k0"), Value("v"));  // Reads never wait.

    gate.open();
    writer.join();
    flusher.join();
    EXPECT_EQ(written.load(), 20);
    EXPECT_EQ(engine.size(), 21U);
    EXPECT_EQ(engine.get("second"), Value("2b"));
}

// ---------------------------------------------------------------------------------------------
// Failures

TEST(PersistentEngineTest, FullDiskDuringFlushLosesNothingAndRecoversByItself) {
    TempDir dir;
    {
        StorageEngine engine(options_for(dir, 1000));  // Full after 8 entries of this size.
        const auto key = [](int i) { return std::string("k") + static_cast<char>('a' + i); };
        int stored = 0;
        {
            // Enough for the WAL of one MemTable (136 bytes), but not for its SSTable.
            ScopedFileSizeLimit disk_full(160);
            EXPECT_THROW(
                {
                    for (; stored < 26; ++stored) {
                        engine.set(key(stored), "vv");
                    }
                },
                std::runtime_error);
            EXPECT_EQ(stored, 16);  // Two full MemTables.
            EXPECT_THROW(engine.flush(), std::runtime_error);
            EXPECT_EQ(engine.sstable_count(), 0U);
            EXPECT_TRUE(list_data_files(dir.path()).sstables.empty());
            for (int i = 0; i < stored; ++i) {
                EXPECT_EQ(engine.get(key(i)), Value("vv"));
            }
            EXPECT_EQ(engine.get(key(stored)), std::nullopt);
        }
        EXPECT_TRUE(eventually([&] { return engine.sstable_count() == 1; }));
        engine.set("after", "x");
        EXPECT_EQ(engine.size(), 17U);
    }
    StorageEngine recovered(options_for(dir));
    EXPECT_EQ(recovered.size(), 17U);
    EXPECT_EQ(recovered.get("ka"), Value("vv"));
    EXPECT_EQ(recovered.get("after"), Value("x"));
}

TEST(PersistentEngineTest, UnknownManifestOutcomeStopsFlushingUntilRestart) {
    TempDir dir;
    {
        StorageOptions options = options_for(dir);
        options.on_flush_step = [&](FlushStep step) {
            if (step == FlushStep::TableWritten) {
                // Renaming the new manifest over a directory fails.
                std::filesystem::rename(dir.file("MANIFEST"), dir.file("saved"));
                std::filesystem::create_directory(dir.file("MANIFEST"));
            }
        };
        StorageEngine engine(options);
        engine.set("a", "1");
        EXPECT_THROW(engine.flush(), std::runtime_error);
        engine.set("b", "2");  // Still possible: this MemTable has room.
        EXPECT_THROW(engine.flush(), std::runtime_error);
        EXPECT_EQ(engine.get("a"), Value("1"));

        // Whichever manifest a restart finds, the files it needs are there.
        const DataFiles files = list_data_files(dir.path());
        EXPECT_EQ(files.wals.size(), 2U);
        EXPECT_EQ(files.sstables.size(), 1U);
    }
    std::filesystem::remove(dir.file("MANIFEST"));
    std::filesystem::rename(dir.file("saved"), dir.file("MANIFEST"));
    StorageEngine recovered(options_for(dir));
    EXPECT_EQ(recovered.get("a"), Value("1"));
    EXPECT_EQ(recovered.get("b"), Value("2"));
}

TEST(PersistentEngineTest, DamagedBlockIsAnErrorAndNeverAnOlderValue) {
    TempDir dir;
    StorageEngine engine(options_for(dir));
    engine.set("k", "old");
    engine.flush();
    engine.set("k", "new");
    engine.flush();

    const auto newest = list_data_files(dir.path()).sstables.back();
    damage_file(sstable_path(dir.path(), newest), 3);
    EXPECT_THROW(engine.get("k"), std::runtime_error);
    EXPECT_THROW(engine.del("k"), std::runtime_error);

    engine.set("k", "newer");  // Found in memory, so the damaged block is not needed.
    EXPECT_EQ(engine.get("k"), Value("newer"));
}

TEST(PersistentEngineTest, RefusesToStartWithMissingOrDamagedFiles) {
    TempDir dir;
    {
        StorageEngine engine(options_for(dir));
        engine.set("k", "v");
        engine.flush();
    }
    const auto table = sstable_path(dir.path(), list_data_files(dir.path()).sstables.at(0));

    std::filesystem::rename(dir.file("MANIFEST"), dir.file("saved"));
    EXPECT_THROW(StorageEngine{options_for(dir)}, std::runtime_error);
    std::filesystem::rename(dir.file("saved"), dir.file("MANIFEST"));

    std::filesystem::rename(table, dir.file("saved"));
    EXPECT_THROW(StorageEngine{options_for(dir)}, std::system_error);
    std::filesystem::rename(dir.file("saved"), table);

    damage_file(table, std::filesystem::file_size(table) - 1);
    EXPECT_THROW(StorageEngine{options_for(dir)}, std::runtime_error);
    damage_file(table, std::filesystem::file_size(table) - 1);  // Flips the bit back.

    EXPECT_EQ(StorageEngine(options_for(dir)).get("k"), Value("v"));
}

TEST(PersistentEngineTest, RejectsInvalidOptionsAndASecondEngineOnTheSameDirectory) {
    TempDir dir;
    EXPECT_THROW(StorageEngine{options_for(dir, 0)}, std::invalid_argument);

    StorageEngine engine(options_for(dir));
    EXPECT_THROW(StorageEngine{options_for(dir)}, std::runtime_error);
    engine.set("k", "v");  // The first one is unaffected.
    EXPECT_EQ(engine.get("k"), Value("v"));
}

// ---------------------------------------------------------------------------------------------
// Recovery with several files

TEST(PersistentEngineTest, DeletesLeftoversOfAnInterruptedFlush) {
    TempDir dir;
    {
        StorageEngine engine(options_for(dir));
        engine.set("k", "v1");
        engine.flush();
        engine.set("k", "v2");
    }
    // An SSTable that the manifest does not list, and a WAL that is already flushed.
    std::ofstream(sstable_path(dir.path(), 50)) << "incomplete";
    {
        Wal stale(wal_path(dir.path(), 1));
        stale.append_set("k", "stale");
    }

    StorageEngine engine(options_for(dir));
    EXPECT_EQ(engine.get("k"), Value("v2"));
    EXPECT_FALSE(std::filesystem::exists(sstable_path(dir.path(), 50)));
    EXPECT_FALSE(std::filesystem::exists(wal_path(dir.path(), 1)));

    engine.flush();  // New files get higher numbers than any seen before.
    EXPECT_GT(list_data_files(dir.path()).sstables.back(), 50U);
}

TEST(PersistentEngineTest, RecoversAnUnflushedMemTableFromTheOlderWal) {
    TempDir dir;
    {
        Wal older(wal_path(dir.path(), 1));
        older.append_set("a", "old");
        older.append_set("b", "old");
        older.append_set("c", "old");
        Wal newer(wal_path(dir.path(), 2));
        newer.append_set("a", "new");
        newer.append_delete("b");
    }
    StorageEngine engine(options_for(dir));
    const auto check = [&] {
        EXPECT_EQ(engine.get("a"), Value("new"));
        EXPECT_EQ(engine.get("b"), std::nullopt);
        EXPECT_EQ(engine.get("c"), Value("old"));
        EXPECT_EQ(engine.size(), 2U);
    };
    check();
    EXPECT_TRUE(eventually([&] {
        return engine.sstable_count() == 1 && !std::filesystem::exists(wal_path(dir.path(), 1));
    }));
    check();
}

TEST(PersistentEngineTest, TornRecordIsOnlyAcceptedAtTheEndOfTheNewestWal) {
    TempDir dir;
    const auto older_path = wal_path(dir.path(), 1);
    const auto newer_path = wal_path(dir.path(), 2);
    {
        Wal older(older_path);
        older.append_set("a", "1");
        older.append_set("b", "2");
        Wal newer(newer_path);
        newer.append_set("c", "3");
    }
    std::filesystem::resize_file(older_path, std::filesystem::file_size(older_path) - 1);

    // "c" was written after "b", so losing only "b" can't be the result of a crash.
    EXPECT_THROW(StorageEngine{options_for(dir)}, std::runtime_error);

    // With nothing in the newer WAL, the older one was still in use, and "b" is a torn write.
    std::filesystem::resize_file(newer_path, 0);
    StorageEngine engine(options_for(dir));
    EXPECT_EQ(engine.get("a"), Value("1"));
    EXPECT_EQ(engine.get("b"), std::nullopt);
    engine.set("d", "4");
    EXPECT_EQ(engine.size(), 2U);
}

TEST(PersistentEngineTest, AdoptsTheWalOfEarlierVersions) {
    TempDir dir;
    {
        Wal legacy(dir.file("kv.wal"));
        legacy.append_set("a", "1");
        legacy.append_set("b", "2");
        legacy.append_delete("a");
    }
    for (int start = 0; start < 2; ++start) {
        StorageEngine engine(options_for(dir));
        EXPECT_EQ(engine.get("a"), std::nullopt);
        EXPECT_EQ(engine.get("b"), Value("2"));
        EXPECT_FALSE(std::filesystem::exists(dir.file("kv.wal")));
    }

    // Once there is a newer database, an old WAL must neither replace it nor be deleted.
    {
        Wal legacy(dir.file("kv.wal"));
        legacy.append_set("b", "old");
    }
    StorageEngine engine(options_for(dir));
    EXPECT_EQ(engine.get("b"), Value("2"));
    EXPECT_TRUE(std::filesystem::exists(dir.file("kv.wal")));
}

// ---------------------------------------------------------------------------------------------
// Randomized and concurrent use

TEST(PersistentEngineTest, RandomOperationsMatchReferenceModelAcrossFlushesAndRestarts) {
    // Few keys and values, so overwrites, deletes and re-creations happen constantly.
    // Includes the empty key and the empty value (the binary protocol allows both).
    const std::vector<std::string> keys = {"",     "a",    "b",   "ab", std::string("k\0", 2),
                                           "\x80", "\xff", "key"};
    const std::vector<std::string> values = {"", "v", "value with spaces",
                                             std::string("\0\n", 2), std::string(300, 'x')};

    for (const std::size_t memtable_bytes : {kNeverFull, std::size_t{4000}, std::size_t{500}}) {
        SCOPED_TRACE("memtable_bytes = " + std::to_string(memtable_bytes));
        TempDir dir;
        StorageOptions options = options_for(dir, memtable_bytes);
        options.sync_policy = SyncPolicy::Manual;

        std::mt19937 rng(4242);  // Fixed seed: any failure reproduces exactly.
        std::map<std::string, std::string> model;
        auto engine = std::make_unique<StorageEngine>(options);

        for (int op = 0; op < 3000; ++op) {
            const std::string& key = keys[rng() % keys.size()];
            if (rng() % 3 == 0) {
                ASSERT_EQ(engine->del(key), model.erase(key) > 0) << "operation " << op;
            } else {
                const std::string& value = values[rng() % values.size()];
                engine->set(key, value);
                model[key] = value;
            }

            const bool restart = op % 250 == 249;
            if (restart) {
                engine.reset();
                engine = std::make_unique<StorageEngine>(options);
            }
            for (const std::string& k : keys) {
                const auto it = model.find(k);
                const Value expected = it == model.end() ? std::nullopt : Value(it->second);
                ASSERT_EQ(engine->get(k), expected)
                    << "key " << ::testing::PrintToString(k) << " after operation " << op;
            }
            if (restart || op % 100 == 0) {
                ASSERT_EQ(engine->size(), model.size()) << "after operation " << op;
            }
        }
        if (memtable_bytes != kNeverFull) {
            EXPECT_GT(engine->sstable_count(), 20U);
        }
    }
}

TEST(PersistentEngineTest, ConcurrentClientsAlwaysSeeTheirOwnWritesAndNeverOlderOnes) {
    constexpr int kWriters = 4;
    constexpr int kKeysPerWriter = 40;
    constexpr int kRounds = 40;

    TempDir dir;
    StorageOptions options = options_for(dir, 8 * 1024);
    options.sync_policy = SyncPolicy::Manual;
    auto engine = std::make_unique<StorageEngine>(options);
    const auto key_of = [](int writer, int i) {
        return "w" + std::to_string(writer) + "_" + std::to_string(i);
    };

    std::atomic<bool> done{false};
    std::vector<std::thread> threads;
    for (int w = 0; w < kWriters; ++w) {
        threads.emplace_back([&, w] {
            for (int round = 0; round < kRounds; ++round) {
                for (int i = 0; i < kKeysPerWriter; ++i) {
                    const std::string key = key_of(w, i);
                    engine->set(key, std::to_string(round));
                    EXPECT_EQ(engine->get(key), Value(std::to_string(round)));
                    if ((round + i) % 5 == 0) {
                        EXPECT_TRUE(engine->del(key));
                        EXPECT_EQ(engine->get(key), std::nullopt);
                    }
                }
            }
        });
    }
    // Rounds only go up, so a reader that sees a value go down was served stale data.
    for (int r = 0; r < 3; ++r) {
        threads.emplace_back([&, r] {
            std::mt19937 rng(static_cast<unsigned>(r));
            std::map<std::string, int> last_seen;
            while (!done) {
                const std::string key = key_of(static_cast<int>(rng() % kWriters),
                                               static_cast<int>(rng() % kKeysPerWriter));
                if (const Value value = engine->get(key)) {
                    int& last = last_seen[key];
                    const int round = std::stoi(*value);
                    EXPECT_GE(round, last) << key;
                    last = round;
                }
            }
        });
    }
    for (int w = 0; w < kWriters; ++w) {
        threads[static_cast<std::size_t>(w)].join();
    }
    done = true;
    for (std::size_t t = kWriters; t < threads.size(); ++t) {
        threads[t].join();
    }
    EXPECT_GT(engine->sstable_count(), 5U);

    std::size_t expected_live = 0;
    for (int i = 0; i < kKeysPerWriter; ++i) {
        expected_live += (kRounds - 1 + i) % 5 != 0 ? kWriters : 0;
    }
    EXPECT_EQ(engine->size(), expected_live);
    engine = nullptr;
    EXPECT_EQ(StorageEngine(options).size(), expected_live);
}

TEST(PersistentEngineTest, OnlyOneOfSeveralConcurrentDeletesSucceeds) {
    constexpr int kThreads = 4;
    constexpr int kKeys = 400;
    TempDir dir;
    StorageOptions options = options_for(dir, 2000);
    options.sync_policy = SyncPolicy::Manual;
    StorageEngine engine(options);
    for (int i = 0; i < kKeys; ++i) {
        engine.set("key" + std::to_string(i), "v");
    }

    // Tombstones fill MemTables too, so SSTables keep changing while deletes search them.
    std::vector<std::atomic<int>> successes(kKeys);
    std::vector<std::thread> threads;
    for (int t = 0; t < kThreads; ++t) {
        threads.emplace_back([&] {
            for (int i = 0; i < kKeys; ++i) {
                successes[static_cast<std::size_t>(i)] += engine.del("key" + std::to_string(i));
            }
        });
    }
    for (std::thread& thread : threads) {
        thread.join();
    }
    for (int i = 0; i < kKeys; ++i) {
        EXPECT_EQ(successes[static_cast<std::size_t>(i)].load(), 1) << "key" << i;
    }
    EXPECT_EQ(engine.size(), 0U);
}
