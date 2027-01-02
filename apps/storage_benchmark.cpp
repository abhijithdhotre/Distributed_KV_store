// Measures the storage engine directly, without the network: lookups in memory and in
// SSTables, the effect of many overwrites and deletes, write latency while flushes and
// compactions run, and restart time.
//
// Usage: kv_storage_benchmark <empty or new directory>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <exception>
#include <filesystem>
#include <iostream>
#include <memory>
#include <random>
#include <string>
#include <thread>
#include <vector>

#include "storage/storage_engine.hpp"

using kv::storage::StorageEngine;
using kv::storage::StorageOptions;
using kv::storage::SyncPolicy;
using Clock = std::chrono::steady_clock;

namespace {

constexpr std::size_t kMiB = 1024 * 1024;

double seconds_since(Clock::time_point start) {
    return std::chrono::duration<double>(Clock::now() - start).count();
}

std::string key_name(std::uint64_t i) {
    std::string digits = std::to_string(i);
    return "key_" + std::string(12 - digits.size(), '0') + digits;
}

// Looks up random keys key_name(first .. first + count - 1) from several threads.
void measure_lookups(const StorageEngine& engine, const char* label, std::uint64_t first,
                     std::uint64_t count, bool expect_found, int threads) {
    constexpr int kLookups = 300000;
    std::atomic<int> wrong{0};
    const auto start = Clock::now();
    std::vector<std::thread> workers;
    for (int t = 0; t < threads; ++t) {
        workers.emplace_back([&, t] {
            std::mt19937_64 rng(static_cast<std::uint64_t>(t) + 1);
            for (int i = 0; i < kLookups; ++i) {
                if (engine.get(key_name(first + rng() % count)).has_value() != expect_found) {
                    ++wrong;
                }
            }
        });
    }
    for (std::thread& worker : workers) {
        worker.join();
    }
    const double seconds = seconds_since(start);
    std::printf("  %-34s %d thread%s %8.0f ns/lookup %12.0f lookups/s\n", label, threads,
                threads == 1 ? " " : "s", seconds * 1e9 / kLookups, kLookups * threads / seconds);
    if (wrong > 0) {
        std::printf("  ERROR: %d wrong results\n", wrong.load());
    }
}

// Returns once no compaction has changed the number of SSTables for half a second.
void wait_until_settled(const StorageEngine& engine) {
    std::size_t count = engine.sstable_count();
    for (auto since = Clock::now(); seconds_since(since) < 0.5;) {
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
        if (engine.sstable_count() != count) {
            count = engine.sstable_count();
            since = Clock::now();
        }
    }
}

void lookups(const std::filesystem::path& dir) {
    constexpr std::uint64_t kKeys = 1000000;
    StorageOptions options;
    options.data_dir = dir / "lookups";
    options.sync_policy = SyncPolicy::Manual;
    StorageEngine engine(options);

    const std::string value(100, 'v');
    const auto start = Clock::now();
    for (std::uint64_t i = 0; i < kKeys; ++i) {
        // Scattered insertion order, so every SSTable covers the whole key range.
        engine.set(key_name(i * 7919 % kKeys), value);
    }
    engine.flush();
    const double seconds = seconds_since(start);
    wait_until_settled(engine);
    std::printf("Lookups: %llu keys with 100-byte values, SSTables: %zu (written in %.1f s)\n",
                static_cast<unsigned long long>(kKeys), engine.sstable_count(), seconds);
    for (std::uint64_t i = 0; i < 100000; ++i) {
        engine.set(key_name(2 * kKeys + i), value);
    }
    for (int threads : {1, 8}) {
        measure_lookups(engine, "in the MemTable (100k keys)", 2 * kKeys, 100000, true, threads);
        measure_lookups(engine, "in an SSTable", 0, kKeys, true, threads);
        measure_lookups(engine, "missing from every level", 5 * kKeys, kKeys, false, threads);
    }
}

std::uintmax_t directory_bytes(const std::filesystem::path& dir) {
    std::uintmax_t bytes = 0;
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
        bytes += entry.file_size();
    }
    return bytes;
}

// Makes most of what was ever written obsolete: keeps overwriting one set of keys, and creates
// and deletes those of another.
void overwrites_and_deletes(const std::filesystem::path& dir) {
    constexpr std::uint64_t kKeys = 200000;
    constexpr int kWrites = 3000000;
    StorageOptions options;
    options.data_dir = dir / "churn";
    options.sync_policy = SyncPolicy::Manual;
    options.memtable_bytes = 4 * kMiB;
    StorageEngine engine(options);

    const std::string value(100, 'v');
    std::mt19937_64 rng(1);
    const auto start = Clock::now();
    for (std::uint64_t i = 0; i < kKeys; ++i) {
        engine.set(key_name(i), value);
    }
    for (int i = 0; i < kWrites; ++i) {
        const std::uint64_t key = rng() % kKeys;
        switch (rng() % 10) {
            case 0:
                engine.set(key_name(kKeys + key), value);
                break;
            case 1:
                engine.del(key_name(kKeys + key));
                break;
            default:
                engine.set(key_name(key), value);
        }
    }
    for (std::uint64_t i = 0; i < kKeys; ++i) {
        engine.del(key_name(kKeys + i));
    }
    engine.flush();
    const double seconds = seconds_since(start);
    wait_until_settled(engine);

    const double live_bytes = static_cast<double>(kKeys * (key_name(0).size() + value.size()));
    std::printf("Overwrites and deletes: %d in %.1f s, %.0f MiB of live data\n", kWrites, seconds,
                live_bytes / kMiB);
    std::printf("  %zu SSTables, %.0f MiB on disk\n", engine.sstable_count(),
                static_cast<double>(directory_bytes(options.data_dir)) / kMiB);
    const kv::storage::StorageStats stats = engine.stats();
    std::printf("  written to SSTables: %.0f MiB by flushes, %.0f MiB by compactions\n",
                static_cast<double>(stats.bytes_flushed) / kMiB,
                static_cast<double>(stats.bytes_compacted) / kMiB);
    measure_lookups(engine, "live key", 0, kKeys, true, 1);
    measure_lookups(engine, "deleted key", kKeys, kKeys, false, 1);
}

// Measures how long single writes take. If `merged_bytes` is not 0, the database already holds
// that much data, which is merged over and over in the meantime.
void write_latency(const std::filesystem::path& dir, const char* label, std::size_t memtable,
                   std::size_t merged_bytes) {
    constexpr std::size_t kWrites = 8000;
    const std::string value(4096, 'v');
    StorageOptions options;
    options.data_dir = dir / ("writes-" + std::to_string(memtable) + "-" +
                              std::to_string(merged_bytes));
    if (merged_bytes > 0) {
        options.sync_policy = SyncPolicy::Manual;
        StorageEngine engine(options);
        for (std::uint64_t i = 0; i < merged_bytes / value.size(); ++i) {
            engine.set(key_name(1000000 + i), value);
        }
        engine.flush();
        options.sync_policy = SyncPolicy::EveryWrite;
    }
    options.memtable_bytes = memtable;
    StorageEngine engine(options);

    std::atomic<bool> done{false};
    int merges = 0;
    std::thread merger([&] {
        while (merged_bytes > 0 && !done) {
            engine.compact();
            ++merges;
        }
    });
    std::vector<double> micros;
    for (std::uint64_t i = 0; i < kWrites; ++i) {
        const auto start = Clock::now();
        engine.set(key_name(i), value);
        micros.push_back(seconds_since(start) * 1e6);
    }
    done = true;
    merger.join();

    std::sort(micros.begin(), micros.end());
    const auto at = [&](double p) {
        return micros[static_cast<std::size_t>(p * (kWrites - 1))] / 1000;
    };
    std::printf("  %-28s p50 %.2f   p99 %.2f   p99.9 %.2f   max %.2f ms", label, at(0.50),
                at(0.99), at(0.999), at(1.0));
    if (merges > 0) {
        std::printf("   (%d merges)", merges);
    }
    std::printf("\n");
}

void restart_time(const std::filesystem::path& dir) {
    constexpr int kWrites = 3000000;
    StorageOptions options;
    options.data_dir = dir / "restart";
    options.sync_policy = SyncPolicy::Manual;
    {
        StorageEngine engine(options);
        const std::string value(100, 'v');
        for (int i = 0; i < kWrites; ++i) {
            engine.set(key_name(static_cast<std::uint64_t>(i % 10000)), value);
        }
    }
    const std::uintmax_t bytes = directory_bytes(options.data_dir);
    const auto start = Clock::now();
    const StorageEngine engine(options);
    std::printf("Restart after %d overwrites of 10,000 keys: %.0f ms, %.0f MiB on disk\n", kWrites,
                seconds_since(start) * 1000, static_cast<double>(bytes) / kMiB);
}

}  // namespace

int main(int argc, char* argv[]) {
    if (argc != 2) {
        std::cerr << "Usage: " << argv[0] << " <empty or new directory>\n";
        return 1;
    }
    const std::filesystem::path dir = argv[1];
    try {
        if (std::filesystem::exists(dir) && !std::filesystem::is_empty(dir)) {
            std::cerr << "Error: " << dir.string() << " is not empty\n";
            return 1;
        }
        lookups(dir);
        overwrites_and_deletes(dir);
        std::printf("Write latency: one client, 4 KiB values, fdatasync() on every write\n");
        write_latency(dir, "no flushes", 1024 * kMiB, 0);
        write_latency(dir, "a flush every 4 MiB", 4 * kMiB, 0);
        write_latency(dir, "while merging 300 MiB", 1024 * kMiB, 300 * kMiB);
        restart_time(dir);
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << "\n";
        return 1;
    }
    return 0;
}
