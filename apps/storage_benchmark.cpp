// Measures the storage engine directly, without the network: lookups in memory and in
// SSTables, write latency while flushes run, and restart time.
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
    std::printf("Lookups: %llu keys with 100-byte values in %zu SSTables (written in %.1f s)\n",
                static_cast<unsigned long long>(kKeys), engine.sstable_count(),
                seconds_since(start));
    for (std::uint64_t i = 0; i < 100000; ++i) {
        engine.set(key_name(2 * kKeys + i), value);
    }
    for (int threads : {1, 8}) {
        measure_lookups(engine, "in the MemTable (100k keys)", 2 * kKeys, 100000, true, threads);
        measure_lookups(engine, "in an SSTable", 0, kKeys, true, threads);
        measure_lookups(engine, "missing from every level", 5 * kKeys, kKeys, false, threads);
    }
}

void write_latency(const std::filesystem::path& dir, const char* label, std::size_t memtable) {
    constexpr int kWrites = 6000;
    StorageOptions options;
    options.data_dir = dir / ("writes-" + std::to_string(memtable));
    options.memtable_bytes = memtable;
    StorageEngine engine(options);

    const std::string value(4096, 'v');
    std::vector<double> micros;
    for (int i = 0; i < kWrites; ++i) {
        const auto start = Clock::now();
        engine.set(key_name(static_cast<std::uint64_t>(i)), value);
        micros.push_back(seconds_since(start) * 1e6);
    }
    std::sort(micros.begin(), micros.end());
    const auto at = [&](double p) {
        return micros[static_cast<std::size_t>(p * (kWrites - 1))] / 1000;
    };
    std::printf("  %-18s %2zu flushes   p50 %.2f   p99 %.2f   p99.9 %.2f   max %.2f ms\n", label,
                engine.sstable_count(), at(0.50), at(0.99), at(0.999), at(1.0));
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
    std::uintmax_t bytes = 0;
    for (const auto& entry : std::filesystem::directory_iterator(options.data_dir)) {
        bytes += entry.file_size();
    }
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
        std::printf("Write latency: one client, 4 KiB values, fdatasync() on every write\n");
        write_latency(dir, "without flushes", 1024 * kMiB);
        write_latency(dir, "4 MiB MemTable", 4 * kMiB);
        restart_time(dir);
    } catch (const std::exception& e) {
        std::cerr << "Error: " << e.what() << "\n";
        return 1;
    }
    return 0;
}
