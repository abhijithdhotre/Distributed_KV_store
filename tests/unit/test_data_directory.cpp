#include <gtest/gtest.h>

#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <optional>
#include <stdexcept>
#include <string>
#include <vector>

#include "storage/data_directory.hpp"
#include "support/storage_test_utils.hpp"

using namespace kv::storage;
using kv::test::TempDir;

namespace {

void write_file(const std::filesystem::path& path, const std::string& bytes = "") {
    std::ofstream(path, std::ios::binary | std::ios::trunc) << bytes;
}

}  // namespace

TEST(DataDirectoryTest, NamesFilesAndListsThemByNumber) {
    TempDir tmp;
    EXPECT_EQ(wal_path(tmp.path(), 7).filename(), "wal-000007.log");
    EXPECT_EQ(sstable_path(tmp.path(), 12345678).filename(), "sst-12345678.sst");

    // 1000000 sorts before 999999 as text, but must come after it as a number.
    for (std::uint64_t number : {1000000U, 2U, 999999U}) {
        write_file(wal_path(tmp.path(), number));
    }
    write_file(sstable_path(tmp.path(), 5));
    for (const char* other : {"MANIFEST", "MANIFEST.tmp", "LOCK", "kv.wal", "wal-.log", "wal-1x.log",
                              "wal--1.log", "sst-1.log", "wal-99999999999999999999999.log"}) {
        write_file(tmp.file(other));
    }

    const DataFiles files = list_data_files(tmp.path());
    EXPECT_EQ(files.wals, (std::vector<std::uint64_t>{2, 999999, 1000000}));
    EXPECT_EQ(files.sstables, (std::vector<std::uint64_t>{5}));
}

TEST(DataDirectoryTest, LockKeepsASecondOwnerOut) {
    TempDir tmp;
    {
        const DirectoryLock lock(tmp.path());
        EXPECT_THROW(DirectoryLock(tmp.path()), std::runtime_error);
    }
    EXPECT_NO_THROW(DirectoryLock(tmp.path()));
}

TEST(ManifestTest, RoundTripsAndReplaces) {
    TempDir tmp;
    EXPECT_EQ(load_manifest(tmp.path()), std::nullopt);

    commit_manifest(tmp.path(), Manifest{});
    EXPECT_EQ(load_manifest(tmp.path()), Manifest{});

    const Manifest manifest{0xFEDCBA9876543210ULL, {9, 7, 1}};
    commit_manifest(tmp.path(), manifest);
    EXPECT_EQ(load_manifest(tmp.path()), manifest);

    // What a crash while writing the next manifest leaves behind.
    write_file(tmp.file("MANIFEST.tmp"), "half a manifest");
    EXPECT_EQ(load_manifest(tmp.path()), manifest);
    commit_manifest(tmp.path(), Manifest{3, {2}});
    EXPECT_EQ(load_manifest(tmp.path()), (Manifest{3, {2}}));
}

TEST(ManifestTest, AnyDamagedByteOrTruncationIsAnError) {
    TempDir tmp;
    commit_manifest(tmp.path(), Manifest{4, {3, 1}});
    std::string good;
    {
        std::ifstream in(tmp.file("MANIFEST"), std::ios::binary);
        good.assign(std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>());
    }
    for (std::size_t pos = 0; pos < good.size(); ++pos) {
        std::string bad = good;
        bad[pos] = static_cast<char>(bad[pos] ^ 0x01);
        write_file(tmp.file("MANIFEST"), bad);
        EXPECT_THROW(load_manifest(tmp.path()), std::runtime_error) << "byte " << pos;

        write_file(tmp.file("MANIFEST"), good.substr(0, pos));
        EXPECT_THROW(load_manifest(tmp.path()), std::runtime_error) << "truncated to " << pos;
    }
}
