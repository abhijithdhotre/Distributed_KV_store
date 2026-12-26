#include <gtest/gtest.h>

#include <fcntl.h>

#include <array>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iterator>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>

#include "common/byte_order.hpp"
#include "storage/file_io.hpp"
#include "support/storage_test_utils.hpp"

using namespace kv::storage;
using kv::test::ScopedFileSizeLimit;
using kv::test::TempDir;

namespace {

std::span<const std::uint8_t> as_bytes(std::string_view text) {
    return {reinterpret_cast<const std::uint8_t*>(text.data()), text.size()};
}

std::string read_all(const std::filesystem::path& path) {
    std::ifstream in(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

}  // namespace

TEST(ByteOrderTest, WritesMostSignificantByteFirstAndReadsItBack) {
    std::array<std::uint8_t, 8> buf{};

    kv::write_u16_be(buf.data(), 0xFE01);
    EXPECT_EQ(buf[0], 0xFE);
    EXPECT_EQ(buf[1], 0x01);
    EXPECT_EQ(kv::read_u16_be(buf.data()), 0xFE01);

    kv::write_u32_be(buf.data(), 0xFEDCBA98U);
    EXPECT_EQ(buf[0], 0xFE);
    EXPECT_EQ(buf[3], 0x98);
    EXPECT_EQ(kv::read_u32_be(buf.data()), 0xFEDCBA98U);

    kv::write_u64_be(buf.data(), 0xFEDCBA9876543210ULL);
    EXPECT_EQ(buf[0], 0xFE);
    EXPECT_EQ(buf[7], 0x10);
    EXPECT_EQ(kv::read_u64_be(buf.data()), 0xFEDCBA9876543210ULL);
}

TEST(FileIoTest, WritesAndReadsAtAnOffset) {
    TempDir tmp;
    const auto path = tmp.file("f");
    const auto fd = open_file(path, O_CREAT | O_RDWR);
    write_all_at(fd.get(), as_bytes("hello world"), 0, path);
    write_all_at(fd.get(), as_bytes("there"), 6, path);
    EXPECT_EQ(file_size(fd.get(), path), 11U);

    std::array<std::uint8_t, 5> out{};
    read_exact_at(fd.get(), out, 6, path);
    EXPECT_EQ(std::string(out.begin(), out.end()), "there");

    // Asking for more than the file holds must not return partly filled data.
    EXPECT_THROW(read_exact_at(fd.get(), out, 7, path), std::runtime_error);
}

TEST(FileIoTest, OpenFailureNamesTheFile) {
    TempDir tmp;
    try {
        open_file(tmp.file("missing"), O_RDONLY);
        FAIL() << "expected an exception";
    } catch (const std::system_error& e) {
        EXPECT_EQ(e.code().value(), ENOENT);
        EXPECT_NE(std::string(e.what()).find("missing"), std::string::npos);
    }
}

TEST(FileIoTest, CreatesMissingDirectories) {
    TempDir tmp;
    create_directories_durably(tmp.path() / "a" / "b" / "c");
    EXPECT_TRUE(std::filesystem::is_directory(tmp.path() / "a" / "b" / "c"));

    create_directories_durably(tmp.path() / "a" / "b" / "c");       // Already there.
    create_directories_durably((tmp.path() / "d").string() + "/");  // Trailing slash.
    EXPECT_TRUE(std::filesystem::is_directory(tmp.path() / "d"));
}

TEST(FileIoTest, ReplaceFileAtomically) {
    TempDir tmp;
    const auto path = tmp.file("f");

    replace_file_atomically(path, as_bytes("first"));
    EXPECT_EQ(read_all(path), "first");
    replace_file_atomically(path, as_bytes("2nd"));
    EXPECT_EQ(read_all(path), "2nd");

    // Running out of space before the rename leaves the old contents and no temporary file.
    {
        ScopedFileSizeLimit disk_full(100);
        EXPECT_THROW(replace_file_atomically(path, as_bytes(std::string(4096, 'x'))),
                     std::system_error);
    }
    EXPECT_EQ(read_all(path), "2nd");
    EXPECT_FALSE(std::filesystem::exists(tmp.file("f.tmp")));
}

TEST(FileIoTest, FailedRenameIsReportedAsUnknownOutcome) {
    TempDir tmp;
    const auto path = tmp.file("f");
    std::filesystem::create_directories(path);  // A file can't be renamed over a directory.
    EXPECT_THROW(replace_file_atomically(path, as_bytes("x")), ReplaceOutcomeUnknown);
}
