#include <gtest/gtest.h>

#include <fcntl.h>
#include <unistd.h>

#include <cstdint>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include "common/crc32.hpp"
#include "storage/wal.hpp"
#include "support/storage_test_utils.hpp"

using namespace kv;
using namespace kv::storage;
using kv::test::ScopedFileSizeLimit;
using kv::test::TempDir;

namespace {

std::vector<WalRecord> replay_all(const std::filesystem::path& path) {
    Wal wal(path);
    std::vector<WalRecord> records;
    wal.replay([&](const WalRecord& r) { records.push_back(r); });
    return records;
}

}  // namespace

TEST(Crc32Test, StandardTestVectorsAndIncremental) {
    // IEEE 802.3 standard check value for "123456789" is 0xCBF43926
    EXPECT_EQ(compute_crc32(std::string_view("")), 0x00000000U);
    EXPECT_EQ(compute_crc32(std::string_view("123456789")), 0xCBF43926U);

    // Incremental computation across chunks must match single-pass computation
    std::uint32_t c1 = compute_crc32(std::string_view("1234"));
    std::uint32_t c2 = compute_crc32(std::string_view("56789"), c1);
    EXPECT_EQ(c2, 0xCBF43926U);
}

TEST(Crc32Test, MatchesAnotherImplementationAtEveryLengthAndSplit) {
    std::string data(1000, '\0');
    for (std::size_t i = 0; i < data.size(); ++i) {
        data[i] = static_cast<char>(i * 31 + 7);
    }
    const std::string_view view(data);
    // From Python's zlib.crc32().
    EXPECT_EQ(compute_crc32(view), 0x8902161EU);
    EXPECT_EQ(compute_crc32(view.substr(0, 7)), 0x3E483922U);
    EXPECT_EQ(compute_crc32(view.substr(0, 8)), 0xA7560428U);
    EXPECT_EQ(compute_crc32(view.substr(0, 9)), 0xCA12FEFEU);
    EXPECT_EQ(compute_crc32(view.substr(3, 500)), 0x0423CF4FU);

    // One byte at a time never uses the eight-byte path, so the two check each other.
    std::uint32_t bytewise = 0;
    for (std::size_t length = 0; length <= data.size(); ++length) {
        ASSERT_EQ(compute_crc32(view.substr(0, length)), bytewise) << length;
        const std::size_t split = length / 3;
        ASSERT_EQ(compute_crc32(view.substr(split, length - split),
                                compute_crc32(view.substr(0, split))),
                  bytewise) << length;
        if (length < data.size()) {
            bytewise = compute_crc32(view.substr(length, 1), bytewise);
        }
    }
}

TEST(WalCodecTest, EncodeDecodeRoundTripSetAndDelete) {
    auto set_bytes = encode_wal_record(WalRecordType::Set, "user:100", "Abhijith");
    ASSERT_EQ(set_bytes.size(), kWalHeaderSize + 8 + 8);

    auto dec_set = decode_wal_record(set_bytes);
    ASSERT_EQ(dec_set.status, WalDecodeStatus::Ok);
    EXPECT_EQ(dec_set.bytes_consumed, set_bytes.size());
    ASSERT_TRUE(dec_set.record.has_value());
    EXPECT_EQ(dec_set.record->type, WalRecordType::Set);
    EXPECT_EQ(dec_set.record->key, "user:100");
    EXPECT_EQ(dec_set.record->value, "Abhijith");

    auto del_bytes = encode_wal_record(WalRecordType::Delete, "user:100");
    ASSERT_EQ(del_bytes.size(), kWalHeaderSize + 8);

    auto dec_del = decode_wal_record(del_bytes);
    ASSERT_EQ(dec_del.status, WalDecodeStatus::Ok);
    EXPECT_EQ(dec_del.bytes_consumed, del_bytes.size());
    ASSERT_TRUE(dec_del.record.has_value());
    EXPECT_EQ(dec_del.record->type, WalRecordType::Delete);
    EXPECT_EQ(dec_del.record->key, "user:100");
    EXPECT_TRUE(dec_del.record->value.empty());
}

TEST(WalCodecTest, BinaryNullBytesRoundTrip) {
    std::string bin_key("k\0ey", 4);
    std::string bin_val("v\0al\0ue", 7);

    auto bytes = encode_wal_record(WalRecordType::Set, bin_key, bin_val);
    auto dec = decode_wal_record(bytes);
    ASSERT_EQ(dec.status, WalDecodeStatus::Ok);
    ASSERT_TRUE(dec.record.has_value());
    EXPECT_EQ(dec.record->key, bin_key);
    EXPECT_EQ(dec.record->value, bin_val);
}

TEST(WalCodecTest, DetectsBitFlipCorruption) {
    auto bytes = encode_wal_record(WalRecordType::Set, "alpha", "beta");

    // Flip a bit in the payload
    auto corrupted_payload = bytes;
    corrupted_payload.back() ^= 0x01;
    EXPECT_EQ(decode_wal_record(corrupted_payload).status, WalDecodeStatus::CorruptedCrc);

    // Flip a bit in the stored CRC
    auto corrupted_crc = bytes;
    corrupted_crc[0] ^= 0x80;
    EXPECT_EQ(decode_wal_record(corrupted_crc).status, WalDecodeStatus::CorruptedCrc);
}

TEST(WalCodecTest, HandlesPartialRecords) {
    auto bytes = encode_wal_record(WalRecordType::Set, "hello", "world");

    // Partial header
    std::span<const std::uint8_t> partial_hdr(bytes.data(), 5);
    EXPECT_EQ(decode_wal_record(partial_hdr).status, WalDecodeStatus::NeedMoreData);

    // Full header, partial payload
    std::span<const std::uint8_t> partial_payload(bytes.data(), bytes.size() - 2);
    EXPECT_EQ(decode_wal_record(partial_payload).status, WalDecodeStatus::NeedMoreData);
}

TEST(WalTest, AppendAndReplaySequence) {
    TempDir tmp;
    auto wal_path = tmp.file();

    {
        Wal wal(wal_path, SyncPolicy::EveryWrite);
        wal.append_set("A", "10");
        wal.append_set("B", "20");
        wal.append_delete("A");
        wal.append_set("C", "30");
    }

    std::vector<WalRecord> replayed;
    {
        Wal wal(wal_path, SyncPolicy::EveryWrite);
        std::size_t count = wal.replay([&](const WalRecord& rec) {
            replayed.push_back(rec);
        });
        EXPECT_EQ(count, 4U);
    }

    ASSERT_EQ(replayed.size(), 4U);
    EXPECT_EQ(replayed[0].type, WalRecordType::Set);
    EXPECT_EQ(replayed[0].key, "A");
    EXPECT_EQ(replayed[0].value, "10");

    EXPECT_EQ(replayed[1].type, WalRecordType::Set);
    EXPECT_EQ(replayed[1].key, "B");
    EXPECT_EQ(replayed[1].value, "20");

    EXPECT_EQ(replayed[2].type, WalRecordType::Delete);
    EXPECT_EQ(replayed[2].key, "A");

    EXPECT_EQ(replayed[3].type, WalRecordType::Set);
    EXPECT_EQ(replayed[3].key, "C");
    EXPECT_EQ(replayed[3].value, "30");
}

TEST(WalTest, TornWriteAtTailIsTruncatedAndHealed) {
    TempDir tmp;
    auto wal_path = tmp.file();

    std::uint64_t valid_size = 0;
    {
        Wal wal(wal_path, SyncPolicy::EveryWrite);
        wal.append_set("A", "10");
        wal.append_set("B", "20");
        wal.append_set("C", "30");
        valid_size = wal.file_size();
    }

    // Simulate a crash (power cut) halfway through writing a 4th record
    auto fourth = encode_wal_record(WalRecordType::Set, "D", "40_incomplete_crash");
    {
        int fd = ::open(wal_path.c_str(), O_WRONLY | O_APPEND);
        ASSERT_GE(fd, 0);
        // Write only half of the 4th record
        ASSERT_GT(::write(fd, fourth.data(), fourth.size() / 2), 0);
        ::close(fd);
    }

    // Reopen and replay: should recover first 3 records and truncate the torn 4th record
    {
        Wal wal(wal_path, SyncPolicy::EveryWrite);
        EXPECT_GT(wal.file_size(), valid_size);

        std::vector<WalRecord> recs;
        std::size_t count = wal.replay([&](const WalRecord& r) { recs.push_back(r); });
        EXPECT_EQ(count, 3U);
        EXPECT_EQ(wal.file_size(), valid_size);

        // Appending a new record after healing must align properly
        wal.append_set("E", "50");
    }

    // Verify the healed WAL replays all 4 valid records ("A", "B", "C", "E")
    {
        Wal wal(wal_path, SyncPolicy::EveryWrite);
        std::vector<WalRecord> recs;
        std::size_t count = wal.replay([&](const WalRecord& r) { recs.push_back(r); });
        ASSERT_EQ(count, 4U);
        EXPECT_EQ(recs[3].key, "E");
        EXPECT_EQ(recs[3].value, "50");
    }
}

TEST(WalTest, FailedAppendIsRolledBackSoLaterAppendsSurviveRestart) {
    TempDir tmp;
    auto wal_path = tmp.file();

    {
        Wal wal(wal_path, SyncPolicy::EveryWrite);
        wal.append_set("A", "10");
        wal.append_set("B", "20");
        const std::uint64_t valid_size = wal.file_size();

        {
            // The disk "fills up" 100 bytes into the next record's 4 KiB value.
            ScopedFileSizeLimit disk_full(valid_size + 100);
            EXPECT_THROW(wal.append_set("C", std::string(4096, 'x')), std::system_error);
        }

        // The partial record must not be left behind in the log.
        EXPECT_EQ(wal.file_size(), valid_size);
        EXPECT_FALSE(wal.failed());  // Rolled back cleanly, so the WAL keeps working.

        // A write acknowledged after the failure must be durable.
        wal.append_set("D", "40");
    }

    auto records = replay_all(wal_path);
    ASSERT_EQ(records.size(), 3U);
    EXPECT_EQ(records[0].key, "A");
    EXPECT_EQ(records[1].key, "B");
    EXPECT_EQ(records[2].key, "D");
    EXPECT_EQ(records[2].value, "40");
}

TEST(WalTest, RejectsAppendsWhenFailedWriteCannotBeRolledBack) {
    // Writes to /dev/full fail with ENOSPC and ftruncate() on a device fails with EINVAL,
    // so the failed write cannot be rolled back.
    if (!std::filesystem::exists("/dev/full")) {
        GTEST_SKIP() << "/dev/full is not available";
    }
    Wal wal("/dev/full", SyncPolicy::Manual);

    EXPECT_THROW(wal.append_set("A", "10"), std::system_error);
    EXPECT_TRUE(wal.failed());

    // Later writes are refused instead of being appended after a possibly partial record.
    EXPECT_THROW(wal.append_set("B", "20"), std::runtime_error);
    EXPECT_THROW(wal.append_delete("A"), std::runtime_error);
}

TEST(WalTest, RejectsAppendsAfterSyncFailure) {
    // Writes to /dev/null succeed, but fdatasync() on it fails with EINVAL.
    if (!std::filesystem::exists("/dev/null")) {
        GTEST_SKIP() << "/dev/null is not available";
    }
    Wal wal("/dev/null", SyncPolicy::EveryWrite);

    EXPECT_THROW(wal.append_set("A", "10"), std::system_error);
    EXPECT_TRUE(wal.failed());

    EXPECT_THROW(wal.append_set("B", "20"), std::runtime_error);
    EXPECT_THROW(wal.sync(), std::runtime_error);
}

TEST(WalTest, RejectsAppendToExistingLogUntilReplayed) {
    TempDir tmp;
    auto wal_path = tmp.file();
    {
        Wal wal(wal_path);
        wal.append_set("A", "10");
    }

    // The existing contents have not been validated yet, so the tail might be torn.
    Wal wal(wal_path);
    EXPECT_THROW(wal.append_set("B", "20"), std::logic_error);

    EXPECT_EQ(wal.replay([](const WalRecord&) {}), 1U);
    wal.append_set("B", "20");
    EXPECT_EQ(replay_all(wal_path).size(), 2U);
}

TEST(WalTest, StrictReplayRejectsAnInvalidRecordAndLeavesTheFileAlone) {
    TempDir tmp;
    auto wal_path = tmp.file();
    {
        Wal wal(wal_path);
        wal.append_set("A", "10");
        wal.append_set("B", "20");
    }
    EXPECT_EQ(Wal(wal_path).replay([](const WalRecord&) {}, InvalidTail::Reject), 2U);

    const auto valid_size = std::filesystem::file_size(wal_path);
    std::filesystem::resize_file(wal_path, valid_size - 1);
    EXPECT_THROW(Wal(wal_path).replay([](const WalRecord&) {}, InvalidTail::Reject),
                 std::runtime_error);
    EXPECT_EQ(std::filesystem::file_size(wal_path), valid_size - 1);
}
