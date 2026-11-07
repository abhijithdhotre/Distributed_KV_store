#include <gtest/gtest.h>

#include <fcntl.h>
#include <unistd.h>

#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

#include "common/crc32.hpp"
#include "storage/storage_engine.hpp"
#include "storage/wal.hpp"

using namespace kv;
using namespace kv::storage;

namespace {

class TempWalDir {
public:
    TempWalDir() {
        auto base = std::filesystem::temp_directory_path();
        dir_ = base / ("kv_wal_test_" + std::to_string(::getpid()) + "_" +
                       std::to_string(counter_++));
        std::filesystem::create_directories(dir_);
    }

    ~TempWalDir() {
        std::error_code ec;
        std::filesystem::remove_all(dir_, ec);
    }

    std::filesystem::path file(const std::string& name = "test.wal") const {
        return dir_ / name;
    }

private:
    std::filesystem::path dir_;
    static inline int counter_ = 0;
};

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
    TempWalDir tmp;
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
    TempWalDir tmp;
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

TEST(StorageEngineWalTest, ReconstructsStateAcrossRestarts) {
    TempWalDir tmp;
    auto wal_path = tmp.file();

    {
        StorageEngine engine(wal_path);
        EXPECT_TRUE(engine.has_wal());
        engine.set("A", "10");
        engine.set("B", "20");
        engine.set("C", "30");
        engine.set("A", "10_updated");
        EXPECT_TRUE(engine.del("B"));
        EXPECT_FALSE(engine.del("nonexistent"));
        EXPECT_EQ(engine.size(), 2U);
    }

    // Re-instantiate StorageEngine pointing to the same WAL file
    {
        StorageEngine recovered(wal_path);
        EXPECT_EQ(recovered.size(), 2U);

        auto a = recovered.get("A");
        ASSERT_TRUE(a.has_value());
        EXPECT_EQ(*a, "10_updated");

        EXPECT_FALSE(recovered.get("B").has_value());

        auto c = recovered.get("C");
        ASSERT_TRUE(c.has_value());
        EXPECT_EQ(*c, "30");
    }
}
