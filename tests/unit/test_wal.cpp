#include <gtest/gtest.h>

#include <fcntl.h>
#include <sys/resource.h>
#include <unistd.h>

#include <csignal>
#include <cstdint>
#include <filesystem>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <stdexcept>
#include <string>
#include <system_error>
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

// Simulates a full disk: lowers this process's maximum file size (RLIMIT_FSIZE) while in scope.
// A write that crosses the limit is cut short by the kernel and the retry fails with EFBIG,
// leaving a genuinely partial record in the file -- the same state a full disk produces.
class ScopedFileSizeLimit {
public:
    explicit ScopedFileSizeLimit(std::uint64_t max_bytes) {
        // Exceeding the limit raises SIGXFSZ, which kills the process unless ignored.
        old_handler_ = std::signal(SIGXFSZ, SIG_IGN);
        if (::getrlimit(RLIMIT_FSIZE, &old_limit_) != 0) {
            throw std::system_error(errno, std::generic_category(), "getrlimit(RLIMIT_FSIZE)");
        }
        rlimit lowered = old_limit_;
        lowered.rlim_cur = static_cast<rlim_t>(max_bytes);
        if (::setrlimit(RLIMIT_FSIZE, &lowered) != 0) {
            throw std::system_error(errno, std::generic_category(), "setrlimit(RLIMIT_FSIZE)");
        }
    }

    ~ScopedFileSizeLimit() {
        ::setrlimit(RLIMIT_FSIZE, &old_limit_);
        std::signal(SIGXFSZ, old_handler_);
    }

    ScopedFileSizeLimit(const ScopedFileSizeLimit&) = delete;
    ScopedFileSizeLimit& operator=(const ScopedFileSizeLimit&) = delete;

private:
    rlimit old_limit_{};
    void (*old_handler_)(int) = SIG_DFL;
};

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

TEST(WalTest, FailedAppendIsRolledBackSoLaterAppendsSurviveRestart) {
    TempWalDir tmp;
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
    TempWalDir tmp;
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

TEST(StorageEngineWalTest, FailedWriteIsNotAppliedAndLaterWritesSurviveRestart) {
    TempWalDir tmp;
    auto wal_path = tmp.file();

    {
        StorageEngine engine(wal_path);
        engine.set("A", "10");

        {
            ScopedFileSizeLimit disk_full(std::filesystem::file_size(wal_path) + 100);
            EXPECT_THROW(engine.set("big", std::string(4096, 'x')), std::system_error);
        }
        EXPECT_FALSE(engine.get("big").has_value());

        engine.set("B", "20");  // Acknowledged to the client after the failed write.
    }

    StorageEngine recovered(wal_path);
    EXPECT_EQ(recovered.size(), 2U);
    EXPECT_EQ(recovered.get("A"), std::optional<std::string>("10"));
    EXPECT_EQ(recovered.get("B"), std::optional<std::string>("20"));
    EXPECT_FALSE(recovered.get("big").has_value());
}

namespace {

// Succeeds if `engine` holds exactly the contents of `model` for every key in `keys`.
::testing::AssertionResult matches_model(const StorageEngine& engine,
                                         const std::map<std::string, std::string>& model,
                                         const std::vector<std::string>& keys) {
    if (engine.size() != model.size()) {
        return ::testing::AssertionFailure()
               << "engine has " << engine.size() << " keys, model has " << model.size();
    }
    for (const std::string& key : keys) {
        auto it = model.find(key);
        const auto expected =
            it == model.end() ? std::nullopt : std::optional<std::string>(it->second);
        const auto actual = engine.get(key);
        if (actual != expected) {
            return ::testing::AssertionFailure()
                   << "key " << ::testing::PrintToString(key) << ": engine has "
                   << ::testing::PrintToString(actual) << ", model has "
                   << ::testing::PrintToString(expected);
        }
    }
    return ::testing::AssertionSuccess();
}

}  // namespace

TEST(StorageEngineWalTest, RandomOperationsMatchReferenceModelAcrossRestarts) {
    TempWalDir tmp;
    auto wal_path = tmp.file();

    // Few keys and values, so overwrites, deletes and re-creations happen constantly.
    // Includes the empty key and the empty value (the binary protocol allows both).
    const std::vector<std::string> keys = {"",     "a",    "b",   "ab", std::string("k\0", 2),
                                           "\x80", "\xff", "key"};
    const std::vector<std::string> values = {"", "v", "value with spaces",
                                             std::string("\0\n", 2), std::string(300, 'x')};

    std::mt19937 rng(4242);  // Fixed seed: any failure reproduces exactly.
    std::map<std::string, std::string> model;
    auto engine = std::make_unique<StorageEngine>(wal_path, SyncPolicy::Manual);

    for (int op = 0; op < 5000; ++op) {
        const std::string& key = keys[rng() % keys.size()];
        if (rng() % 3 == 0) {
            ASSERT_EQ(engine->del(key), model.erase(key) > 0) << "operation " << op;
        } else {
            const std::string& value = values[rng() % values.size()];
            engine->set(key, value);
            model[key] = value;
        }
        ASSERT_TRUE(matches_model(*engine, model, keys)) << "after operation " << op;

        if (op % 250 == 249) {
            // Restart: the new engine must rebuild exactly the same state from the WAL alone.
            engine.reset();
            engine = std::make_unique<StorageEngine>(wal_path, SyncPolicy::Manual);
            ASSERT_TRUE(matches_model(*engine, model, keys)) << "after restart at operation " << op;
        }
    }
}
