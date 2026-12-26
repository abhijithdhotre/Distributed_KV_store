#pragma once

#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

namespace kv {
namespace storage {

// On-disk WAL wire constants:
// +------------------+---------------+----------------+----------------+---------+-----------+
// | CRC32 (4B BE)    | Type (1B)     | KeyLen (4B BE) | ValLen (4B BE) | Key     | Value     |
// +------------------+---------------+----------------+----------------+---------+-----------+
inline constexpr std::size_t kWalHeaderSize = 13;
inline constexpr std::size_t kWalMaxKeySize = 64 * 1024;           // 64 KiB
inline constexpr std::size_t kWalMaxValueSize = 16 * 1024 * 1024;  // 16 MiB

enum class WalRecordType : std::uint8_t {
    Set = 0x01,
    Delete = 0x02
};

enum class SyncPolicy {
    EveryWrite,  // Calls fdatasync() after every appended record (strict durability).
    Manual       // Leaves flushing to OS page cache or explicit sync() calls.
};

struct WalRecord {
    WalRecordType type = WalRecordType::Set;
    std::string key;
    std::string value;
};

enum class WalDecodeStatus {
    Ok,
    NeedMoreData,
    CorruptedCrc,
    InvalidType,
    PayloadTooLarge
};

struct WalDecodeResult {
    WalDecodeStatus status = WalDecodeStatus::NeedMoreData;
    std::size_t bytes_consumed = 0;
    std::optional<WalRecord> record;
    std::string error_message;
};

// Serializes a WAL record into its binary on-disk format with a leading CRC32 checksum.
std::vector<std::uint8_t> encode_wal_record(WalRecordType type,
                                            std::string_view key,
                                            std::string_view value = {});
std::vector<std::uint8_t> encode_wal_record(const WalRecord& record);

// Decodes a single WAL record from the front of `buffer` and verifies its CRC32 checksum.
WalDecodeResult decode_wal_record(std::span<const std::uint8_t> buffer);

// What replay() does when it reaches a record that is incomplete or fails its checksum.
enum class InvalidTail {
    Truncate,  // Cut the log there. Right for the newest log, whose last write may be torn.
    Reject     // Throw. Right for a log that was synced and then followed by a newer one: there,
               // an invalid record means corruption, and cutting it off would lose good data.
};

// Write-Ahead Log managing durable append-only persistence and crash recovery.
// Note: Thread synchronization is managed by the owning StorageEngine.
//
// Invariant: every append starts exactly at the end of the last complete record.
// Replay stops at the first invalid record, so a record appended after a broken one
// would be silently discarded on restart. To keep the invariant:
//   * A non-empty log must be replay()ed (which validates it) before appending.
//   * A failed append truncates the log back to the end of the last complete record.
//   * If that rollback fails, or fdatasync() fails (after which the on-disk state is
//     unknown), the WAL enters a failed state and refuses all further appends.
//     Restarting the process recovers: replay() validates whatever reached the disk.
class Wal {
public:
    explicit Wal(const std::filesystem::path& path, SyncPolicy policy = SyncPolicy::EveryWrite);
    ~Wal();

    Wal(const Wal&) = delete;
    Wal& operator=(const Wal&) = delete;
    Wal(Wal&& other) noexcept;
    Wal& operator=(Wal&& other) noexcept;

    // Appends a SET record to the log (and syncs to disk if SyncPolicy::EveryWrite).
    // Throws std::system_error if the write fails; the partial record is rolled back,
    // so the log is unchanged. Throws std::runtime_error if the WAL has failed (see
    // failed()), and std::logic_error if a non-empty log has not been replay()ed yet.
    void append_set(std::string_view key, std::string_view value);

    // Appends a DELETE record to the log. Same behavior and errors as append_set().
    void append_delete(std::string_view key);

    // Flushes buffered kernel pages to persistent storage via fdatasync().
    // On failure, puts the WAL into the failed state and throws std::system_error.
    // Note: if this fails for a record just appended, that record may or may not
    // survive a restart -- the caller must treat the write's outcome as unknown.
    void sync();

    // Reads the WAL from offset 0, verifies CRC32 checksums, and invokes `apply_fn`
    // for each valid record in order.
    // If a torn/corrupted record is encountered (e.g. from a sudden power cut or SIGKILL
    // mid-write), truncates the file back to the last valid record boundary, or throws
    // std::runtime_error without changing the file, depending on `tail`.
    // Must be called before appending to a WAL that was non-empty when opened.
    // Returns the number of valid records replayed.
    std::size_t replay(const std::function<void(const WalRecord&)>& apply_fn,
                       InvalidTail tail = InvalidTail::Truncate);

    // True once an I/O failure has left the log in a state that further appends could
    // corrupt. A failed WAL rejects every append; restart the process to recover.
    bool failed() const noexcept { return failed_; }

    const std::filesystem::path& path() const noexcept { return path_; }
    std::uint64_t file_size() const;

    // End of the last complete record. Same as file_size() once replayed, without a system call.
    std::uint64_t size() const noexcept { return end_offset_; }

private:
    void append_record(std::span<const std::uint8_t> bytes);
    void rollback_failed_append() noexcept;
    void close_fd() noexcept;

    std::filesystem::path path_;
    SyncPolicy policy_ = SyncPolicy::EveryWrite;
    int fd_ = -1;
    std::uint64_t end_offset_ = 0;  // End of the last complete record; the next append goes here.
    bool needs_replay_ = false;     // Opened non-empty and not yet validated by replay().
    bool failed_ = false;           // See failed().
};

}  // namespace storage
}  // namespace kv
