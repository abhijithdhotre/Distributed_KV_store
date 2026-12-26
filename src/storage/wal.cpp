#include "storage/wal.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <system_error>
#include <utility>

#include "common/byte_order.hpp"
#include "common/crc32.hpp"
#include "storage/file_io.hpp"

namespace kv {
namespace storage {

std::vector<std::uint8_t> encode_wal_record(WalRecordType type,
                                            std::string_view key,
                                            std::string_view value) {
    if (type == WalRecordType::Delete) {
        value = {};
    }
    if (key.size() > kWalMaxKeySize || value.size() > kWalMaxValueSize) {
        throw std::invalid_argument("WAL record key or value exceeds maximum allowed size");
    }

    const std::size_t total_size = kWalHeaderSize + key.size() + value.size();
    std::vector<std::uint8_t> buf(total_size);
    std::uint8_t* ptr = buf.data();

    // Layout: [CRC32: 4B][Type: 1B][KeyLen: 4B][ValLen: 4B][Key][Value]
    ptr[4] = static_cast<std::uint8_t>(type);
    write_u32_be(ptr + 5, static_cast<std::uint32_t>(key.size()));
    write_u32_be(ptr + 9, static_cast<std::uint32_t>(value.size()));

    if (!key.empty()) {
        std::memcpy(ptr + kWalHeaderSize, key.data(), key.size());
    }
    if (!value.empty()) {
        std::memcpy(ptr + kWalHeaderSize + key.size(), value.data(), value.size());
    }

    // Compute CRC32 over everything after the 4-byte CRC field
    std::uint32_t crc = compute_crc32(std::span<const std::uint8_t>(ptr + 4, total_size - 4));
    write_u32_be(ptr + 0, crc);

    return buf;
}

std::vector<std::uint8_t> encode_wal_record(const WalRecord& record) {
    return encode_wal_record(record.type, record.key, record.value);
}

WalDecodeResult decode_wal_record(std::span<const std::uint8_t> buffer) {
    WalDecodeResult result;

    if (buffer.size() < kWalHeaderSize) {
        result.status = WalDecodeStatus::NeedMoreData;
        return result;
    }

    const std::uint8_t* ptr = buffer.data();
    const std::uint32_t expected_crc = read_u32_be(ptr + 0);
    const std::uint8_t raw_type = ptr[4];
    const std::uint32_t key_len = read_u32_be(ptr + 5);
    const std::uint32_t val_len = read_u32_be(ptr + 9);

    if (raw_type != static_cast<std::uint8_t>(WalRecordType::Set) &&
        raw_type != static_cast<std::uint8_t>(WalRecordType::Delete)) {
        result.status = WalDecodeStatus::InvalidType;
        result.error_message = "Invalid WAL record type";
        return result;
    }

    if (raw_type == static_cast<std::uint8_t>(WalRecordType::Delete) && val_len != 0) {
        result.status = WalDecodeStatus::InvalidType;
        result.error_message = "Delete WAL record must have zero value length";
        return result;
    }

    if (key_len > kWalMaxKeySize || val_len > kWalMaxValueSize) {
        result.status = WalDecodeStatus::PayloadTooLarge;
        result.error_message = "WAL record payload exceeds maximum size";
        return result;
    }

    const std::size_t total_size = kWalHeaderSize + key_len + val_len;
    if (buffer.size() < total_size) {
        result.status = WalDecodeStatus::NeedMoreData;
        return result;
    }

    const std::uint32_t actual_crc =
        compute_crc32(std::span<const std::uint8_t>(ptr + 4, total_size - 4));
    if (actual_crc != expected_crc) {
        result.status = WalDecodeStatus::CorruptedCrc;
        result.error_message = "WAL record CRC32 mismatch";
        return result;
    }

    WalRecord rec;
    rec.type = static_cast<WalRecordType>(raw_type);
    if (key_len > 0) {
        rec.key.assign(reinterpret_cast<const char*>(ptr + kWalHeaderSize), key_len);
    }
    if (val_len > 0) {
        rec.value.assign(reinterpret_cast<const char*>(ptr + kWalHeaderSize + key_len), val_len);
    }

    result.status = WalDecodeStatus::Ok;
    result.bytes_consumed = total_size;
    result.record = std::move(rec);
    return result;
}

Wal::Wal(const std::filesystem::path& path, SyncPolicy policy)
    : path_(path), policy_(policy) {
    if (path_.empty()) {
        throw std::invalid_argument("WAL path cannot be empty");
    }
    create_directories_durably(parent_directory(path_));

    UniqueFd fd = open_file(path_, O_CREAT | O_RDWR);
    if (std::filesystem::is_regular_file(path_)) {
        // A new file is only reachable after a power cut once its directory entry is on disk.
        // Done for existing files too: the process that created this one may have died first.
        sync_directory(parent_directory(path_));
    }
    // Existing contents are untrusted until replay() validates them: the tail may be torn.
    end_offset_ = storage::file_size(fd.get(), path_);
    needs_replay_ = end_offset_ > 0;
    fd_ = fd.release();
}

Wal::~Wal() {
    close_fd();
}

Wal::Wal(Wal&& other) noexcept
    : path_(std::move(other.path_)),
      policy_(other.policy_),
      fd_(std::exchange(other.fd_, -1)),
      end_offset_(other.end_offset_),
      needs_replay_(other.needs_replay_),
      failed_(other.failed_) {}

Wal& Wal::operator=(Wal&& other) noexcept {
    if (this != &other) {
        close_fd();
        path_ = std::move(other.path_);
        policy_ = other.policy_;
        fd_ = std::exchange(other.fd_, -1);
        end_offset_ = other.end_offset_;
        needs_replay_ = other.needs_replay_;
        failed_ = other.failed_;
    }
    return *this;
}

void Wal::close_fd() noexcept {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
}

void Wal::append_record(std::span<const std::uint8_t> bytes) {
    if (failed_) {
        throw std::runtime_error("WAL rejected the write after an earlier I/O failure; "
                                 "restart to recover");
    }
    if (needs_replay_) {
        throw std::logic_error("WAL must be replayed before appending to an existing log");
    }

    // Written at an explicit offset, so the position never depends on what a failed write may
    // have left behind.
    try {
        write_all_at(fd_, bytes, end_offset_, path_);
    } catch (...) {
        rollback_failed_append();
        throw;
    }
    end_offset_ += bytes.size();

    if (policy_ == SyncPolicy::EveryWrite) {
        sync();
    }
}

void Wal::rollback_failed_append() noexcept {
    // Part of the record may have reached the file (e.g. the disk filled up mid-write).
    // Cut it off so the next append starts at a record boundary. If even that fails,
    // stop accepting writes: anything appended after the partial record would be
    // discarded by replay() on the next restart.
    if (::ftruncate(fd_, static_cast<off_t>(end_offset_)) < 0) {
        failed_ = true;
    }
}

void Wal::append_set(std::string_view key, std::string_view value) {
    auto encoded = encode_wal_record(WalRecordType::Set, key, value);
    append_record(encoded);
}

void Wal::append_delete(std::string_view key) {
    auto encoded = encode_wal_record(WalRecordType::Delete, key);
    append_record(encoded);
}

void Wal::sync() {
    if (failed_) {
        throw std::runtime_error("WAL cannot be synced after an earlier I/O failure; "
                                 "restart to recover");
    }
    while (::fdatasync(fd_) < 0) {
        if (errno == EINTR) {
            continue;
        }
        // After a failed fdatasync() the kernel may have dropped the unwritten pages, so
        // the on-disk log can end in a hole or a torn record. Appending past it would
        // put later records where replay() never reaches them.
        const int err = errno;
        failed_ = true;
        throw std::system_error(err, std::generic_category(), "fdatasync() failed on WAL file");
    }
}

std::size_t Wal::replay(const std::function<void(const WalRecord&)>& apply_fn, InvalidTail tail) {
    std::vector<std::uint8_t> contents(static_cast<std::size_t>(file_size()));
    read_exact_at(fd_, contents, 0, path_);

    std::size_t offset = 0;
    std::size_t records_replayed = 0;

    while (offset < contents.size()) {
        std::span<const std::uint8_t> unread(contents.data() + offset, contents.size() - offset);
        WalDecodeResult dec = decode_wal_record(unread);
        if (dec.status == WalDecodeStatus::Ok) {
            if (apply_fn) {
                apply_fn(*dec.record);
            }
            offset += dec.bytes_consumed;
            ++records_replayed;
        } else if (tail == InvalidTail::Reject) {
            throw std::runtime_error("Corrupted record at offset " + std::to_string(offset) +
                                     " of " + path_.string());
        } else {
            // A torn write or corrupted record was found at `offset`.
            // Truncate the WAL back to the last valid record boundary so future appends
            // are aligned and the corrupted tail is healed.
            if (::ftruncate(fd_, static_cast<off_t>(offset)) < 0) {
                throw std::system_error(errno, std::generic_category(),
                                        "ftruncate() failed while repairing torn WAL record");
            }
            break;
        }
    }

    // The process that wrote these records may have died before syncing them. They are about to
    // be served to clients, so make sure a power cut can't take them away again.
    sync();

    // `offset` is now the end of the last valid record (any torn tail was truncated).
    end_offset_ = offset;
    needs_replay_ = false;
    return records_replayed;
}

std::uint64_t Wal::file_size() const {
    return storage::file_size(fd_, path_);
}

}  // namespace storage
}  // namespace kv
