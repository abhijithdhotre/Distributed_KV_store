#include "storage/wal.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstring>
#include <stdexcept>
#include <system_error>
#include <utility>

#include "common/crc32.hpp"

namespace kv {
namespace storage {

namespace {

inline void write_u32_be(std::uint8_t* dst, std::uint32_t val) noexcept {
    std::uint32_t be = htonl(val);
    std::memcpy(dst, &be, sizeof(be));
}

inline std::uint32_t read_u32_be(const std::uint8_t* src) noexcept {
    std::uint32_t be = 0;
    std::memcpy(&be, src, sizeof(be));
    return ntohl(be);
}

}  // namespace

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
    if (path_.has_parent_path() && !path_.parent_path().empty()) {
        std::filesystem::create_directories(path_.parent_path());
    }

    fd_ = ::open(path_.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0644);
    if (fd_ < 0) {
        throw std::system_error(errno, std::generic_category(),
                                "Failed to open WAL file: " + path_.string());
    }

    if (::lseek(fd_, 0, SEEK_END) < 0) {
        int err = errno;
        close_fd();
        throw std::system_error(err, std::generic_category(), "Failed to seek to end of WAL file");
    }
}

Wal::~Wal() {
    close_fd();
}

Wal::Wal(Wal&& other) noexcept
    : path_(std::move(other.path_)),
      policy_(other.policy_),
      fd_(std::exchange(other.fd_, -1)) {}

Wal& Wal::operator=(Wal&& other) noexcept {
    if (this != &other) {
        close_fd();
        path_ = std::move(other.path_);
        policy_ = other.policy_;
        fd_ = std::exchange(other.fd_, -1);
    }
    return *this;
}

void Wal::close_fd() noexcept {
    if (fd_ >= 0) {
        ::close(fd_);
        fd_ = -1;
    }
}

void Wal::write_raw(std::span<const std::uint8_t> bytes) {
    std::size_t written = 0;
    while (written < bytes.size()) {
        ssize_t n = ::write(fd_, bytes.data() + written, bytes.size() - written);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            throw std::system_error(errno, std::generic_category(), "Failed to write to WAL file");
        }
        written += static_cast<std::size_t>(n);
    }

    if (policy_ == SyncPolicy::EveryWrite) {
        sync();
    }
}

void Wal::append_set(std::string_view key, std::string_view value) {
    auto encoded = encode_wal_record(WalRecordType::Set, key, value);
    write_raw(encoded);
}

void Wal::append_delete(std::string_view key) {
    auto encoded = encode_wal_record(WalRecordType::Delete, key);
    write_raw(encoded);
}

void Wal::sync() {
    while (::fdatasync(fd_) < 0) {
        if (errno == EINTR) {
            continue;
        }
        throw std::system_error(errno, std::generic_category(), "fdatasync() failed on WAL file");
    }
}

std::size_t Wal::replay(const std::function<void(const WalRecord&)>& apply_fn) {
    const std::uint64_t total_bytes = file_size();
    if (total_bytes == 0) {
        return 0;
    }

    std::vector<std::uint8_t> contents(static_cast<std::size_t>(total_bytes));
    std::size_t read_total = 0;
    while (read_total < contents.size()) {
        ssize_t n = ::pread(fd_,
                            contents.data() + read_total,
                            contents.size() - read_total,
                            static_cast<off_t>(read_total));
        if (n == 0) {
            break;
        }
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            throw std::system_error(errno, std::generic_category(), "pread() failed on WAL replay");
        }
        read_total += static_cast<std::size_t>(n);
    }
    contents.resize(read_total);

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
        } else {
            // A torn write or corrupted record was found at `offset`.
            // Truncate the WAL back to the last valid record boundary so future appends
            // are aligned and the corrupted tail is healed.
            if (::ftruncate(fd_, static_cast<off_t>(offset)) < 0) {
                throw std::system_error(errno, std::generic_category(),
                                        "ftruncate() failed while repairing torn WAL record");
            }
            sync();
            break;
        }
    }

    if (::lseek(fd_, 0, SEEK_END) < 0) {
        throw std::system_error(errno, std::generic_category(),
                                "lseek() failed after WAL replay");
    }

    return records_replayed;
}

void Wal::clear() {
    if (::ftruncate(fd_, 0) < 0) {
        throw std::system_error(errno, std::generic_category(), "ftruncate(0) failed on WAL");
    }
    if (::lseek(fd_, 0, SEEK_SET) < 0) {
        throw std::system_error(errno, std::generic_category(), "lseek(0) failed on WAL");
    }
    sync();
}

std::uint64_t Wal::file_size() const {
    struct stat st{};
    if (::fstat(fd_, &st) < 0) {
        throw std::system_error(errno, std::generic_category(), "fstat() failed on WAL");
    }
    return static_cast<std::uint64_t>(st.st_size);
}

}  // namespace storage
}  // namespace kv
