#include "storage/sstable.hpp"

#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <limits>
#include <span>
#include <stdexcept>
#include <utility>

#include "common/byte_order.hpp"
#include "common/crc32.hpp"
#include "storage/file_io.hpp"

namespace kv {
namespace storage {

namespace {

constexpr std::size_t kCrcSize = 4;
constexpr std::size_t kEntryHeaderSize = 9;
constexpr std::size_t kIndexEntryHeaderSize = 16;

constexpr std::uint8_t kTypeValue = 0x01;
constexpr std::uint8_t kTypeTombstone = 0x02;

using Bytes = std::span<const std::uint8_t>;

std::string_view as_text(Bytes bytes) {
    return {reinterpret_cast<const char*>(bytes.data()), bytes.size()};
}

void append_u32(std::vector<std::uint8_t>& out, std::uint32_t val) {
    out.resize(out.size() + 4);
    write_u32_be(out.data() + out.size() - 4, val);
}

void append_u64(std::vector<std::uint8_t>& out, std::uint64_t val) {
    out.resize(out.size() + 8);
    write_u64_be(out.data() + out.size() - 8, val);
}

void append_text(std::vector<std::uint8_t>& out, std::string_view text) {
    out.insert(out.end(), text.begin(), text.end());
}

struct Entry {
    std::string_view key;
    std::optional<std::string_view> value;  // std::nullopt = tombstone.
};

// Decodes the entry at the front of `block` and advances past it.
// Returns std::nullopt if the bytes do not form a valid entry.
std::optional<Entry> next_entry(Bytes& block) {
    if (block.size() < kEntryHeaderSize) {
        return std::nullopt;
    }
    const std::uint8_t type = block[0];
    const std::uint64_t key_len = read_u32_be(block.data() + 1);
    const std::uint64_t value_len = read_u32_be(block.data() + 5);
    if ((type != kTypeValue && type != kTypeTombstone) ||
        (type == kTypeTombstone && value_len != 0) ||
        block.size() - kEntryHeaderSize < key_len + value_len) {
        return std::nullopt;
    }
    Entry entry;
    entry.key = as_text(block.subspan(kEntryHeaderSize, key_len));
    if (type == kTypeValue) {
        entry.value = as_text(block.subspan(kEntryHeaderSize + key_len, value_len));
    }
    block = block.subspan(kEntryHeaderSize + key_len + value_len);
    return entry;
}

}  // namespace

// ---------------------------------------------------------------------------------------------
// SSTableBuilder

SSTableBuilder::SSTableBuilder(const std::filesystem::path& path, std::uint64_t expected_entries)
    : path_(path),
      filter_(BloomFilter::with_capacity(expected_entries)),
      fd_(open_file(path, O_CREAT | O_EXCL | O_WRONLY)) {}

void SSTableBuilder::add(std::string_view key, std::optional<std::string_view> value) {
    if (entry_count_ > 0 && key <= std::string_view(last_key_)) {
        throw std::logic_error("SSTable keys must be added in strictly increasing order");
    }
    constexpr std::size_t kMaxLength = std::numeric_limits<std::uint32_t>::max() / 4;
    const std::string_view value_bytes = value.value_or(std::string_view());
    if (key.size() > kMaxLength || value_bytes.size() > kMaxLength) {
        throw std::invalid_argument("SSTable key or value is too large");
    }

    block_.push_back(value ? kTypeValue : kTypeTombstone);
    append_u32(block_, static_cast<std::uint32_t>(key.size()));
    append_u32(block_, static_cast<std::uint32_t>(value_bytes.size()));
    append_text(block_, key);
    append_text(block_, value_bytes);

    last_key_ = key;
    ++entry_count_;
    // Tombstones must be in the filter too. If the filter hid them, a read would skip this
    // table and find the deleted value in an older one.
    filter_.add(BloomFilter::hash(key));

    if (block_.size() >= kTargetBlockSize) {
        finish_block();
    }
}

void SSTableBuilder::finish_block() {
    index_.push_back(BlockHandle{last_key_, offset_, static_cast<std::uint32_t>(block_.size())});
    write_with_crc(block_);
    block_.clear();
}

void SSTableBuilder::write_with_crc(const std::vector<std::uint8_t>& bytes) {
    std::array<std::uint8_t, kCrcSize> crc{};
    write_u32_be(crc.data(), compute_crc32(Bytes(bytes)));
    write_all_at(fd_.get(), bytes, offset_, path_);
    write_all_at(fd_.get(), crc, offset_ + bytes.size(), path_);
    offset_ += bytes.size() + kCrcSize;
    if (offset_ - synced_offset_ >= kSyncInterval) {
        sync_file(fd_.get(), path_);
        synced_offset_ = offset_;
    }
}

void SSTableBuilder::finish() {
    if (!block_.empty()) {
        finish_block();
    }

    const std::uint64_t filter_offset = offset_;
    write_with_crc(filter_.bytes());

    const std::uint64_t index_offset = offset_;
    std::vector<std::uint8_t> index_bytes;
    for (const BlockHandle& block : index_) {
        append_u32(index_bytes, static_cast<std::uint32_t>(block.last_key.size()));
        append_u64(index_bytes, block.offset);
        append_u32(index_bytes, block.size);
        append_text(index_bytes, block.last_key);
    }
    write_with_crc(index_bytes);

    std::vector<std::uint8_t> footer;
    append_u64(footer, filter_offset);
    append_u64(footer, filter_.bytes().size());
    append_u64(footer, index_offset);
    append_u64(footer, index_bytes.size());
    append_u64(footer, entry_count_);
    append_u32(footer, kSSTableVersion);
    append_u32(footer, compute_crc32(Bytes(footer)));
    append_u64(footer, kSSTableMagic);
    write_all_at(fd_.get(), footer, offset_, path_);

    sync_file(fd_.get(), path_);
    sync_directory(parent_directory(path_));
}

void write_sstable(const std::filesystem::path& path, const MemTable& table) {
    SSTableBuilder builder(path, table.entry_count());
    try {
        table.for_each([&](const std::string& key, const std::optional<std::string>& value) {
            builder.add(key, value);
        });
        builder.finish();
    } catch (...) {
        ::unlink(path.c_str());
        throw;
    }
}

// ---------------------------------------------------------------------------------------------
// SSTable

SSTable::SSTable(const std::filesystem::path& path)
    : path_(path), fd_(open_file(path, O_RDONLY)), file_bytes_(file_size(fd_.get(), path)) {
    if (file_bytes_ < kSSTableFooterSize) {
        throw_corrupt("file is too short");
    }
    const std::uint64_t footer_offset = file_bytes_ - kSSTableFooterSize;
    std::array<std::uint8_t, kSSTableFooterSize> footer{};
    read_exact_at(fd_.get(), footer, footer_offset, path_);

    if (read_u64_be(footer.data() + 48) != kSSTableMagic) {
        throw_corrupt("bad magic number");
    }
    if (read_u32_be(footer.data() + 44) != compute_crc32(Bytes(footer).first(44))) {
        throw_corrupt("footer checksum mismatch");
    }
    const std::uint32_t version = read_u32_be(footer.data() + 40);
    if (version != kSSTableVersion) {
        throw std::runtime_error("Unsupported SSTable version " + std::to_string(version) + " in " +
                                 path_.string());
    }

    const std::uint64_t filter_offset = read_u64_be(footer.data() + 0);
    const std::uint64_t filter_size = read_u64_be(footer.data() + 8);
    const std::uint64_t index_offset = read_u64_be(footer.data() + 16);
    const std::uint64_t index_size = read_u64_be(footer.data() + 24);
    entry_count_ = read_u64_be(footer.data() + 32);

    // The parts must follow each other exactly. The first check keeps the sums from wrapping.
    if (filter_offset > file_bytes_ || filter_size > file_bytes_ || index_offset > file_bytes_ ||
        index_size > file_bytes_ || filter_offset + filter_size + kCrcSize != index_offset ||
        index_offset + index_size + kCrcSize != footer_offset || filter_size == 0) {
        throw_corrupt("inconsistent footer");
    }

    filter_.emplace(read_verified(filter_offset, filter_size));
    load_index(read_verified(index_offset, index_size), filter_offset);
}

void SSTable::load_index(const std::vector<std::uint8_t>& bytes, std::uint64_t data_end) {
    Bytes rest(bytes);
    std::uint64_t next_offset = 0;
    while (!rest.empty()) {
        if (rest.size() < kIndexEntryHeaderSize) {
            throw_corrupt("truncated index");
        }
        const std::size_t key_len = read_u32_be(rest.data());
        BlockHandle block;
        block.offset = read_u64_be(rest.data() + 4);
        block.size = read_u32_be(rest.data() + 12);
        if (rest.size() - kIndexEntryHeaderSize < key_len) {
            throw_corrupt("truncated index");
        }
        block.last_key = as_text(rest.subspan(kIndexEntryHeaderSize, key_len));
        rest = rest.subspan(kIndexEntryHeaderSize + key_len);

        if (block.offset != next_offset ||
            (!index_.empty() && block.last_key <= index_.back().last_key)) {
            throw_corrupt("inconsistent index");
        }
        next_offset += std::uint64_t{block.size} + kCrcSize;
        index_.push_back(std::move(block));
    }
    if (next_offset != data_end) {
        throw_corrupt("index does not cover the data blocks");
    }
}

std::vector<std::uint8_t> SSTable::read_verified(std::uint64_t offset, std::uint64_t size) const {
    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(size) + kCrcSize);
    read_exact_at(fd_.get(), bytes, offset, path_);
    const std::uint32_t expected = read_u32_be(bytes.data() + size);
    bytes.resize(static_cast<std::size_t>(size));
    if (compute_crc32(Bytes(bytes)) != expected) {
        throw_corrupt("checksum mismatch at offset " + std::to_string(offset));
    }
    return bytes;
}

MemTable::Lookup SSTable::get(std::string_view key, std::string* value_out) const {
    return get(key, BloomFilter::hash(key), value_out);
}

MemTable::Lookup SSTable::get(std::string_view key, std::uint64_t key_hash,
                              std::string* value_out) const {
    if (!filter_->may_contain(key_hash)) {
        return MemTable::Lookup::Absent;
    }
    // The only block that can hold the key is the first one whose last key is not smaller.
    const auto block =
        std::lower_bound(index_.begin(), index_.end(), key,
                         [](const BlockHandle& b, std::string_view k) { return b.last_key < k; });
    if (block == index_.end()) {
        return MemTable::Lookup::Absent;
    }

    const std::vector<std::uint8_t> bytes = read_verified(block->offset, block->size);
    Bytes rest(bytes);
    while (!rest.empty()) {
        const std::optional<Entry> entry = next_entry(rest);
        if (!entry) {
            throw_corrupt("invalid entry");
        }
        if (entry->key < key) {
            continue;
        }
        if (entry->key > key) {
            break;  // Past the place where the key would be.
        }
        if (!entry->value) {
            return MemTable::Lookup::Deleted;
        }
        if (value_out != nullptr) {
            value_out->assign(*entry->value);
        }
        return MemTable::Lookup::Found;
    }
    return MemTable::Lookup::Absent;
}

void SSTable::for_each(const EntryFn& fn) const {
    for (Iterator it(*this); it.valid(); it.next()) {
        fn(it.key(), it.value());
    }
}

SSTable::Iterator::Iterator(const SSTable& table) : table_(&table) {
    next();
}

void SSTable::Iterator::next() {
    if (rest_.empty()) {
        if (next_block_ == table_->index_.size()) {
            valid_ = false;
            return;
        }
        const BlockHandle& block = table_->index_[next_block_++];
        block_ = table_->read_verified(block.offset, block.size);
        rest_ = block_;
    }
    const std::optional<Entry> entry = next_entry(rest_);
    if (!entry) {
        table_->throw_corrupt("invalid entry");
    }
    key_ = entry->key;
    value_ = entry->value;
    valid_ = true;
}

void SSTable::throw_corrupt(const std::string& what) const {
    throw std::runtime_error("Corrupted SSTable " + path_.string() + ": " + what);
}

}  // namespace storage
}  // namespace kv
