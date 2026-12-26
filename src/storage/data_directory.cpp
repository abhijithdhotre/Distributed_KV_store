#include "storage/data_directory.hpp"

#include <fcntl.h>
#include <sys/file.h>

#include <algorithm>
#include <cerrno>
#include <charconv>
#include <cstddef>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>

#include "common/byte_order.hpp"
#include "common/crc32.hpp"
#include "storage/file_io.hpp"

namespace kv {
namespace storage {

namespace {

constexpr std::string_view kWalPrefix = "wal-";
constexpr std::string_view kWalSuffix = ".log";
constexpr std::string_view kSSTablePrefix = "sst-";
constexpr std::string_view kSSTableSuffix = ".sst";

// Manifest: magic (8) | version (4) | log_number (8) | table count (4) | table numbers (8 each)
//           | CRC32 of everything before it (4). Integers are big-endian.
constexpr std::uint64_t kManifestMagic = 0x4B564D41'4E494653ULL;  // "KVMANIFS"
constexpr std::uint32_t kManifestVersion = 1;
constexpr std::size_t kManifestHeaderSize = 24;
constexpr std::size_t kManifestCrcSize = 4;

std::filesystem::path manifest_path(const std::filesystem::path& dir) {
    return dir / "MANIFEST";
}

// "wal-", 7, ".log" -> "wal-000007.log". Padded so that a directory listing sorts by age.
std::string numbered_name(std::string_view prefix, std::uint64_t number, std::string_view suffix) {
    std::string digits = std::to_string(number);
    if (digits.size() < 6) {
        digits.insert(0, 6 - digits.size(), '0');
    }
    return std::string(prefix) + digits + std::string(suffix);
}

std::optional<std::uint64_t> parse_numbered_name(std::string_view name, std::string_view prefix,
                                                 std::string_view suffix) {
    if (!name.starts_with(prefix) || !name.ends_with(suffix) ||
        name.size() <= prefix.size() + suffix.size()) {
        return std::nullopt;
    }
    name.remove_prefix(prefix.size());
    name.remove_suffix(suffix.size());
    std::uint64_t number = 0;
    const auto [end, ec] = std::from_chars(name.data(), name.data() + name.size(), number);
    if (ec != std::errc() || end != name.data() + name.size()) {
        return std::nullopt;
    }
    return number;
}

}  // namespace

std::filesystem::path wal_path(const std::filesystem::path& dir, std::uint64_t number) {
    return dir / numbered_name(kWalPrefix, number, kWalSuffix);
}

std::filesystem::path sstable_path(const std::filesystem::path& dir, std::uint64_t number) {
    return dir / numbered_name(kSSTablePrefix, number, kSSTableSuffix);
}

DataFiles list_data_files(const std::filesystem::path& dir) {
    DataFiles files;
    for (const auto& entry : std::filesystem::directory_iterator(dir)) {
        const std::string name = entry.path().filename().string();
        if (const auto wal = parse_numbered_name(name, kWalPrefix, kWalSuffix)) {
            files.wals.push_back(*wal);
        } else if (const auto sst = parse_numbered_name(name, kSSTablePrefix, kSSTableSuffix)) {
            files.sstables.push_back(*sst);
        }
    }
    std::sort(files.wals.begin(), files.wals.end());
    std::sort(files.sstables.begin(), files.sstables.end());
    return files;
}

DirectoryLock::DirectoryLock(const std::filesystem::path& dir)
    : fd_(open_file(dir / "LOCK", O_CREAT | O_RDWR)) {
    if (::flock(fd_.get(), LOCK_EX | LOCK_NB) < 0) {
        if (errno == EWOULDBLOCK) {
            throw std::runtime_error("Data directory " + dir.string() +
                                     " is already in use by another server");
        }
        throw std::system_error(errno, std::generic_category(),
                                "flock() failed on " + (dir / "LOCK").string());
    }
}

std::optional<Manifest> load_manifest(const std::filesystem::path& dir) {
    const std::filesystem::path path = manifest_path(dir);
    if (!std::filesystem::exists(path)) {
        return std::nullopt;
    }
    const UniqueFd fd = open_file(path, O_RDONLY);
    std::vector<std::uint8_t> bytes(static_cast<std::size_t>(file_size(fd.get(), path)));
    read_exact_at(fd.get(), bytes, 0, path);

    const auto corrupt = [&](const char* what) {
        return std::runtime_error("Corrupted manifest " + path.string() + ": " + what);
    };
    if (bytes.size() < kManifestHeaderSize + kManifestCrcSize) {
        throw corrupt("file is too short");
    }
    if (read_u64_be(bytes.data()) != kManifestMagic) {
        throw corrupt("bad magic number");
    }
    const std::size_t crc_offset = bytes.size() - kManifestCrcSize;
    if (read_u32_be(bytes.data() + crc_offset) !=
        compute_crc32(std::span<const std::uint8_t>(bytes).first(crc_offset))) {
        throw corrupt("checksum mismatch");
    }
    const std::uint32_t version = read_u32_be(bytes.data() + 8);
    if (version != kManifestVersion) {
        throw std::runtime_error("Unsupported manifest version " + std::to_string(version) +
                                 " in " + path.string());
    }

    Manifest manifest;
    manifest.log_number = read_u64_be(bytes.data() + 12);
    const std::size_t count = read_u32_be(bytes.data() + 20);
    if (crc_offset - kManifestHeaderSize != count * 8) {
        throw corrupt("wrong table count");
    }
    for (std::size_t i = 0; i < count; ++i) {
        manifest.sstables.push_back(read_u64_be(bytes.data() + kManifestHeaderSize + i * 8));
    }
    return manifest;
}

void commit_manifest(const std::filesystem::path& dir, const Manifest& manifest) {
    const std::size_t crc_offset = kManifestHeaderSize + manifest.sstables.size() * 8;
    std::vector<std::uint8_t> bytes(crc_offset + kManifestCrcSize);
    write_u64_be(bytes.data(), kManifestMagic);
    write_u32_be(bytes.data() + 8, kManifestVersion);
    write_u64_be(bytes.data() + 12, manifest.log_number);
    write_u32_be(bytes.data() + 20, static_cast<std::uint32_t>(manifest.sstables.size()));
    for (std::size_t i = 0; i < manifest.sstables.size(); ++i) {
        write_u64_be(bytes.data() + kManifestHeaderSize + i * 8, manifest.sstables[i]);
    }
    write_u32_be(bytes.data() + crc_offset,
                 compute_crc32(std::span<const std::uint8_t>(bytes).first(crc_offset)));
    replace_file_atomically(manifest_path(dir), bytes);
}

}  // namespace storage
}  // namespace kv
