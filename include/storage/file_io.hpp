#pragma once

#include <cstdint>
#include <filesystem>
#include <span>
#include <system_error>

#include "common/unique_fd.hpp"

namespace kv {
namespace storage {

// Small wrappers over the POSIX file calls the storage engine relies on. They retry on EINTR
// and on short reads/writes, and throw std::system_error naming the file on failure.

// open(2) with O_CLOEXEC. New files are created with mode 0644.
UniqueFd open_file(const std::filesystem::path& path, int flags);

std::uint64_t file_size(int fd, const std::filesystem::path& path);

// Writes all of `data` at `offset`. On failure, part of it may have been written.
void write_all_at(int fd, std::span<const std::uint8_t> data, std::uint64_t offset,
                  const std::filesystem::path& path);

// Fills all of `out` from `offset`. Throws std::runtime_error if the file ends first.
void read_exact_at(int fd, std::span<std::uint8_t> out, std::uint64_t offset,
                   const std::filesystem::path& path);

// Flushes a file's data and metadata to the disk.
void sync_file(int fd, const std::filesystem::path& path);

// Flushes a directory. Creating, renaming or deleting a file changes its *directory*, so
// without this a power cut can undo the change even if the file itself was synced.
void sync_directory(const std::filesystem::path& dir);

// The directory that holds `path` ("." for a bare file name).
std::filesystem::path parent_directory(const std::filesystem::path& path);

// Creates `dir` and any missing parents, and syncs every directory that gained an entry.
void create_directories_durably(const std::filesystem::path& dir);

// Thrown by replace_file_atomically() when the rename was attempted but is not known to be
// durable: after a crash the file may hold either the old or the new contents.
class ReplaceOutcomeUnknown : public std::system_error {
public:
    using std::system_error::system_error;
};

// Replaces the contents of `path`: writes "<path>.tmp", syncs it, renames it over `path` and
// syncs the directory. A crash at any point leaves either the old or the new contents, never
// a mixture. Throws ReplaceOutcomeUnknown for a failure at or after the rename; for any other
// exception, `path` is unchanged.
void replace_file_atomically(const std::filesystem::path& path,
                             std::span<const std::uint8_t> contents);

}  // namespace storage
}  // namespace kv
