#include "storage/file_io.hpp"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <stdexcept>
#include <string>
#include <vector>

namespace kv {
namespace storage {

namespace {

[[noreturn]] void throw_errno(int err, const char* action, const std::filesystem::path& path) {
    throw std::system_error(err, std::generic_category(),
                            std::string(action) + " failed on " + path.string());
}

}  // namespace

UniqueFd open_file(const std::filesystem::path& path, int flags) {
    while (true) {
        const int fd = ::open(path.c_str(), flags | O_CLOEXEC, 0644);
        if (fd >= 0) {
            return UniqueFd(fd);
        }
        if (errno != EINTR) {
            throw_errno(errno, "open()", path);
        }
    }
}

std::uint64_t file_size(int fd, const std::filesystem::path& path) {
    struct stat st{};
    if (::fstat(fd, &st) < 0) {
        throw_errno(errno, "fstat()", path);
    }
    return static_cast<std::uint64_t>(st.st_size);
}

void write_all_at(int fd, std::span<const std::uint8_t> data, std::uint64_t offset,
                  const std::filesystem::path& path) {
    std::size_t written = 0;
    while (written < data.size()) {
        const ssize_t n = ::pwrite(fd, data.data() + written, data.size() - written,
                                   static_cast<off_t>(offset + written));
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            throw_errno(errno, "pwrite()", path);
        }
        written += static_cast<std::size_t>(n);
    }
}

void read_exact_at(int fd, std::span<std::uint8_t> out, std::uint64_t offset,
                   const std::filesystem::path& path) {
    std::size_t read_total = 0;
    while (read_total < out.size()) {
        const ssize_t n = ::pread(fd, out.data() + read_total, out.size() - read_total,
                                  static_cast<off_t>(offset + read_total));
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            throw_errno(errno, "pread()", path);
        }
        if (n == 0) {
            throw std::runtime_error("Unexpected end of file in " + path.string());
        }
        read_total += static_cast<std::size_t>(n);
    }
}

void sync_file(int fd, const std::filesystem::path& path) {
    while (::fsync(fd) < 0) {
        if (errno != EINTR) {
            throw_errno(errno, "fsync()", path);
        }
    }
}

void sync_directory(const std::filesystem::path& dir) {
    const UniqueFd fd = open_file(dir, O_RDONLY | O_DIRECTORY);
    sync_file(fd.get(), dir);
}

std::filesystem::path parent_directory(const std::filesystem::path& path) {
    std::filesystem::path parent = path.parent_path();
    return parent.empty() ? std::filesystem::path(".") : parent;
}

void create_directories_durably(const std::filesystem::path& dir) {
    // "data/" and "data" name the same directory, but parent_path() of the first is "data".
    const std::filesystem::path target = dir.has_filename() ? dir : dir.parent_path();
    if (target.empty() || std::filesystem::is_directory(target)) {
        return;
    }
    const std::filesystem::path parent = parent_directory(target);
    create_directories_durably(parent);
    std::filesystem::create_directory(target);
    sync_directory(parent);
}

void replace_file_atomically(const std::filesystem::path& path,
                             std::span<const std::uint8_t> contents) {
    std::filesystem::path tmp = path;
    tmp += ".tmp";
    try {
        const UniqueFd fd = open_file(tmp, O_CREAT | O_WRONLY | O_TRUNC);
        write_all_at(fd.get(), contents, 0, tmp);
        sync_file(fd.get(), tmp);
    } catch (...) {
        ::unlink(tmp.c_str());
        throw;
    }

    if (::rename(tmp.c_str(), path.c_str()) < 0) {
        throw ReplaceOutcomeUnknown(errno, std::generic_category(),
                                    "rename() failed on " + path.string());
    }
    try {
        sync_directory(parent_directory(path));
    } catch (const std::system_error& e) {
        throw ReplaceOutcomeUnknown(e.code(), "Could not sync the directory of " + path.string());
    }
}

}  // namespace storage
}  // namespace kv
