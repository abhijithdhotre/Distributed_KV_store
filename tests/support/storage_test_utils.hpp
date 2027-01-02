#pragma once

#include <sys/resource.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <system_error>
#include <thread>

namespace kv {
namespace test {

// A fresh directory, deleted with everything in it when the object goes away.
class TempDir {
public:
    TempDir() {
        auto base = std::filesystem::temp_directory_path();
        dir_ = base / ("kv_test_" + std::to_string(::getpid()) + "_" +
                       std::to_string(counter_++));
        std::filesystem::create_directories(dir_);
    }

    ~TempDir() {
        std::error_code ec;
        std::filesystem::remove_all(dir_, ec);
    }

    const std::filesystem::path& path() const { return dir_; }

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

// Flips one bit of the byte at `offset`.
inline void damage_file(const std::filesystem::path& path, std::uint64_t offset) {
    std::fstream file(path, std::ios::binary | std::ios::in | std::ios::out);
    file.seekg(static_cast<std::streamoff>(offset));
    const char byte = static_cast<char>(file.get() ^ 0x01);
    file.seekp(static_cast<std::streamoff>(offset));
    file.put(byte);
    if (!file.good()) {
        throw std::runtime_error("could not damage " + path.string());
    }
}

// Polls until `condition` holds. Returns false if it still does not after ten seconds.
template <typename Condition>
bool eventually(Condition condition) {
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (!condition()) {
        if (std::chrono::steady_clock::now() > deadline) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
}

}  // namespace test
}  // namespace kv
