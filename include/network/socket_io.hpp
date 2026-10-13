#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "network/binary_protocol.hpp"

namespace kv {
namespace network {

// Move-only owner of a file descriptor; closes it on destruction.
class UniqueFd {
public:
    UniqueFd() = default;
    explicit UniqueFd(int fd) : fd_(fd) {}
    ~UniqueFd() { reset(); }

    UniqueFd(const UniqueFd&) = delete;
    UniqueFd& operator=(const UniqueFd&) = delete;
    UniqueFd(UniqueFd&& other) noexcept : fd_(other.release()) {}
    UniqueFd& operator=(UniqueFd&& other) noexcept {
        if (this != &other) {
            reset(other.release());
        }
        return *this;
    }

    int get() const { return fd_; }
    bool valid() const { return fd_ >= 0; }
    int release() {
        int fd = fd_;
        fd_ = -1;
        return fd;
    }
    void reset(int fd = -1);

private:
    int fd_ = -1;
};

// Writes all of `data` to `fd`, retrying on partial writes and EINTR.
// Never raises SIGPIPE (uses MSG_NOSIGNAL). Returns false on any socket error.
bool send_all(int fd, std::string_view data);
bool send_all(int fd, std::span<const std::uint8_t> data);

// Splits a TCP byte stream into '\n'-terminated lines.
//
// TCP has no message boundaries: one recv() may return half a line, or several
// lines at once. LineReader buffers bytes across recv() calls and hands out one
// complete line at a time (without the '\n').
class LineReader {
public:
    enum class Status {
        Line,     // `out` holds one complete line.
        Closed,   // Peer closed the connection (any unterminated partial line is discarded).
        Error,    // recv() failed (e.g. connection reset, or the socket was shut down).
        TooLong,  // A line exceeded max_line_bytes; the stream cannot be resynchronized.
    };

    explicit LineReader(std::size_t max_line_bytes) : max_line_bytes_(max_line_bytes) {}

    // Blocks until a full line is available or the stream ends.
    Status next_line(int fd, std::string& out);

    // Pre-loads bytes already read during protocol sniffing.
    void append_initial_bytes(std::string_view bytes);

private:
    std::size_t max_line_bytes_;
    std::string buf_;
    std::size_t start_ = 0;  // Offset of the first unconsumed byte in buf_.
    std::size_t scan_ = 0;   // Bytes in [start_, scan_) are known to contain no '\n'.
};

// Buffers TCP byte stream and decodes length-prefixed Binary packets.
class BinaryFramer {
public:
    enum class Status {
        Ok,
        Closed,
        Error,
        ProtocolError
    };

    explicit BinaryFramer(std::size_t max_buffer_size = 17 * 1024 * 1024)
        : max_buffer_size_(max_buffer_size) {}

    // Blocks until a complete BinaryRequest is available or stream terminates.
    Status next_request(int fd, BinaryRequest& out, std::string& error_msg);

    // Blocks until a complete BinaryResponse is available or stream terminates.
    Status next_response(int fd, BinaryResponse& out, std::string& error_msg);

    // Pre-loads bytes already read during protocol sniffing.
    void append_initial_bytes(std::span<const std::uint8_t> bytes);

private:
    std::size_t max_buffer_size_;
    std::vector<std::uint8_t> buf_;
    std::size_t start_ = 0;
};

// Opens a TCP connection to host:port (host may be a name or an IPv4/IPv6 literal).
// Throws std::runtime_error with a descriptive message on failure.
UniqueFd connect_tcp(const std::string& host, std::uint16_t port);

// Strictly parses a decimal port number. Rejects empty strings, signs, trailing
// characters and out-of-range values. Port 0 is accepted only if allow_zero is true.
std::optional<std::uint16_t> parse_port(std::string_view text, bool allow_zero = false);

}  // namespace network
}  // namespace kv
