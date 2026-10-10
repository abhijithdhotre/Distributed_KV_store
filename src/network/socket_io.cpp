#include "network/socket_io.hpp"

#include <netdb.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>

#include <cerrno>
#include <charconv>
#include <cstring>
#include <stdexcept>
#include <system_error>

namespace kv {
namespace network {

void UniqueFd::reset(int fd) {
    if (fd_ >= 0) {
        ::close(fd_);
    }
    fd_ = fd;
}

bool send_all(int fd, std::string_view data) {
    while (!data.empty()) {
        ssize_t n = ::send(fd, data.data(), data.size(), MSG_NOSIGNAL);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return false;
        }
        data.remove_prefix(static_cast<std::size_t>(n));
    }
    return true;
}

LineReader::Status LineReader::next_line(int fd, std::string& out) {
    for (;;) {
        std::size_t nl = buf_.find('\n', scan_);
        if (nl != std::string::npos) {
            if (nl - start_ > max_line_bytes_) {
                return Status::TooLong;
            }
            out.assign(buf_, start_, nl - start_);
            start_ = nl + 1;
            scan_ = start_;
            if (start_ == buf_.size()) {
                buf_.clear();
                start_ = 0;
                scan_ = 0;
            }
            return Status::Line;
        }

        if (buf_.size() - start_ > max_line_bytes_) {
            return Status::TooLong;
        }

        // Compact consumed bytes before reading more, so the buffer never grows
        // beyond roughly max_line_bytes_ + one recv chunk.
        if (start_ > 0) {
            buf_.erase(0, start_);
            start_ = 0;
        }
        scan_ = buf_.size();

        char chunk[4096];
        ssize_t n = ::recv(fd, chunk, sizeof(chunk), 0);
        if (n == 0) {
            return Status::Closed;
        }
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            return Status::Error;
        }
        buf_.append(chunk, static_cast<std::size_t>(n));
    }
}

UniqueFd connect_tcp(const std::string& host, std::uint16_t port) {
    addrinfo hints{};
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    addrinfo* results = nullptr;
    const std::string port_str = std::to_string(port);
    int rc = ::getaddrinfo(host.c_str(), port_str.c_str(), &hints, &results);
    if (rc != 0) {
        throw std::runtime_error("cannot resolve '" + host + "': " + ::gai_strerror(rc));
    }

    int last_errno = 0;
    UniqueFd fd;
    for (addrinfo* ai = results; ai != nullptr; ai = ai->ai_next) {
        UniqueFd candidate(::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol));
        if (!candidate.valid()) {
            last_errno = errno;
            continue;
        }
        int crc;
        do {
            crc = ::connect(candidate.get(), ai->ai_addr, ai->ai_addrlen);
        } while (crc < 0 && errno == EINTR);
        if (crc == 0) {
            fd = std::move(candidate);
            break;
        }
        last_errno = errno;
    }
    ::freeaddrinfo(results);

    if (!fd.valid()) {
        throw std::runtime_error("cannot connect to " + host + ":" + port_str + ": " +
                                 std::strerror(last_errno));
    }
    return fd;
}

std::optional<std::uint16_t> parse_port(std::string_view text, bool allow_zero) {
    if (text.empty()) {
        return std::nullopt;
    }
    unsigned long value = 0;
    const char* first = text.data();
    const char* last = text.data() + text.size();
    auto [ptr, ec] = std::from_chars(first, last, value);  // Rejects '+', '-', blanks.
    if (ec != std::errc() || ptr != last || value > 65535) {
        return std::nullopt;
    }
    if (value == 0 && !allow_zero) {
        return std::nullopt;
    }
    return static_cast<std::uint16_t>(value);
}

}  // namespace network
}  // namespace kv
