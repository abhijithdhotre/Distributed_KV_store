#include "network/server.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstring>
#include <iostream>
#include <stdexcept>
#include <system_error>
#include <utility>

#include "network/socket_io.hpp"
#include "network/text_protocol.hpp"

namespace kv {
namespace network {

Server::Server(ServerConfig config) : config_(std::move(config)) {}

Server::~Server() {
    stop();
}

void Server::start() {
    std::lock_guard<std::mutex> life_lock(lifecycle_mu_);
    if (started_) {
        throw std::logic_error("Server already started");
    }

    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) {
        throw std::system_error(errno, std::generic_category(), "socket() failed");
    }

    int opt = 1;
    if (::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt)) < 0) {
        int err = errno;
        ::close(listen_fd_);
        listen_fd_ = -1;
        throw std::system_error(err, std::generic_category(), "setsockopt(SO_REUSEADDR) failed");
    }

    sockaddr_in addr{};
    addr.sin_family = AF_INET;
    addr.sin_port = htons(config_.port);
    if (::inet_pton(AF_INET, config_.host.c_str(), &addr.sin_addr) <= 0) {
        ::close(listen_fd_);
        listen_fd_ = -1;
        throw std::invalid_argument("Invalid host IP address: " + config_.host);
    }

    if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) < 0) {
        int err = errno;
        ::close(listen_fd_);
        listen_fd_ = -1;
        throw std::system_error(err, std::generic_category(),
                                "bind() failed on " + config_.host + ":" + std::to_string(config_.port));
    }

    if (::listen(listen_fd_, SOMAXCONN) < 0) {
        int err = errno;
        ::close(listen_fd_);
        listen_fd_ = -1;
        throw std::system_error(err, std::generic_category(), "listen() failed");
    }

    sockaddr_in bound_addr{};
    socklen_t bound_len = sizeof(bound_addr);
    if (::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&bound_addr), &bound_len) == 0) {
        bound_port_.store(ntohs(bound_addr.sin_port));
    } else {
        bound_port_.store(config_.port);
    }

    {
        std::lock_guard<std::mutex> lock(mu_);
        running_ = true;
    }
    started_ = true;
    accept_thread_ = std::thread(&Server::accept_loop, this);
}

void Server::stop() {
    std::lock_guard<std::mutex> life_lock(lifecycle_mu_);
    if (!started_ || stopped_) {
        return;
    }
    stopped_ = true;

    {
        std::lock_guard<std::mutex> lock(mu_);
        running_ = false;
        for (const auto& [id, fd] : active_fds_) {
            ::shutdown(fd, SHUT_RDWR);
        }
    }

    if (listen_fd_ >= 0) {
        ::shutdown(listen_fd_, SHUT_RDWR);
    }

    if (accept_thread_.joinable()) {
        accept_thread_.join();
    }

    {
        std::unique_lock<std::mutex> lock(mu_);
        cv_.wait(lock, [this]() { return active_fds_.empty(); });
        reap_finished_workers();
        for (auto& [id, th] : workers_) {
            if (th.joinable()) {
                th.join();
            }
        }
        workers_.clear();
    }

    if (listen_fd_ >= 0) {
        ::close(listen_fd_);
        listen_fd_ = -1;
    }
}

void Server::accept_loop() {
    while (true) {
        sockaddr_in client_addr{};
        socklen_t client_len = sizeof(client_addr);
        int client_fd = ::accept(listen_fd_, reinterpret_cast<sockaddr*>(&client_addr), &client_len);
        if (client_fd < 0) {
            {
                std::lock_guard<std::mutex> lock(mu_);
                if (!running_) {
                    break;
                }
            }
            if (errno == EINTR || errno == ECONNABORTED) {
                continue;
            }
            if (errno == EMFILE || errno == ENFILE) {
                std::this_thread::sleep_for(std::chrono::milliseconds(10));
                continue;
            }
            break;
        }

        std::unique_lock<std::mutex> lock(mu_);
        reap_finished_workers();
        if (!running_) {
            ::close(client_fd);
            break;
        }

        if (active_fds_.size() >= config_.max_connections) {
            lock.unlock();
            send_all(client_fd, "ERROR: Server busy\n");
            ::close(client_fd);
            continue;
        }

        std::uint64_t conn_id = ++next_conn_id_;
        active_fds_[conn_id] = client_fd;
        workers_[conn_id] = std::thread(&Server::handle_client, this, conn_id, client_fd);
    }
}

void Server::serve_connection(int fd) {
    LineReader reader(config_.max_line_bytes);
    std::string line;

    while (true) {
        LineReader::Status status = reader.next_line(fd, line);
        if (status == LineReader::Status::Closed || status == LineReader::Status::Error) {
            break;
        }
        if (status == LineReader::Status::TooLong) {
            send_all(fd, "ERROR: Line too long\n");
            break;
        }
        if (status == LineReader::Status::Line) {
            auto parse_res = parse_text_command(line);
            if (!parse_res.has_value()) {
                continue;  // Blank line: ignore
            }

            Response response;
            if (std::holds_alternative<ParseError>(*parse_res)) {
                response = Response{ResponseStatus::Error, std::get<ParseError>(*parse_res).message};
            } else {
                try {
                    response = handler_.execute(std::get<Command>(*parse_res));
                } catch (const std::exception& e) {
                    response = Response{ResponseStatus::Error, "Internal error"};
                } catch (...) {
                    response = Response{ResponseStatus::Error, "Internal error"};
                }
            }

            std::string formatted = format_text_response(response);
            if (!send_all(fd, formatted)) {
                break;
            }
        }
    }
}

void Server::handle_client(std::uint64_t conn_id, int fd) {
    serve_connection(fd);

    std::unique_lock<std::mutex> lock(mu_);
    ::close(fd);
    active_fds_.erase(conn_id);
    finished_.push_back(conn_id);
    cv_.notify_all();
}

void Server::reap_finished_workers() {
    for (std::uint64_t id : finished_) {
        auto it = workers_.find(id);
        if (it != workers_.end()) {
            if (it->second.joinable()) {
                it->second.join();
            }
            workers_.erase(it);
        }
    }
    finished_.clear();
}

}  // namespace network
}  // namespace kv
