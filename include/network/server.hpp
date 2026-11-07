#pragma once

#include <atomic>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "server/request_handler.hpp"
#include "storage/storage_engine.hpp"

namespace kv {
namespace network {

struct ServerConfig {
    std::string host = "127.0.0.1";          // IPv4 address to bind ("0.0.0.0" = all interfaces).
    std::uint16_t port = 9000;                // 0 = let the OS pick a free port (see Server::port()).
    std::size_t max_connections = 1024;       // Further clients receive "ERROR: Server busy".
    std::size_t max_line_bytes = 64 * 1024;   // Longer request lines close the connection.
    std::string wal_path = "";                // Optional Write-Ahead Log path (empty = in-memory only).
    storage::SyncPolicy wal_sync_policy = storage::SyncPolicy::EveryWrite;
};

// TCP front end for the key-value store (Phase 1: text protocol,
// one worker thread per connection).
//
// Lifecycle:
//   Server s(cfg);
//   s.start();   // binds, listens and spawns the accept thread; throws on failure
//   ...          // serves clients in the background
//   s.stop();    // or ~Server(): disconnects clients and joins every thread
//
// start() and stop() are thread-safe. A stopped server cannot be restarted.
class Server {
public:
    explicit Server(ServerConfig config);
    ~Server();

    Server(const Server&) = delete;
    Server& operator=(const Server&) = delete;
    Server(Server&&) = delete;
    Server& operator=(Server&&) = delete;

    // Throws std::system_error (socket errors, e.g. port in use),
    // std::invalid_argument (bad host) or std::logic_error (called twice).
    void start();

    // Idempotent. Blocks until all connections are closed and all threads joined.
    void stop();

    // The actually bound port (useful when ServerConfig::port == 0). 0 before start().
    std::uint16_t port() const { return bound_port_.load(); }

private:
    void accept_loop();
    void handle_client(std::uint64_t conn_id, int fd);
    void serve_connection(int fd);
    void reap_finished_workers();

    const ServerConfig config_;
    storage::StorageEngine engine_;
    server::RequestHandler handler_{engine_};

    // Serializes start()/stop(); guards started_ / stopped_.
    std::mutex lifecycle_mu_;
    bool started_ = false;
    bool stopped_ = false;

    int listen_fd_ = -1;  // Written only by start()/stop(), never while accept_thread_ runs.
    std::atomic<std::uint16_t> bound_port_{0};
    std::thread accept_thread_;

    // mu_ guards everything below.
    std::mutex mu_;
    std::condition_variable cv_;  // Signalled whenever a connection is removed.
    bool running_ = false;
    std::uint64_t next_conn_id_ = 0;
    std::unordered_map<std::uint64_t, int> active_fds_;        // conn id -> socket
    std::unordered_map<std::uint64_t, std::thread> workers_;   // conn id -> worker thread
    std::vector<std::uint64_t> finished_;                       // workers ready to be joined
};

}  // namespace network
}  // namespace kv
