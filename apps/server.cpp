#include <csignal>
#include <iostream>
#include <string>
#include <string_view>

#include "network/server.hpp"
#include "network/socket_io.hpp"

namespace {

void print_usage(const char* prog) {
    std::cout << "Usage: " << prog << " [options]\n"
              << "Options:\n"
              << "  --host <ip>    Bind host address (default: 127.0.0.1)\n"
              << "  --port <port>  Bind port number (default: 9000, 1-65535)\n"
              << "  --wal <path>   Write-Ahead Log file path (default: data/kv.wal)\n"
              << "  --no-wal       Run purely in-memory without WAL persistence\n"
              << "  --help, -h     Show this help message\n";
}

}  // namespace

int main(int argc, char* argv[]) {
    // Ignore SIGPIPE globally
    std::signal(SIGPIPE, SIG_IGN);

    // Block SIGINT and SIGTERM before starting threads, so sigwait can handle them synchronously
    sigset_t sigset;
    sigemptyset(&sigset);
    sigaddset(&sigset, SIGINT);
    sigaddset(&sigset, SIGTERM);
    pthread_sigmask(SIG_BLOCK, &sigset, nullptr);

    kv::network::ServerConfig config;
    config.wal_path = "data/kv.wal";

    for (int i = 1; i < argc; ++i) {
        std::string_view arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            return 0;
        } else if (arg == "--host") {
            if (i + 1 >= argc) {
                std::cerr << "Error: --host requires an argument\n";
                return 1;
            }
            config.host = argv[++i];
        } else if (arg == "--port") {
            if (i + 1 >= argc) {
                std::cerr << "Error: --port requires an argument\n";
                return 1;
            }
            auto port_opt = kv::network::parse_port(argv[++i]);
            if (!port_opt.has_value()) {
                std::cerr << "Error: Invalid port number: " << argv[i] << " (must be 1-65535)\n";
                return 1;
            }
            config.port = *port_opt;
        } else if (arg == "--wal") {
            if (i + 1 >= argc) {
                std::cerr << "Error: --wal requires a file path\n";
                return 1;
            }
            config.wal_path = argv[++i];
        } else if (arg == "--no-wal") {
            config.wal_path.clear();
        } else {
            // Positional port for backwards compatibility
            auto port_opt = kv::network::parse_port(arg);
            if (port_opt.has_value()) {
                config.port = *port_opt;
            } else {
                std::cerr << "Error: Unknown argument: " << arg << "\n";
                print_usage(argv[0]);
                return 1;
            }
        }
    }

    try {
        kv::network::Server server(config);
        server.start();

        std::cout << "Server listening on " << config.host << ":" << server.port() << " (Press Ctrl+C to stop)\n";

        int sig = 0;
        sigwait(&sigset, &sig);
        std::cout << "\nReceived signal " << sig << ", shutting down gracefully...\n";

        server.stop();
        std::cout << "Server stopped.\n";
    } catch (const std::exception& e) {
        std::cerr << "Fatal error: " << e.what() << "\n";
        return 1;
    }

    return 0;
}
