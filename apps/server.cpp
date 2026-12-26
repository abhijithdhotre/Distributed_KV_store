#include <charconv>
#include <csignal>
#include <cstddef>
#include <iostream>
#include <optional>
#include <string>
#include <string_view>
#include <system_error>

#include "network/server.hpp"
#include "network/socket_io.hpp"

namespace {

void print_usage(const char* prog) {
    std::cout << "Usage: " << prog << " [options]\n"
              << "Options:\n"
              << "  --host <ip>        Bind host address (default: 127.0.0.1)\n"
              << "  --port <port>      Bind port number (default: 9000, 1-65535)\n"
              << "  --data-dir <dir>   Directory for the WAL and SSTables (default: data)\n"
              << "  --memtable-mb <n>  Write the MemTable to an SSTable at this size\n"
              << "                     (default: 64, 1-65536); memory use is about twice this\n"
              << "  --no-wal           Run purely in-memory without persistence\n"
              << "  --help, -h         Show this help message\n";
}

std::optional<std::size_t> parse_memtable_mb(std::string_view text) {
    std::size_t megabytes = 0;
    const auto [end, ec] = std::from_chars(text.data(), text.data() + text.size(), megabytes);
    if (ec != std::errc() || end != text.data() + text.size() || megabytes < 1 ||
        megabytes > 65536) {
        return std::nullopt;
    }
    return megabytes;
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
    config.storage.data_dir = "data";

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
        } else if (arg == "--data-dir") {
            if (i + 1 >= argc || std::string_view(argv[i + 1]).empty()) {
                std::cerr << "Error: --data-dir requires a directory\n";
                return 1;
            }
            config.storage.data_dir = argv[++i];
        } else if (arg == "--memtable-mb") {
            if (i + 1 >= argc) {
                std::cerr << "Error: --memtable-mb requires an argument\n";
                return 1;
            }
            const auto megabytes = parse_memtable_mb(argv[++i]);
            if (!megabytes.has_value()) {
                std::cerr << "Error: Invalid MemTable size: " << argv[i] << " (must be 1-65536)\n";
                return 1;
            }
            config.storage.memtable_bytes = *megabytes * 1024 * 1024;
        } else if (arg == "--wal") {
            std::cerr << "Error: --wal was replaced by --data-dir <dir>, which holds the WAL and the "
                         "SSTables.\nTo keep the data of an existing WAL, name it kv.wal inside that "
                         "directory.\n";
            return 1;
        } else if (arg == "--no-wal") {
            config.storage.data_dir.clear();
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
