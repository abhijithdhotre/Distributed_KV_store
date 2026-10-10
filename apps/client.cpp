#include <iostream>
#include <string>
#include <string_view>

#include "network/socket_io.hpp"

namespace {

void print_usage(const char* prog) {
    std::cout << "Usage: " << prog << " [options]\n"
              << "Options:\n"
              << "  --host <ip>    Server host address (default: 127.0.0.1)\n"
              << "  --port <port>  Server port number (default: 9000)\n"
              << "  --help, -h     Show this help message\n";
}

}  // namespace

int main(int argc, char* argv[]) {
    std::string host = "127.0.0.1";
    std::uint16_t port = 9000;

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
            host = argv[++i];
        } else if (arg == "--port") {
            if (i + 1 >= argc) {
                std::cerr << "Error: --port requires an argument\n";
                return 1;
            }
            auto port_opt = kv::network::parse_port(argv[++i]);
            if (!port_opt.has_value()) {
                std::cerr << "Error: Invalid port: " << argv[i] << "\n";
                return 1;
            }
            port = *port_opt;
        } else {
            auto port_opt = kv::network::parse_port(arg);
            if (port_opt.has_value()) {
                port = *port_opt;
            } else {
                std::cerr << "Error: Unknown argument: " << arg << "\n";
                print_usage(argv[0]);
                return 1;
            }
        }
    }

    kv::network::UniqueFd sock;
    try {
        sock = kv::network::connect_tcp(host, port);
    } catch (const std::exception& e) {
        std::cerr << "Connection failed: " << e.what() << "\n";
        return 1;
    }

    std::cout << "Connected to KV Store on " << host << ":" << port << "\n"
              << "Available commands: SET key value, GET key, DELETE key, exit\n";

    kv::network::LineReader reader(64 * 1024);
    std::string command;

    while (true) {
        std::cout << "> " << std::flush;
        if (!std::getline(std::cin, command)) {
            // EOF reached (Ctrl+D or piped input)
            std::cout << "\n";
            break;
        }

        if (command == "exit" || command == "quit") {
            break;
        }

        if (command.empty()) {
            continue;
        }

        std::string wire_msg = command + "\n";
        if (!kv::network::send_all(sock.get(), wire_msg)) {
            std::cout << "Server disconnected\n";
            break;
        }

        std::string response;
        auto status = reader.next_line(sock.get(), response);
        if (status == kv::network::LineReader::Status::Line) {
            std::cout << response << "\n";
        } else if (status == kv::network::LineReader::Status::Closed) {
            std::cout << "Server disconnected\n";
            break;
        } else {
            std::cout << "Error reading response from server\n";
            break;
        }
    }

    return 0;
}
