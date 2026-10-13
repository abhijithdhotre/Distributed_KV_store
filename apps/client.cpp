#include <iostream>
#include <string>
#include <string_view>

#include "common/command.hpp"
#include "network/binary_protocol.hpp"
#include "network/socket_io.hpp"
#include "network/text_protocol.hpp"

namespace {

void print_usage(const char* prog) {
    std::cout << "Usage: " << prog << " [options]\n"
              << "Options:\n"
              << "  --host <ip>          Server host address (default: 127.0.0.1)\n"
              << "  --port <port>        Server port number (default: 9000)\n"
              << "  --protocol <bin|txt> Protocol to use: binary or text (default: binary)\n"
              << "  --help, -h           Show this help message\n";
}

}  // namespace

int main(int argc, char* argv[]) {
    std::string host = "127.0.0.1";
    std::uint16_t port = 9000;
    std::string protocol = "binary";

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
        } else if (arg == "--protocol") {
            if (i + 1 >= argc) {
                std::cerr << "Error: --protocol requires an argument (binary or text)\n";
                return 1;
            }
            protocol = argv[++i];
            if (protocol != "binary" && protocol != "text" && protocol != "bin" && protocol != "txt") {
                std::cerr << "Error: Invalid protocol: " << protocol << " (choose binary or text)\n";
                return 1;
            }
            if (protocol == "bin") protocol = "binary";
            if (protocol == "txt") protocol = "text";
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

    std::cout << "Connected to KV Store on " << host << ":" << port << " (" << protocol << " protocol)\n"
              << "Available commands: SET key value, GET key, DELETE key, exit\n";

    kv::network::LineReader text_reader(64 * 1024);
    kv::network::BinaryFramer bin_framer;
    std::uint32_t next_req_id = 0;
    std::string command_line;

    while (true) {
        std::cout << "> " << std::flush;
        if (!std::getline(std::cin, command_line)) {
            // EOF reached (Ctrl+D or piped input)
            std::cout << "\n";
            break;
        }

        if (command_line == "exit" || command_line == "quit") {
            break;
        }

        if (command_line.empty()) {
            continue;
        }

        if (protocol == "binary") {
            auto parse_res = kv::network::parse_text_command(command_line);
            if (!parse_res.has_value()) {
                continue;
            }
            if (std::holds_alternative<kv::network::ParseError>(*parse_res)) {
                std::cout << "ERROR: " << std::get<kv::network::ParseError>(*parse_res).message << "\n";
                continue;
            }

            const auto& parsed_cmd = std::get<kv::Command>(*parse_res);
            kv::network::BinaryRequest bin_req;
            bin_req.request_id = ++next_req_id;
            switch (parsed_cmd.type) {
                case kv::CommandType::Set: bin_req.opcode = kv::network::Opcode::Set; break;
                case kv::CommandType::Get: bin_req.opcode = kv::network::Opcode::Get; break;
                case kv::CommandType::Delete: bin_req.opcode = kv::network::Opcode::Delete; break;
            }
            bin_req.key = parsed_cmd.key;
            bin_req.value = parsed_cmd.value;

            auto wire_bytes = kv::network::encode_request(bin_req);
            if (!kv::network::send_all(sock.get(), wire_bytes)) {
                std::cout << "Server disconnected\n";
                break;
            }

            kv::network::BinaryResponse bin_resp;
            std::string err_msg;
            auto status = bin_framer.next_response(sock.get(), bin_resp, err_msg);
            if (status == kv::network::BinaryFramer::Status::Ok) {
                switch (bin_resp.status) {
                    case kv::network::StatusCode::Ok:
                        if (bin_resp.payload.empty()) {
                            std::cout << "OK\n";
                        } else {
                            std::cout << bin_resp.payload << "\n";
                        }
                        break;
                    case kv::network::StatusCode::NotFound:
                        std::cout << "NOT_FOUND\n";
                        break;
                    case kv::network::StatusCode::Error:
                        std::cout << "ERROR: " << bin_resp.payload << "\n";
                        break;
                    case kv::network::StatusCode::ServerBusy:
                        std::cout << "ERROR: Server busy\n";
                        break;
                }
            } else if (status == kv::network::BinaryFramer::Status::Closed) {
                std::cout << "Server disconnected\n";
                break;
            } else {
                std::cout << "Error reading binary response: " << err_msg << "\n";
                break;
            }
        } else {
            // Text protocol
            std::string wire_msg = command_line + "\n";
            if (!kv::network::send_all(sock.get(), wire_msg)) {
                std::cout << "Server disconnected\n";
                break;
            }

            std::string response;
            auto status = text_reader.next_line(sock.get(), response);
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
    }

    return 0;
}
