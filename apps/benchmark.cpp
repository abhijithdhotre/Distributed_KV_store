#include <algorithm>
#include <atomic>
#include <chrono>
#include <cmath>
#include <iomanip>
#include <iostream>
#include <random>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "network/binary_protocol.hpp"
#include "network/socket_io.hpp"

namespace {

struct BenchmarkConfig {
    std::string host = "127.0.0.1";
    std::uint16_t port = 9000;
    std::string protocol = "binary";
    std::size_t clients = 8;
    std::size_t requests = 100000;
    int read_ratio = 80;  // 80% GET, 20% SET
    std::size_t keys = 10000;
    std::size_t value_size = 64;
};

void print_usage(const char* prog) {
    std::cout << "Usage: " << prog << " [options]\n"
              << "Options:\n"
              << "  --host <ip>        Server host address (default: 127.0.0.1)\n"
              << "  --port <port>      Server port (default: 9000)\n"
              << "  --protocol <p>     Protocol to test: binary or text (default: binary)\n"
              << "  --clients <n>      Number of concurrent client connections (default: 8)\n"
              << "  --requests <n>     Total number of requests across all clients (default: 100000)\n"
              << "  --read-ratio <pct> Read percentage (0-100, default: 80)\n"
              << "  --keys <n>         Keyspace size (default: 10000)\n"
              << "  --value-size <n>   Value size in bytes (default: 64)\n"
              << "  --help, -h         Show this help message\n";
}

}  // namespace

int main(int argc, char* argv[]) {
    BenchmarkConfig config;

    for (int i = 1; i < argc; ++i) {
        std::string_view arg = argv[i];
        if (arg == "--help" || arg == "-h") {
            print_usage(argv[0]);
            return 0;
        } else if (arg == "--host" && i + 1 < argc) {
            config.host = argv[++i];
        } else if (arg == "--port" && i + 1 < argc) {
            auto p = kv::network::parse_port(argv[++i]);
            if (!p) {
                std::cerr << "Invalid port\n";
                return 1;
            }
            config.port = *p;
        } else if (arg == "--protocol" && i + 1 < argc) {
            config.protocol = argv[++i];
            if (config.protocol != "binary" && config.protocol != "text") {
                std::cerr << "Invalid protocol: " << config.protocol << " (use binary or text)\n";
                return 1;
            }
        } else if (arg == "--clients" && i + 1 < argc) {
            config.clients = std::stoul(argv[++i]);
        } else if (arg == "--requests" && i + 1 < argc) {
            config.requests = std::stoul(argv[++i]);
        } else if (arg == "--read-ratio" && i + 1 < argc) {
            config.read_ratio = std::stoi(argv[++i]);
        } else if (arg == "--keys" && i + 1 < argc) {
            config.keys = std::stoul(argv[++i]);
        } else if (arg == "--value-size" && i + 1 < argc) {
            config.value_size = std::stoul(argv[++i]);
        } else {
            std::cerr << "Unknown option: " << arg << "\n";
            print_usage(argv[0]);
            return 1;
        }
    }

    if (config.clients == 0 || config.requests == 0) {
        std::cerr << "Clients and requests must be > 0\n";
        return 1;
    }

    std::cout << "========================================\n"
              << "Distributed KV Store Benchmark (Phase 2)\n"
              << "========================================\n"
              << "Target:      " << config.host << ":" << config.port << "\n"
              << "Protocol:    " << config.protocol << "\n"
              << "Clients:     " << config.clients << "\n"
              << "Requests:    " << config.requests << "\n"
              << "Read Ratio:  " << config.read_ratio << "%\n"
              << "Keyspace:    " << config.keys << "\n"
              << "Value Size:  " << config.value_size << " bytes\n"
              << "----------------------------------------\n";

    // Pre-populate keyspace so GET requests find data
    std::cout << "Pre-populating " << config.keys << " keys (" << config.protocol << ")..." << std::flush;
    try {
        auto init_sock = kv::network::connect_tcp(config.host, config.port);
        std::string dummy_val(config.value_size, 'x');

        if (config.protocol == "binary") {
            kv::network::BinaryFramer framer;
            kv::network::BinaryResponse resp;
            std::string err_msg;

            for (std::size_t i = 0; i < config.keys; ++i) {
                kv::network::BinaryRequest req;
                req.opcode = kv::network::Opcode::Set;
                req.request_id = static_cast<std::uint32_t>(i + 1);
                req.key = "key_" + std::to_string(i);
                req.value = dummy_val;

                auto bytes = kv::network::encode_request(req);
                if (!kv::network::send_all(init_sock.get(), bytes)) {
                    throw std::runtime_error("Failed to send during binary pre-population");
                }
                if (framer.next_response(init_sock.get(), resp, err_msg) != kv::network::BinaryFramer::Status::Ok) {
                    throw std::runtime_error("Failed to read response during binary pre-population: " + err_msg);
                }
            }
        } else {
            kv::network::LineReader init_reader(64 * 1024);
            std::string resp;

            for (std::size_t i = 0; i < config.keys; ++i) {
                std::string cmd = "SET key_" + std::to_string(i) + " " + dummy_val + "\n";
                if (!kv::network::send_all(init_sock.get(), cmd)) {
                    throw std::runtime_error("Failed to send during text pre-population");
                }
                if (init_reader.next_line(init_sock.get(), resp) != kv::network::LineReader::Status::Line) {
                    throw std::runtime_error("Failed to read response during text pre-population");
                }
            }
        }
        std::cout << " Done.\n";
    } catch (const std::exception& e) {
        std::cerr << "\nPre-population failed: " << e.what() << "\n";
        return 1;
    }

    std::size_t reqs_per_client = config.requests / config.clients;
    std::size_t actual_total_requests = reqs_per_client * config.clients;

    std::atomic<std::size_t> successful_ops{0};
    std::atomic<std::size_t> error_ops{0};

    std::vector<std::vector<double>> thread_latencies(config.clients);
    std::vector<std::thread> workers;
    workers.reserve(config.clients);

    std::string test_val(config.value_size, 'v');

    std::cout << "Starting benchmark with " << config.clients << " threads...\n";
    auto bench_start = std::chrono::steady_clock::now();

    for (std::size_t client_id = 0; client_id < config.clients; ++client_id) {
        workers.emplace_back([&, client_id]() {
            try {
                auto sock = kv::network::connect_tcp(config.host, config.port);
                std::mt19937_64 rng(1337 + client_id);
                std::uniform_int_distribution<std::size_t> key_dist(0, config.keys - 1);
                std::uniform_int_distribution<int> op_dist(1, 100);

                auto& latencies = thread_latencies[client_id];
                latencies.reserve(reqs_per_client);

                if (config.protocol == "binary") {
                    kv::network::BinaryFramer framer;
                    kv::network::BinaryResponse resp;
                    std::string err_msg;

                    for (std::size_t r = 0; r < reqs_per_client; ++r) {
                        std::size_t key_idx = key_dist(rng);
                        std::string key = "key_" + std::to_string(key_idx);
                        bool is_read = (op_dist(rng) <= config.read_ratio);

                        kv::network::BinaryRequest req;
                        req.request_id = static_cast<std::uint32_t>(r + 1);
                        if (is_read) {
                            req.opcode = kv::network::Opcode::Get;
                            req.key = std::move(key);
                        } else {
                            req.opcode = kv::network::Opcode::Set;
                            req.key = std::move(key);
                            req.value = test_val;
                        }

                        auto req_start = std::chrono::steady_clock::now();
                        auto bytes = kv::network::encode_request(req);
                        if (!kv::network::send_all(sock.get(), bytes)) {
                            error_ops.fetch_add(1, std::memory_order_relaxed);
                            break;
                        }

                        if (framer.next_response(sock.get(), resp, err_msg) != kv::network::BinaryFramer::Status::Ok) {
                            error_ops.fetch_add(1, std::memory_order_relaxed);
                            break;
                        }
                        auto req_end = std::chrono::steady_clock::now();

                        if (resp.status == kv::network::StatusCode::Ok) {
                            successful_ops.fetch_add(1, std::memory_order_relaxed);
                        } else {
                            error_ops.fetch_add(1, std::memory_order_relaxed);
                        }

                        double micros = std::chrono::duration<double, std::micro>(req_end - req_start).count();
                        latencies.push_back(micros);
                    }
                } else {
                    kv::network::LineReader reader(64 * 1024);
                    std::string resp;

                    for (std::size_t r = 0; r < reqs_per_client; ++r) {
                        std::size_t key_idx = key_dist(rng);
                        std::string key = "key_" + std::to_string(key_idx);
                        bool is_read = (op_dist(rng) <= config.read_ratio);

                        std::string cmd;
                        if (is_read) {
                            cmd = "GET " + key + "\n";
                        } else {
                            cmd = "SET " + key + " " + test_val + "\n";
                        }

                        auto req_start = std::chrono::steady_clock::now();
                        if (!kv::network::send_all(sock.get(), cmd)) {
                            error_ops.fetch_add(1, std::memory_order_relaxed);
                            break;
                        }

                        if (reader.next_line(sock.get(), resp) != kv::network::LineReader::Status::Line) {
                            error_ops.fetch_add(1, std::memory_order_relaxed);
                            break;
                        }
                        auto req_end = std::chrono::steady_clock::now();

                        if (is_read) {
                            if (resp == "NOT_FOUND" || resp.rfind("ERROR:", 0) == 0) {
                                error_ops.fetch_add(1, std::memory_order_relaxed);
                            } else {
                                successful_ops.fetch_add(1, std::memory_order_relaxed);
                            }
                        } else {
                            if (resp == "OK") {
                                successful_ops.fetch_add(1, std::memory_order_relaxed);
                            } else {
                                error_ops.fetch_add(1, std::memory_order_relaxed);
                            }
                        }

                        double micros = std::chrono::duration<double, std::micro>(req_end - req_start).count();
                        latencies.push_back(micros);
                    }
                }
            } catch (...) {
                error_ops.fetch_add(1, std::memory_order_relaxed);
            }
        });
    }

    for (auto& w : workers) {
        w.join();
    }

    auto bench_end = std::chrono::steady_clock::now();
    double total_seconds = std::chrono::duration<double>(bench_end - bench_start).count();

    // Aggregate latencies
    std::vector<double> all_latencies;
    all_latencies.reserve(actual_total_requests);
    for (const auto& l : thread_latencies) {
        all_latencies.insert(all_latencies.end(), l.begin(), l.end());
    }

    std::sort(all_latencies.begin(), all_latencies.end());

    double sum = 0.0;
    for (double lat : all_latencies) {
        sum += lat;
    }

    std::size_t total_completed = all_latencies.size();
    double avg_latency = total_completed > 0 ? (sum / total_completed) : 0.0;
    double throughput = total_seconds > 0 ? (total_completed / total_seconds) : 0.0;

    auto percentile = [&](double pct) -> double {
        if (all_latencies.empty()) return 0.0;
        std::size_t idx = static_cast<std::size_t>(std::ceil(pct / 100.0 * all_latencies.size())) - 1;
        if (idx >= all_latencies.size()) idx = all_latencies.size() - 1;
        return all_latencies[idx];
    };

    std::cout << "\n========================================\n"
              << "Results (" << config.protocol << ")\n"
              << "========================================\n"
              << "Total time:        " << std::fixed << std::setprecision(4) << total_seconds << " s\n"
              << "Successful ops:    " << successful_ops.load() << "\n"
              << "Failed/Error ops:  " << error_ops.load() << "\n"
              << "Throughput:        " << std::fixed << std::setprecision(2) << throughput << " req/sec\n"
              << "----------------------------------------\n"
              << "Latency (microseconds):\n"
              << "  Average:         " << std::fixed << std::setprecision(1) << avg_latency << " us\n"
              << "  p50 (Median):    " << percentile(50.0) << " us\n"
              << "  p90:             " << percentile(90.0) << " us\n"
              << "  p95:             " << percentile(95.0) << " us\n"
              << "  p99:             " << percentile(99.0) << " us\n"
              << "  p99.9:           " << percentile(99.9) << " us\n"
              << "  Max:             " << (all_latencies.empty() ? 0.0 : all_latencies.back()) << " us\n"
              << "========================================\n";

    return 0;
}
