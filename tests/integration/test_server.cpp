#include <gtest/gtest.h>

#include <chrono>
#include <string>
#include <thread>
#include <vector>

#include "network/server.hpp"
#include "network/socket_io.hpp"
#include "support/storage_test_utils.hpp"

using namespace kv::network;

class ServerIntegrationTest : public ::testing::Test {
protected:
    void SetUp() override {
        ServerConfig config;
        config.host = "127.0.0.1";
        config.port = 0;  // Auto-assigned port
        config.max_connections = 32;
        config.max_line_bytes = 1024;  // Small limit for testing line length

        server_ = std::make_unique<Server>(config);
        server_->start();
        port_ = server_->port();
        ASSERT_GT(port_, 0);
    }

    void TearDown() override {
        if (server_) {
            server_->stop();
        }
    }

    std::unique_ptr<Server> server_;
    std::uint16_t port_ = 0;
};

TEST_F(ServerIntegrationTest, BasicRoundTrip) {
    auto sock = connect_tcp("127.0.0.1", port_);
    LineReader reader(4096);
    std::string resp;

    ASSERT_TRUE(send_all(sock.get(), "SET test_k test_v\n"));
    ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
    EXPECT_EQ(resp, "OK");

    ASSERT_TRUE(send_all(sock.get(), "GET test_k\n"));
    ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
    EXPECT_EQ(resp, "test_v");

    ASSERT_TRUE(send_all(sock.get(), "DELETE test_k\n"));
    ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
    EXPECT_EQ(resp, "OK");

    ASSERT_TRUE(send_all(sock.get(), "GET test_k\n"));
    ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
    EXPECT_EQ(resp, "NOT_FOUND");
}

TEST_F(ServerIntegrationTest, PipelinedCommandsInSingleWrite) {
    // Regression test for B1: Two commands sent in a single write buffer
    auto sock = connect_tcp("127.0.0.1", port_);
    LineReader reader(4096);
    std::string resp;

    std::string pipelined = "SET pipe_k pipe_v\nGET pipe_k\n";
    ASSERT_TRUE(send_all(sock.get(), pipelined));

    ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
    EXPECT_EQ(resp, "OK");

    ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
    EXPECT_EQ(resp, "pipe_v");
}

TEST_F(ServerIntegrationTest, SplitCommandAcrossMultipleWrites) {
    // Regression test for B2: A single command split across multiple TCP chunks
    auto sock = connect_tcp("127.0.0.1", port_);
    LineReader reader(4096);
    std::string resp;

    ASSERT_TRUE(send_all(sock.get(), "SET split"));
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
    ASSERT_TRUE(send_all(sock.get(), "_key split_val\n"));

    ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
    EXPECT_EQ(resp, "OK");

    ASSERT_TRUE(send_all(sock.get(), "GET split_key\n"));
    ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
    EXPECT_EQ(resp, "split_val");
}

TEST_F(ServerIntegrationTest, SecondServerOnSamePortThrows) {
    // Regression test for B3: SO_REUSEPORT removed; binding second server fails
    ServerConfig config2;
    config2.host = "127.0.0.1";
    config2.port = port_;

    Server second_server(config2);
    EXPECT_THROW(second_server.start(), std::system_error);
}

TEST_F(ServerIntegrationTest, ConcurrentClients) {
    // 16 concurrent clients writing distinct keys
    constexpr int kClients = 16;
    std::vector<std::thread> workers;
    workers.reserve(kClients);

    for (int i = 0; i < kClients; ++i) {
        workers.emplace_back([this, i]() {
            auto sock = connect_tcp("127.0.0.1", port_);
            LineReader reader(4096);
            std::string resp;

            std::string key = "c_key_" + std::to_string(i);
            std::string val = "c_val_" + std::to_string(i);

            ASSERT_TRUE(send_all(sock.get(), "SET " + key + " " + val + "\n"));
            ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
            EXPECT_EQ(resp, "OK");
        });
    }

    for (auto& w : workers) {
        w.join();
    }

    // Verify all keys are present
    auto sock = connect_tcp("127.0.0.1", port_);
    LineReader reader(4096);
    std::string resp;

    for (int i = 0; i < kClients; ++i) {
        std::string key = "c_key_" + std::to_string(i);
        std::string val = "c_val_" + std::to_string(i);
        ASSERT_TRUE(send_all(sock.get(), "GET " + key + "\n"));
        ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
        EXPECT_EQ(resp, val);
    }
}

TEST_F(ServerIntegrationTest, ClientAbruptDisconnectDoesNotCrashServer) {
    // Regression test for B6: client abruptly closes connection
    for (int i = 0; i < 5; ++i) {
        auto sock = connect_tcp("127.0.0.1", port_);
        send_all(sock.get(), "SET temp_k temp_v\n");
        // Close socket immediately without reading response
    }

    // Server should still be healthy
    auto sock = connect_tcp("127.0.0.1", port_);
    LineReader reader(4096);
    std::string resp;

    // Other threads serve the connections above, so their writes may take a moment to appear.
    EXPECT_TRUE(kv::test::eventually([&] {
        return send_all(sock.get(), "GET temp_k\n") &&
               reader.next_line(sock.get(), resp) == LineReader::Status::Line && resp == "temp_v";
    })) << "last response: " << resp;
}

TEST_F(ServerIntegrationTest, GracefulStopWithIdleClients) {
    // Regression test for B7, B8: stop() joins and shuts down active clients promptly
    auto sock1 = connect_tcp("127.0.0.1", port_);
    auto sock2 = connect_tcp("127.0.0.1", port_);

    auto stop_start = std::chrono::steady_clock::now();
    server_->stop();
    auto stop_end = std::chrono::steady_clock::now();

    double stop_ms = std::chrono::duration<double, std::milli>(stop_end - stop_start).count();
    EXPECT_LT(stop_ms, 1000.0);  // Should finish well within 1 second
}

TEST_F(ServerIntegrationTest, LineLengthLimitExceededClosesConnection) {
    // Regression test for B12: lines exceeding max_line_bytes receive error and connection closes
    auto sock = connect_tcp("127.0.0.1", port_);
    LineReader reader(4096);
    std::string resp;

    // Server configured with max_line_bytes = 1024
    std::string long_cmd(2000, 'x');
    long_cmd += "\n";

    ASSERT_TRUE(send_all(sock.get(), long_cmd));
    ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
    EXPECT_EQ(resp, "ERROR: Line too long");

    // Connection should be closed by server
    ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Closed);
}

TEST(ServerConnectionCapTest, RejectsExcessiveConnections) {
    // Regression test for B12: server busy upon exceeding max_connections
    ServerConfig config;
    config.host = "127.0.0.1";
    config.port = 0;
    config.max_connections = 2;

    Server server(config);
    server.start();
    uint16_t port = server.port();

    auto sock1 = connect_tcp("127.0.0.1", port);
    auto sock2 = connect_tcp("127.0.0.1", port);

    // Third connection should be rejected with busy error
    auto sock3 = connect_tcp("127.0.0.1", port);
    LineReader reader(4096);
    std::string resp;

    ASSERT_EQ(reader.next_line(sock3.get(), resp), LineReader::Status::Line);
    EXPECT_EQ(resp, "ERROR: Server busy");

    server.stop();
}
