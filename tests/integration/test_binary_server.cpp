#include <gtest/gtest.h>

#include <chrono>
#include <string>
#include <thread>
#include <vector>

#include "network/binary_protocol.hpp"
#include "network/server.hpp"
#include "network/socket_io.hpp"

using namespace kv::network;

class BinaryServerIntegrationTest : public ::testing::Test {
protected:
    void SetUp() override {
        ServerConfig config;
        config.host = "127.0.0.1";
        config.port = 0;  // Ephemeral port
        config.max_connections = 32;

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

TEST_F(BinaryServerIntegrationTest, EndToEndBinaryOperations) {
    auto sock = connect_tcp("127.0.0.1", port_);
    BinaryFramer framer;
    BinaryResponse resp;
    std::string err_msg;

    // 1. SET
    BinaryRequest set_req{Opcode::Set, 101, "bin_k", "bin_v"};
    ASSERT_TRUE(send_all(sock.get(), encode_request(set_req)));
    ASSERT_EQ(framer.next_response(sock.get(), resp, err_msg), BinaryFramer::Status::Ok);
    EXPECT_EQ(resp.status, StatusCode::Ok);
    EXPECT_EQ(resp.request_id, 101);

    // 2. GET
    BinaryRequest get_req{Opcode::Get, 102, "bin_k", ""};
    ASSERT_TRUE(send_all(sock.get(), encode_request(get_req)));
    ASSERT_EQ(framer.next_response(sock.get(), resp, err_msg), BinaryFramer::Status::Ok);
    EXPECT_EQ(resp.status, StatusCode::Ok);
    EXPECT_EQ(resp.request_id, 102);
    EXPECT_EQ(resp.payload, "bin_v");

    // 3. DELETE
    BinaryRequest del_req{Opcode::Delete, 103, "bin_k", ""};
    ASSERT_TRUE(send_all(sock.get(), encode_request(del_req)));
    ASSERT_EQ(framer.next_response(sock.get(), resp, err_msg), BinaryFramer::Status::Ok);
    EXPECT_EQ(resp.status, StatusCode::Ok);
    EXPECT_EQ(resp.request_id, 103);

    // 4. GET again (NotFound)
    BinaryRequest get_missing{Opcode::Get, 104, "bin_k", ""};
    ASSERT_TRUE(send_all(sock.get(), encode_request(get_missing)));
    ASSERT_EQ(framer.next_response(sock.get(), resp, err_msg), BinaryFramer::Status::Ok);
    EXPECT_EQ(resp.status, StatusCode::NotFound);
    EXPECT_EQ(resp.request_id, 104);
}

TEST_F(BinaryServerIntegrationTest, PipelinedBinaryRequests) {
    auto sock = connect_tcp("127.0.0.1", port_);
    BinaryFramer framer;

    // Concat 3 requests into one send buffer
    auto b1 = encode_request(BinaryRequest{Opcode::Set, 1, "k1", "v1"});
    auto b2 = encode_request(BinaryRequest{Opcode::Set, 2, "k2", "v2"});
    auto b3 = encode_request(BinaryRequest{Opcode::Get, 3, "k1", ""});

    std::vector<std::uint8_t> all_bytes;
    all_bytes.insert(all_bytes.end(), b1.begin(), b1.end());
    all_bytes.insert(all_bytes.end(), b2.begin(), b2.end());
    all_bytes.insert(all_bytes.end(), b3.begin(), b3.end());

    ASSERT_TRUE(send_all(sock.get(), all_bytes));

    BinaryResponse r1, r2, r3;
    std::string err;
    ASSERT_EQ(framer.next_response(sock.get(), r1, err), BinaryFramer::Status::Ok);
    EXPECT_EQ(r1.request_id, 1);
    EXPECT_EQ(r1.status, StatusCode::Ok);

    ASSERT_EQ(framer.next_response(sock.get(), r2, err), BinaryFramer::Status::Ok);
    EXPECT_EQ(r2.request_id, 2);
    EXPECT_EQ(r2.status, StatusCode::Ok);

    ASSERT_EQ(framer.next_response(sock.get(), r3, err), BinaryFramer::Status::Ok);
    EXPECT_EQ(r3.request_id, 3);
    EXPECT_EQ(r3.status, StatusCode::Ok);
    EXPECT_EQ(r3.payload, "v1");
}

TEST_F(BinaryServerIntegrationTest, FragmentedBinaryStream) {
    auto sock = connect_tcp("127.0.0.1", port_);
    BinaryFramer framer;

    auto bytes = encode_request(BinaryRequest{Opcode::Set, 77, "frag_k", "frag_val"});
    ASSERT_GT(bytes.size(), 8);

    // Send half the header
    std::span<const std::uint8_t> half1(bytes.data(), 8);
    ASSERT_TRUE(send_all(sock.get(), half1));
    std::this_thread::sleep_for(std::chrono::milliseconds(30));

    // Send remaining bytes
    std::span<const std::uint8_t> half2(bytes.data() + 8, bytes.size() - 8);
    ASSERT_TRUE(send_all(sock.get(), half2));

    BinaryResponse resp;
    std::string err;
    ASSERT_EQ(framer.next_response(sock.get(), resp, err), BinaryFramer::Status::Ok);
    EXPECT_EQ(resp.request_id, 77);
    EXPECT_EQ(resp.status, StatusCode::Ok);
}

TEST_F(BinaryServerIntegrationTest, DualProtocolAutodetection) {
    // Client 1 connects via TEXT protocol and writes a key
    {
        auto text_sock = connect_tcp("127.0.0.1", port_);
        LineReader reader(4096);
        std::string line;

        ASSERT_TRUE(send_all(text_sock.get(), "SET cross_protocol text_value\n"));
        ASSERT_EQ(reader.next_line(text_sock.get(), line), LineReader::Status::Line);
        EXPECT_EQ(line, "OK");
    }

    // Client 2 connects via BINARY protocol and reads the same key!
    {
        auto bin_sock = connect_tcp("127.0.0.1", port_);
        BinaryFramer framer;
        BinaryResponse resp;
        std::string err;

        BinaryRequest req{Opcode::Get, 555, "cross_protocol", ""};
        ASSERT_TRUE(send_all(bin_sock.get(), encode_request(req)));
        ASSERT_EQ(framer.next_response(bin_sock.get(), resp, err), BinaryFramer::Status::Ok);
        EXPECT_EQ(resp.status, StatusCode::Ok);
        EXPECT_EQ(resp.request_id, 555);
        EXPECT_EQ(resp.payload, "text_value");
    }
}

TEST_F(BinaryServerIntegrationTest, ArbitraryBinaryValuesWithNullBytes) {
    auto sock = connect_tcp("127.0.0.1", port_);
    BinaryFramer framer;
    BinaryResponse resp;
    std::string err;

    const char kRawData[] = "embedded\0null\nand\rbinary\xFF\x00data";
    std::string complex_val(kRawData, sizeof(kRawData) - 1);
    BinaryRequest set_req{Opcode::Set, 999, "complex_key", complex_val};

    ASSERT_TRUE(send_all(sock.get(), encode_request(set_req)));
    ASSERT_EQ(framer.next_response(sock.get(), resp, err), BinaryFramer::Status::Ok);
    EXPECT_EQ(resp.status, StatusCode::Ok);

    BinaryRequest get_req{Opcode::Get, 1000, "complex_key", ""};
    ASSERT_TRUE(send_all(sock.get(), encode_request(get_req)));
    ASSERT_EQ(framer.next_response(sock.get(), resp, err), BinaryFramer::Status::Ok);
    EXPECT_EQ(resp.status, StatusCode::Ok);
    EXPECT_EQ(resp.payload.size(), sizeof(kRawData) - 1);
    EXPECT_EQ(resp.payload, complex_val);
}
