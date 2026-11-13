#include <gtest/gtest.h>

#include <fcntl.h>
#include <unistd.h>

#include <filesystem>
#include <memory>
#include <string>

#include "network/binary_protocol.hpp"
#include "network/server.hpp"
#include "network/socket_io.hpp"

using namespace kv::network;
using namespace kv::storage;

namespace {

class CrashRecoveryTest : public ::testing::Test {
protected:
    void SetUp() override {
        auto base = std::filesystem::temp_directory_path();
        dir_ = base / ("kv_crash_test_" + std::to_string(::getpid()) + "_" +
                       std::to_string(counter_++));
        std::filesystem::create_directories(dir_);
        wal_path_ = (dir_ / "server.wal").string();
    }

    void TearDown() override {
        std::error_code ec;
        std::filesystem::remove_all(dir_, ec);
    }

    ServerConfig make_config() const {
        ServerConfig cfg;
        cfg.host = "127.0.0.1";
        cfg.port = 0;
        cfg.wal_path = wal_path_;
        cfg.wal_sync_policy = SyncPolicy::EveryWrite;
        return cfg;
    }

    std::filesystem::path dir_;
    std::string wal_path_;
    static inline int counter_ = 0;
};

}  // namespace

TEST_F(CrashRecoveryTest, PersistsAndRecoversStateAcrossServerRestarts) {
    // 1. Start server instance #1 and populate keys
    {
        Server server1(make_config());
        server1.start();

        auto sock = connect_tcp("127.0.0.1", server1.port());
        LineReader reader(4096);
        std::string resp;

        ASSERT_TRUE(send_all(sock.get(), "SET A 10\nSET B 20\nSET C 30\nDELETE B\nSET A 99\n"));
        for (int i = 0; i < 5; ++i) {
            ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
            EXPECT_EQ(resp, "OK");
        }

        server1.stop();
    }

    // 2. Start server instance #2 on the same WAL file and verify state via Text & Binary protocols
    {
        Server server2(make_config());
        server2.start();

        // Verify via Text protocol
        {
            auto sock = connect_tcp("127.0.0.1", server2.port());
            LineReader reader(4096);
            std::string resp;

            ASSERT_TRUE(send_all(sock.get(), "GET A\n"));
            ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
            EXPECT_EQ(resp, "99");

            ASSERT_TRUE(send_all(sock.get(), "GET B\n"));
            ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
            EXPECT_EQ(resp, "NOT_FOUND");

            ASSERT_TRUE(send_all(sock.get(), "GET C\n"));
            ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
            EXPECT_EQ(resp, "30");
        }

        // Verify via Binary protocol
        {
            auto sock = connect_tcp("127.0.0.1", server2.port());
            BinaryFramer framer;
            BinaryResponse bin_resp;
            std::string err;

            BinaryRequest get_a{Opcode::Get, 42, "A", ""};
            ASSERT_TRUE(send_all(sock.get(), encode_request(get_a)));
            ASSERT_EQ(framer.next_response(sock.get(), bin_resp, err), BinaryFramer::Status::Ok);
            EXPECT_EQ(bin_resp.status, StatusCode::Ok);
            EXPECT_EQ(bin_resp.request_id, 42U);
            EXPECT_EQ(bin_resp.payload, "99");
        }

        server2.stop();
    }
}

TEST_F(CrashRecoveryTest, EmptyValuesAndDeletesSurviveRestart) {
    // Sends one binary request and returns the server's response.
    auto request = [](int fd, BinaryFramer& framer, Opcode opcode, std::uint32_t id,
                      std::string key, std::string value = "") {
        EXPECT_TRUE(send_all(fd, encode_request(BinaryRequest{opcode, id, std::move(key),
                                                              std::move(value)})));
        BinaryResponse resp;
        std::string err;
        EXPECT_EQ(framer.next_response(fd, resp, err), BinaryFramer::Status::Ok) << err;
        return resp;
    };

    // 1. An empty value (a real value, not a delete), a deleted key, and a key that is
    //    deleted and then set again.
    {
        Server server1(make_config());
        server1.start();
        auto sock = connect_tcp("127.0.0.1", server1.port());
        BinaryFramer framer;

        EXPECT_EQ(request(sock.get(), framer, Opcode::Set, 1, "empty", "").status, StatusCode::Ok);
        EXPECT_EQ(request(sock.get(), framer, Opcode::Set, 2, "gone", "v").status, StatusCode::Ok);
        EXPECT_EQ(request(sock.get(), framer, Opcode::Delete, 3, "gone").status, StatusCode::Ok);
        EXPECT_EQ(request(sock.get(), framer, Opcode::Set, 4, "back", "v1").status, StatusCode::Ok);
        EXPECT_EQ(request(sock.get(), framer, Opcode::Delete, 5, "back").status, StatusCode::Ok);
        EXPECT_EQ(request(sock.get(), framer, Opcode::Set, 6, "back", "v2").status, StatusCode::Ok);

        server1.stop();
    }

    // 2. After replaying the WAL into the MemTable, each key must be in the same state.
    {
        Server server2(make_config());
        server2.start();
        auto sock = connect_tcp("127.0.0.1", server2.port());
        BinaryFramer framer;

        BinaryResponse empty = request(sock.get(), framer, Opcode::Get, 7, "empty");
        EXPECT_EQ(empty.status, StatusCode::Ok);
        EXPECT_EQ(empty.payload, "");

        EXPECT_EQ(request(sock.get(), framer, Opcode::Get, 8, "gone").status, StatusCode::NotFound);
        EXPECT_EQ(request(sock.get(), framer, Opcode::Delete, 9, "gone").status,
                  StatusCode::NotFound);

        BinaryResponse back = request(sock.get(), framer, Opcode::Get, 10, "back");
        EXPECT_EQ(back.status, StatusCode::Ok);
        EXPECT_EQ(back.payload, "v2");

        server2.stop();
    }
}

TEST_F(CrashRecoveryTest, RecoversFromTornWriteAndContinuesServing) {
    // 1. Write initial data cleanly
    {
        Server server1(make_config());
        server1.start();

        auto sock = connect_tcp("127.0.0.1", server1.port());
        LineReader reader(4096);
        std::string resp;

        ASSERT_TRUE(send_all(sock.get(), "SET k1 v1\nSET k2 v2\n"));
        ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
        EXPECT_EQ(resp, "OK");
        ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
        EXPECT_EQ(resp, "OK");

        server1.stop();
    }

    // 2. Append corrupted/incomplete bytes to the end of the WAL file (simulating mid-write power loss)
    {
        int fd = ::open(wal_path_.c_str(), O_WRONLY | O_APPEND);
        ASSERT_GE(fd, 0);
        const char torn_bytes[] = "\x12\x34\x56\x78\x01\x00\x00\x00\x10\x00\x00\x00\x10half_key";
        ASSERT_GT(::write(fd, torn_bytes, sizeof(torn_bytes) - 1), 0);
        ::close(fd);
    }

    // 3. Restart server: must heal the WAL tail, recover k1 & k2, and accept new writes (k3)
    {
        Server server2(make_config());
        server2.start();

        auto sock = connect_tcp("127.0.0.1", server2.port());
        LineReader reader(4096);
        std::string resp;

        ASSERT_TRUE(send_all(sock.get(), "GET k1\nGET k2\nSET k3 v3\n"));
        ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
        EXPECT_EQ(resp, "v1");
        ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
        EXPECT_EQ(resp, "v2");
        ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
        EXPECT_EQ(resp, "OK");

        server2.stop();
    }

    // 4. Restart a third time to verify k3 persisted cleanly after the healed WAL
    {
        Server server3(make_config());
        server3.start();

        auto sock = connect_tcp("127.0.0.1", server3.port());
        LineReader reader(4096);
        std::string resp;

        ASSERT_TRUE(send_all(sock.get(), "GET k3\n"));
        ASSERT_EQ(reader.next_line(sock.get(), resp), LineReader::Status::Line);
        EXPECT_EQ(resp, "v3");

        server3.stop();
    }
}
