// Kills processes with SIGKILL while they write, flush and compact, then checks what a restart
// finds.
//
// Limit of these tests: the kernel survives, and with it everything already handed to write().
// They prove that the order of operations is right, not that every needed fsync() is there.

#include <gtest/gtest.h>

#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <exception>
#include <functional>
#include <map>
#include <optional>
#include <random>
#include <string>
#include <system_error>
#include <thread>
#include <vector>

#include "common/unique_fd.hpp"
#include "network/binary_protocol.hpp"
#include "network/server.hpp"
#include "network/socket_io.hpp"
#include "storage/data_directory.hpp"
#include "storage/storage_engine.hpp"
#include "support/storage_test_utils.hpp"

using namespace kv::network;
using namespace kv::storage;
using kv::test::TempDir;

namespace {

using Value = std::optional<std::string>;

struct Pipe {
    kv::UniqueFd read_end;
    kv::UniqueFd write_end;

    Pipe() {
        std::array<int, 2> fds{};
        if (::pipe(fds.data()) != 0) {
            throw std::system_error(errno, std::generic_category(), "pipe()");
        }
        read_end.reset(fds[0]);
        write_end.reset(fds[1]);
    }
};

template <typename T>
bool send_value(int fd, T value) {
    return ::write(fd, &value, sizeof(value)) == static_cast<ssize_t>(sizeof(value));
}

template <typename T>
bool receive_value(int fd, T& value) {
    return ::read(fd, &value, sizeof(value)) == static_cast<ssize_t>(sizeof(value));
}

// Runs `body` in a child process, which must not return from it normally.
template <typename Body>
pid_t run_in_child(Body body) {
    const pid_t pid = ::fork();
    if (pid == 0) {
        try {
            body();
        } catch (const std::exception& e) {
            const std::string message = std::string("child failed: ") + e.what() + "\n";
            [[maybe_unused]] auto n = ::write(STDERR_FILENO, message.data(), message.size());
        }
        ::_exit(1);
    }
    return pid;
}

void expect_killed(pid_t pid) {
    int status = 0;
    ASSERT_EQ(::waitpid(pid, &status, 0), pid);
    ASSERT_TRUE(WIFSIGNALED(status)) << "the child exited by itself, status " << status;
    ASSERT_EQ(WTERMSIG(status), SIGKILL);
}

// The i-th operation of a fixed sequence over a few keys: a write, or a delete.
struct Operation {
    std::string key;
    Value value;
};

Operation operation(int i) {
    return Operation{"key" + std::to_string(i * 7 % 23),
                     i % 5 == 4 ? std::nullopt : Value("value" + std::to_string(i))};
}

std::map<std::string, std::string> model_after(int operations) {
    std::map<std::string, std::string> model;
    for (int i = 0; i < operations; ++i) {
        const Operation op = operation(i);
        if (op.value) {
            model[op.key] = *op.value;
        } else {
            model.erase(op.key);
        }
    }
    return model;
}

std::map<std::string, std::string> contents_of(const StorageEngine& engine) {
    std::map<std::string, std::string> contents;
    for (int i = 0; i < 23; ++i) {
        const std::string key = "key" + std::to_string(i);
        if (const Value value = engine.get(key)) {
            contents[key] = *value;
        }
    }
    return contents;
}

}  // namespace

namespace {

// Returns a callback that kills the process at `kill_at` the `occurrence`-th time it is reached.
template <typename Step>
std::function<void(Step)> kill_at_step(Step kill_at, int occurrence) {
    return [=, reached = 0](Step step) mutable {
        if (step == kill_at && ++reached == occurrence) {
            ::kill(::getpid(), SIGKILL);
        }
    };
}

// Lets a child process carry out operation(0), operation(1), ... with `options` until its
// callback kills it, then checks that a restart finds all of them and cleans up.
void expect_nothing_lost_when_killed(StorageOptions options) {
    TempDir dir;
    options.data_dir = dir.path();
    options.memtable_bytes = 1500;  // About ten entries.

    Pipe acknowledged;
    const pid_t child = run_in_child([&] {
        StorageEngine engine(options);
        for (int i = 0;; ++i) {
            const Operation op = operation(i);
            if (op.value) {
                engine.set(op.key, *op.value);
            } else {
                engine.del(op.key);
            }
            send_value(acknowledged.write_end.get(), i);
        }
    });
    ASSERT_GT(child, 0);
    acknowledged.write_end.reset();
    int completed = 0;
    for (int i = 0; receive_value(acknowledged.read_end.get(), i);) {
        completed = i + 1;
    }
    expect_killed(child);
    ASSERT_GT(completed, 0);

    options.on_flush_step = {};
    options.on_compaction_step = {};
    std::map<std::string, std::string> contents;
    {
        // The operation in progress may or may not have reached the WAL.
        StorageEngine recovered(options);
        contents = contents_of(recovered);
        EXPECT_TRUE(contents == model_after(completed) || contents == model_after(completed + 1))
            << "after " << completed << " operations";
        EXPECT_EQ(recovered.size(), contents.size());
        recovered.flush();
        EXPECT_EQ(contents_of(recovered), contents);
        recovered.compact();
        EXPECT_EQ(contents_of(recovered), contents);
        EXPECT_EQ(recovered.size(), contents.size());
    }
    // Whatever the crash left behind is gone: only what the manifest lists is still there.
    const DataFiles files = list_data_files(dir.path());
    EXPECT_EQ(files.sstables, load_manifest(dir.path()).value().sstables);
    EXPECT_LE(files.sstables.size(), 1U);
    EXPECT_EQ(files.wals.size(), 1U);
    EXPECT_EQ(contents_of(StorageEngine(options)), contents);
}

}  // namespace

TEST(FlushCrashTest, NothingIsLostWhenKilledAtAnyStepOfAFlush) {
    for (const FlushStep kill_at : {FlushStep::Started, FlushStep::TableWritten,
                                    FlushStep::ManifestCommitted, FlushStep::WalDeleted}) {
        for (const int occurrence : {1, 2, 5}) {
            SCOPED_TRACE("step " + std::to_string(static_cast<int>(kill_at)) + " of flush " +
                         std::to_string(occurrence));
            StorageOptions options;
            options.on_flush_step = kill_at_step(kill_at, occurrence);
            expect_nothing_lost_when_killed(options);
        }
    }
}

TEST(FlushCrashTest, NothingIsLostWhenKilledAtAnyStepOfACompaction) {
    for (const CompactionStep kill_at :
         {CompactionStep::Started, CompactionStep::TableWritten, CompactionStep::ManifestCommitted,
          CompactionStep::InputsDeleted}) {
        for (const int occurrence : {1, 2, 5}) {
            SCOPED_TRACE("step " + std::to_string(static_cast<int>(kill_at)) + " of compaction " +
                         std::to_string(occurrence));
            StorageOptions options;
            options.on_compaction_step = kill_at_step(kill_at, occurrence);
            expect_nothing_lost_when_killed(options);
        }
    }
}

TEST(FlushCrashTest, ServerKilledUnderLoadKeepsEveryAcknowledgedWrite) {
    constexpr int kRounds = 10;
    constexpr int kClients = 8;
    constexpr int kKeysPerClient = 30;

    struct Client {
        std::map<std::string, Value> state;  // What the server confirmed; std::nullopt = deleted.
        std::string unanswered_key;
        Value unanswered_value;
        int operations = 0;
    };
    std::vector<Client> clients(kClients);

    TempDir dir;
    ServerConfig config;
    config.port = 0;
    config.storage.data_dir = dir.path();
    config.storage.memtable_bytes = 1000;  // Tiny, so that flushes and compactions never stop.

    std::mt19937 rng(20261226);
    std::uint64_t highest_sstable = 0;
    for (int round = 0; round < kRounds; ++round) {
        SCOPED_TRACE("round " + std::to_string(round));
        Pipe port_pipe;
        const pid_t child = run_in_child([&] {
            Server server(config);
            server.start();
            send_value(port_pipe.write_end.get(), server.port());
            while (true) {
                ::pause();
            }
        });
        ASSERT_GT(child, 0);
        port_pipe.write_end.reset();
        std::uint16_t port = 0;
        ASSERT_TRUE(receive_value(port_pipe.read_end.get(), port)) << "the server did not start";

        std::vector<std::thread> threads;
        for (int c = 0; c < kClients; ++c) {
            threads.emplace_back([&, c] {
                Client& client = clients[static_cast<std::size_t>(c)];
                client.unanswered_key.clear();
                const auto socket = connect_tcp("127.0.0.1", port);
                BinaryFramer framer;
                while (true) {
                    const int n = client.operations++;
                    const std::string key =
                        "c" + std::to_string(c) + "_" + std::to_string(n % kKeysPerClient);
                    const Value value = n % 7 == 6 ? std::nullopt : Value(std::to_string(n));

                    client.unanswered_key = key;
                    client.unanswered_value = value;
                    const BinaryRequest request{value ? Opcode::Set : Opcode::Delete,
                                                static_cast<std::uint32_t>(n), key,
                                                value.value_or("")};
                    BinaryResponse response;
                    std::string error;
                    if (!send_all(socket.get(), encode_request(request)) ||
                        framer.next_response(socket.get(), response, error) !=
                            BinaryFramer::Status::Ok) {
                        return;  // The server is gone.
                    }
                    EXPECT_NE(response.status, StatusCode::Error);
                    client.state[key] = value;
                    client.unanswered_key.clear();
                }
            });
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(30 + rng() % 200));
        ::kill(child, SIGKILL);
        for (std::thread& thread : threads) {
            thread.join();
        }
        expect_killed(child);

        StorageEngine recovered(config.storage);
        std::size_t live = 0;
        for (Client& client : clients) {
            if (!client.unanswered_key.empty()) {
                // Carried out completely or not at all. Either way, it is settled from now on.
                const Value actual = recovered.get(client.unanswered_key);
                Value& expected = client.state[client.unanswered_key];
                ASSERT_TRUE(actual == expected || actual == client.unanswered_value)
                    << client.unanswered_key;
                expected = actual;
            }
            for (const auto& [key, expected] : client.state) {
                ASSERT_EQ(recovered.get(key), expected) << key;
                live += expected.has_value();
            }
        }
        EXPECT_EQ(recovered.size(), live);
        EXPECT_LT(recovered.sstable_count(), 15U) << "compactions did not keep up";
        for (std::uint64_t number : list_data_files(dir.path()).sstables) {
            highest_sstable = std::max(highest_sstable, number);
        }
    }
    EXPECT_GT(highest_sstable, 20U) << "the test hardly flushed anything";
}
