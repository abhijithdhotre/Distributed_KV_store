#include <gtest/gtest.h>

#include "common/command.hpp"
#include "server/request_handler.hpp"
#include "storage/storage_engine.hpp"

using namespace kv;
using namespace kv::server;
using namespace kv::storage;

TEST(RequestHandlerTest, HandlesCommandsCorrectly) {
    StorageEngine engine;
    RequestHandler handler(engine);

    // Initial GET missing
    Response r1 = handler.execute(Command{CommandType::Get, "keyA", ""});
    EXPECT_EQ(r1.status, ResponseStatus::NotFound);

    // SET keyA
    Response r2 = handler.execute(Command{CommandType::Set, "keyA", "valA"});
    EXPECT_EQ(r2.status, ResponseStatus::Ok);
    EXPECT_TRUE(r2.payload.empty());

    // GET keyA
    Response r3 = handler.execute(Command{CommandType::Get, "keyA", ""});
    EXPECT_EQ(r3.status, ResponseStatus::Ok);
    EXPECT_EQ(r3.payload, "valA");

    // DELETE keyA
    Response r4 = handler.execute(Command{CommandType::Delete, "keyA", ""});
    EXPECT_EQ(r4.status, ResponseStatus::Ok);

    // DELETE keyA again
    Response r5 = handler.execute(Command{CommandType::Delete, "keyA", ""});
    EXPECT_EQ(r5.status, ResponseStatus::NotFound);
}
