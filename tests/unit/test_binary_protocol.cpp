#include <gtest/gtest.h>

#include <cstring>
#include <vector>

#include "network/binary_protocol.hpp"

using namespace kv::network;

TEST(BinaryProtocolTest, EncodeDecodeRequestRoundTrip) {
    BinaryRequest original;
    original.opcode = Opcode::Set;
    original.request_id = 42;
    original.key = "my_user_key";
    original.value = "my_user_value_12345";

    auto bytes = encode_request(original);
    ASSERT_EQ(bytes.size(), kBinaryHeaderSize + original.key.size() + original.value.size());

    auto result = decode_request(bytes);
    ASSERT_EQ(result.status, DecodeResultStatus::Ok);
    ASSERT_EQ(result.bytes_consumed, bytes.size());
    ASSERT_TRUE(result.request.has_value());

    EXPECT_EQ(result.request->opcode, Opcode::Set);
    EXPECT_EQ(result.request->request_id, 42);
    EXPECT_EQ(result.request->key, "my_user_key");
    EXPECT_EQ(result.request->value, "my_user_value_12345");
}

TEST(BinaryProtocolTest, SupportsArbitraryBinaryDataAndNullBytes) {
    // Phase 2 advantage: keys and values can contain embedded null bytes, newlines, binary data
    const char kKeyRaw[] = "key\0with\0nulls";
    const char kValRaw[] = "val\nwith\rnewlines\0and\xFF\xFE";

    BinaryRequest original;
    original.opcode = Opcode::Set;
    original.request_id = 1001;
    original.key = std::string(kKeyRaw, sizeof(kKeyRaw) - 1);
    original.value = std::string(kValRaw, sizeof(kValRaw) - 1);

    auto bytes = encode_request(original);
    auto result = decode_request(bytes);

    ASSERT_EQ(result.status, DecodeResultStatus::Ok);
    ASSERT_TRUE(result.request.has_value());
    EXPECT_EQ(result.request->key.size(), sizeof(kKeyRaw) - 1);
    EXPECT_EQ(result.request->key, original.key);
    EXPECT_EQ(result.request->value.size(), sizeof(kValRaw) - 1);
    EXPECT_EQ(result.request->value, original.value);
}

TEST(BinaryProtocolTest, SupportsEmptyValueForSet) {
    BinaryRequest original;
    original.opcode = Opcode::Set;
    original.request_id = 7;
    original.key = "empty_val_key";
    original.value = "";

    auto bytes = encode_request(original);
    auto result = decode_request(bytes);

    ASSERT_EQ(result.status, DecodeResultStatus::Ok);
    ASSERT_TRUE(result.request.has_value());
    EXPECT_EQ(result.request->key, "empty_val_key");
    EXPECT_EQ(result.request->value, "");
}

TEST(BinaryProtocolTest, EncodeDecodeResponseRoundTrip) {
    // OK with value
    BinaryResponse r1;
    r1.status = StatusCode::Ok;
    r1.request_id = 99;
    r1.payload = "retrieved_val";

    auto b1 = encode_response(r1);
    auto res1 = decode_response(b1);
    ASSERT_EQ(res1.status, DecodeResultStatus::Ok);
    ASSERT_TRUE(res1.response.has_value());
    EXPECT_EQ(res1.response->status, StatusCode::Ok);
    EXPECT_EQ(res1.response->request_id, 99);
    EXPECT_EQ(res1.response->payload, "retrieved_val");

    // NotFound
    BinaryResponse r2;
    r2.status = StatusCode::NotFound;
    r2.request_id = 100;

    auto b2 = encode_response(r2);
    auto res2 = decode_response(b2);
    ASSERT_EQ(res2.status, DecodeResultStatus::Ok);
    ASSERT_TRUE(res2.response.has_value());
    EXPECT_EQ(res2.response->status, StatusCode::NotFound);
    EXPECT_TRUE(res2.response->payload.empty());

    // Error
    BinaryResponse r3;
    r3.status = StatusCode::Error;
    r3.request_id = 101;
    r3.payload = "disk full";

    auto b3 = encode_response(r3);
    auto res3 = decode_response(b3);
    ASSERT_EQ(res3.status, DecodeResultStatus::Ok);
    ASSERT_TRUE(res3.response.has_value());
    EXPECT_EQ(res3.response->status, StatusCode::Error);
    EXPECT_EQ(res3.response->payload, "disk full");
}

TEST(BinaryProtocolTest, DecodeErrorsAndValidation) {
    // Incomplete header (< 16 bytes)
    std::vector<std::uint8_t> short_buf = {0x4B, 0x56, 0x01, 0x01};
    EXPECT_EQ(decode_request(short_buf).status, DecodeResultStatus::NeedMoreData);

    // Bad magic
    std::vector<std::uint8_t> bad_magic(16, 0);
    bad_magic[0] = 0x12;
    bad_magic[1] = 0x34;
    bad_magic[2] = 0x01;
    bad_magic[3] = 0x01;
    EXPECT_EQ(decode_request(bad_magic).status, DecodeResultStatus::BadMagic);

    // Unsupported version
    std::vector<std::uint8_t> bad_version(16, 0);
    bad_version[0] = 0x4B;
    bad_version[1] = 0x56;
    bad_version[2] = 0x99;  // Version 99
    bad_version[3] = 0x01;
    EXPECT_EQ(decode_request(bad_version).status, DecodeResultStatus::UnsupportedVersion);

    // Invalid opcode
    std::vector<std::uint8_t> bad_opcode(16, 0);
    bad_opcode[0] = 0x4B;
    bad_opcode[1] = 0x56;
    bad_opcode[2] = 0x01;
    bad_opcode[3] = 0x77;  // Invalid
    EXPECT_EQ(decode_request(bad_opcode).status, DecodeResultStatus::InvalidOpcode);
}
