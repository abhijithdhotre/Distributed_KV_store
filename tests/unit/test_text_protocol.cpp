#include <gtest/gtest.h>

#include "network/text_protocol.hpp"

using namespace kv;
using namespace kv::network;

TEST(TextProtocolTest, BlankLinesReturnNullopt) {
    EXPECT_FALSE(parse_text_command("").has_value());
    EXPECT_FALSE(parse_text_command("   ").has_value());
    EXPECT_FALSE(parse_text_command("\t\r").has_value());
}

TEST(TextProtocolTest, SetValidCommand) {
    auto res = parse_text_command("SET my_key hello_world");
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(std::holds_alternative<Command>(*res));
    const auto& cmd = std::get<Command>(*res);
    EXPECT_EQ(cmd.type, CommandType::Set);
    EXPECT_EQ(cmd.key, "my_key");
    EXPECT_EQ(cmd.value, "hello_world");
}

TEST(TextProtocolTest, SetValueWithSpacesAndTrailingBlanks) {
    auto res = parse_text_command("  SET   foo   hello world this has spaces   \r");
    ASSERT_TRUE(res.has_value());
    ASSERT_TRUE(std::holds_alternative<Command>(*res));
    const auto& cmd = std::get<Command>(*res);
    EXPECT_EQ(cmd.type, CommandType::Set);
    EXPECT_EQ(cmd.key, "foo");
    EXPECT_EQ(cmd.value, "hello world this has spaces");
}

TEST(TextProtocolTest, CaseInsensitiveVerbs) {
    auto res1 = parse_text_command("sEt key val");
    ASSERT_TRUE(res1.has_value() && std::holds_alternative<Command>(*res1));
    EXPECT_EQ(std::get<Command>(*res1).type, CommandType::Set);

    auto res2 = parse_text_command("gEt key");
    ASSERT_TRUE(res2.has_value() && std::holds_alternative<Command>(*res2));
    EXPECT_EQ(std::get<Command>(*res2).type, CommandType::Get);

    auto res3 = parse_text_command("DeLeTe key");
    ASSERT_TRUE(res3.has_value() && std::holds_alternative<Command>(*res3));
    EXPECT_EQ(std::get<Command>(*res3).type, CommandType::Delete);
}

TEST(TextProtocolTest, CaseSensitiveKeysAndValues) {
    auto res = parse_text_command("SET MyKey MyValue");
    ASSERT_TRUE(res.has_value() && std::holds_alternative<Command>(*res));
    const auto& cmd = std::get<Command>(*res);
    EXPECT_EQ(cmd.key, "MyKey");
    EXPECT_EQ(cmd.value, "MyValue");
}

TEST(TextProtocolTest, SetMissingArguments) {
    auto res1 = parse_text_command("SET");
    ASSERT_TRUE(res1.has_value() && std::holds_alternative<ParseError>(*res1));

    auto res2 = parse_text_command("SET key_only");
    ASSERT_TRUE(res2.has_value() && std::holds_alternative<ParseError>(*res2));
}

TEST(TextProtocolTest, GetSingleKeyValid) {
    auto res = parse_text_command("GET my_key");
    ASSERT_TRUE(res.has_value() && std::holds_alternative<Command>(*res));
    const auto& cmd = std::get<Command>(*res);
    EXPECT_EQ(cmd.type, CommandType::Get);
    EXPECT_EQ(cmd.key, "my_key");
}

TEST(TextProtocolTest, GetMissingOrExtraArguments) {
    auto res1 = parse_text_command("GET");
    ASSERT_TRUE(res1.has_value() && std::holds_alternative<ParseError>(*res1));

    auto res2 = parse_text_command("GET key extra_arg");
    ASSERT_TRUE(res2.has_value() && std::holds_alternative<ParseError>(*res2));
    EXPECT_NE(std::get<ParseError>(*res2).message.find("Too many arguments"), std::string::npos);
}

TEST(TextProtocolTest, DeleteMissingOrExtraArguments) {
    auto res1 = parse_text_command("DELETE");
    ASSERT_TRUE(res1.has_value() && std::holds_alternative<ParseError>(*res1));

    auto res2 = parse_text_command("DELETE key extra_arg");
    ASSERT_TRUE(res2.has_value() && std::holds_alternative<ParseError>(*res2));
    EXPECT_NE(std::get<ParseError>(*res2).message.find("Too many arguments"), std::string::npos);
}

TEST(TextProtocolTest, UnknownCommand) {
    auto res = parse_text_command("FOOBAR key val");
    ASSERT_TRUE(res.has_value() && std::holds_alternative<ParseError>(*res));
    EXPECT_EQ(std::get<ParseError>(*res).message, "Unknown command");
}

TEST(TextProtocolTest, FormatResponses) {
    EXPECT_EQ(format_text_response(Response{ResponseStatus::Ok, ""}), "OK\n");
    EXPECT_EQ(format_text_response(Response{ResponseStatus::Ok, "val123"}), "val123\n");
    EXPECT_EQ(format_text_response(Response{ResponseStatus::NotFound, ""}), "NOT_FOUND\n");
    EXPECT_EQ(format_text_response(Response{ResponseStatus::Error, "something bad"}), "ERROR: something bad\n");
}
