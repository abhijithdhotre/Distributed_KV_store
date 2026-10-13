#pragma once

#include <cstddef>
#include <cstdint>
#include <optional>
#include <span>
#include <string>
#include <vector>

namespace kv {
namespace network {

// Wire constants
inline constexpr std::uint16_t kBinaryMagic = 0x4B56;  // 'K', 'V'
inline constexpr std::uint8_t  kBinaryVersion = 0x01;
inline constexpr std::size_t   kBinaryHeaderSize = 16;
inline constexpr std::size_t   kMaxKeySize = 64 * 1024;              // 64 KiB
inline constexpr std::size_t   kMaxValueSize = 16 * 1024 * 1024;     // 16 MiB

enum class Opcode : std::uint8_t {
    Set = 0x01,
    Get = 0x02,
    Delete = 0x03
};

enum class StatusCode : std::uint8_t {
    Ok = 0x00,
    NotFound = 0x01,
    Error = 0x02,
    ServerBusy = 0x03
};

struct BinaryRequest {
    Opcode opcode = Opcode::Get;
    std::uint32_t request_id = 0;
    std::string key;
    std::string value;
};

struct BinaryResponse {
    StatusCode status = StatusCode::Ok;
    std::uint32_t request_id = 0;
    std::string payload;
};

enum class DecodeResultStatus {
    Ok,
    NeedMoreData,
    BadMagic,
    UnsupportedVersion,
    InvalidOpcode,
    InvalidStatus,
    PayloadTooLarge
};

struct DecodeRequestResult {
    DecodeResultStatus status = DecodeResultStatus::NeedMoreData;
    std::size_t bytes_consumed = 0;
    std::optional<BinaryRequest> request;
    std::string error_message;
};

struct DecodeResponseResult {
    DecodeResultStatus status = DecodeResultStatus::NeedMoreData;
    std::size_t bytes_consumed = 0;
    std::optional<BinaryResponse> response;
    std::string error_message;
};

// Serialization
std::vector<std::uint8_t> encode_request(const BinaryRequest& req);
std::vector<std::uint8_t> encode_response(const BinaryResponse& resp);

// Deserialization from contiguous memory span
DecodeRequestResult decode_request(std::span<const std::uint8_t> buffer);
DecodeResponseResult decode_response(std::span<const std::uint8_t> buffer);

}  // namespace network
}  // namespace kv
