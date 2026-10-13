#include "network/binary_protocol.hpp"

#include <arpa/inet.h>
#include <cstring>

namespace kv {
namespace network {

namespace {

inline void write_u16_be(std::uint8_t* dst, std::uint16_t val) {
    std::uint16_t be = htons(val);
    std::memcpy(dst, &be, sizeof(be));
}

inline void write_u32_be(std::uint8_t* dst, std::uint32_t val) {
    std::uint32_t be = htonl(val);
    std::memcpy(dst, &be, sizeof(be));
}

inline std::uint16_t read_u16_be(const std::uint8_t* src) {
    std::uint16_t be;
    std::memcpy(&be, src, sizeof(be));
    return ntohs(be);
}

inline std::uint32_t read_u32_be(const std::uint8_t* src) {
    std::uint32_t be;
    std::memcpy(&be, src, sizeof(be));
    return ntohl(be);
}

}  // namespace

std::vector<std::uint8_t> encode_request(const BinaryRequest& req) {
    std::size_t total_size = kBinaryHeaderSize + req.key.size() + req.value.size();
    std::vector<std::uint8_t> out(total_size);

    std::uint8_t* ptr = out.data();
    write_u16_be(ptr + 0, kBinaryMagic);
    ptr[2] = kBinaryVersion;
    ptr[3] = static_cast<std::uint8_t>(req.opcode);
    write_u32_be(ptr + 4, req.request_id);
    write_u32_be(ptr + 8, static_cast<std::uint32_t>(req.key.size()));
    write_u32_be(ptr + 12, static_cast<std::uint32_t>(req.value.size()));

    if (!req.key.empty()) {
        std::memcpy(ptr + kBinaryHeaderSize, req.key.data(), req.key.size());
    }
    if (!req.value.empty()) {
        std::memcpy(ptr + kBinaryHeaderSize + req.key.size(), req.value.data(), req.value.size());
    }

    return out;
}

std::vector<std::uint8_t> encode_response(const BinaryResponse& resp) {
    std::size_t total_size = kBinaryHeaderSize + resp.payload.size();
    std::vector<std::uint8_t> out(total_size);

    std::uint8_t* ptr = out.data();
    write_u16_be(ptr + 0, kBinaryMagic);
    ptr[2] = kBinaryVersion;
    ptr[3] = static_cast<std::uint8_t>(resp.status);
    write_u32_be(ptr + 4, resp.request_id);
    write_u32_be(ptr + 8, 0);  // Reserved
    write_u32_be(ptr + 12, static_cast<std::uint32_t>(resp.payload.size()));

    if (!resp.payload.empty()) {
        std::memcpy(ptr + kBinaryHeaderSize, resp.payload.data(), resp.payload.size());
    }

    return out;
}

DecodeRequestResult decode_request(std::span<const std::uint8_t> buffer) {
    DecodeRequestResult result;

    if (buffer.size() < kBinaryHeaderSize) {
        result.status = DecodeResultStatus::NeedMoreData;
        return result;
    }

    const std::uint8_t* ptr = buffer.data();
    std::uint16_t magic = read_u16_be(ptr + 0);
    if (magic != kBinaryMagic) {
        result.status = DecodeResultStatus::BadMagic;
        result.error_message = "Invalid magic bytes";
        return result;
    }

    std::uint8_t version = ptr[2];
    if (version != kBinaryVersion) {
        result.status = DecodeResultStatus::UnsupportedVersion;
        result.error_message = "Unsupported protocol version";
        return result;
    }

    std::uint8_t opcode_raw = ptr[3];
    if (opcode_raw != static_cast<std::uint8_t>(Opcode::Set) &&
        opcode_raw != static_cast<std::uint8_t>(Opcode::Get) &&
        opcode_raw != static_cast<std::uint8_t>(Opcode::Delete)) {
        result.status = DecodeResultStatus::InvalidOpcode;
        result.error_message = "Invalid opcode";
        return result;
    }

    std::uint32_t request_id = read_u32_be(ptr + 4);
    std::uint32_t key_len = read_u32_be(ptr + 8);
    std::uint32_t val_len = read_u32_be(ptr + 12);

    if (key_len > kMaxKeySize || val_len > kMaxValueSize) {
        result.status = DecodeResultStatus::PayloadTooLarge;
        result.error_message = "Payload exceeds maximum allowed size";
        return result;
    }

    std::size_t total_expected = kBinaryHeaderSize + key_len + val_len;
    if (buffer.size() < total_expected) {
        result.status = DecodeResultStatus::NeedMoreData;
        return result;
    }

    BinaryRequest req;
    req.opcode = static_cast<Opcode>(opcode_raw);
    req.request_id = request_id;

    if (key_len > 0) {
        req.key.assign(reinterpret_cast<const char*>(ptr + kBinaryHeaderSize), key_len);
    }
    if (val_len > 0) {
        req.value.assign(reinterpret_cast<const char*>(ptr + kBinaryHeaderSize + key_len), val_len);
    }

    result.status = DecodeResultStatus::Ok;
    result.bytes_consumed = total_expected;
    result.request = std::move(req);
    return result;
}

DecodeResponseResult decode_response(std::span<const std::uint8_t> buffer) {
    DecodeResponseResult result;

    if (buffer.size() < kBinaryHeaderSize) {
        result.status = DecodeResultStatus::NeedMoreData;
        return result;
    }

    const std::uint8_t* ptr = buffer.data();
    std::uint16_t magic = read_u16_be(ptr + 0);
    if (magic != kBinaryMagic) {
        result.status = DecodeResultStatus::BadMagic;
        result.error_message = "Invalid magic bytes";
        return result;
    }

    std::uint8_t version = ptr[2];
    if (version != kBinaryVersion) {
        result.status = DecodeResultStatus::UnsupportedVersion;
        result.error_message = "Unsupported protocol version";
        return result;
    }

    std::uint8_t status_raw = ptr[3];
    if (status_raw != static_cast<std::uint8_t>(StatusCode::Ok) &&
        status_raw != static_cast<std::uint8_t>(StatusCode::NotFound) &&
        status_raw != static_cast<std::uint8_t>(StatusCode::Error) &&
        status_raw != static_cast<std::uint8_t>(StatusCode::ServerBusy)) {
        result.status = DecodeResultStatus::InvalidStatus;
        result.error_message = "Invalid status code";
        return result;
    }

    std::uint32_t request_id = read_u32_be(ptr + 4);
    std::uint32_t payload_len = read_u32_be(ptr + 12);

    if (payload_len > kMaxValueSize) {
        result.status = DecodeResultStatus::PayloadTooLarge;
        result.error_message = "Response payload exceeds maximum allowed size";
        return result;
    }

    std::size_t total_expected = kBinaryHeaderSize + payload_len;
    if (buffer.size() < total_expected) {
        result.status = DecodeResultStatus::NeedMoreData;
        return result;
    }

    BinaryResponse resp;
    resp.status = static_cast<StatusCode>(status_raw);
    resp.request_id = request_id;

    if (payload_len > 0) {
        resp.payload.assign(reinterpret_cast<const char*>(ptr + kBinaryHeaderSize), payload_len);
    }

    result.status = DecodeResultStatus::Ok;
    result.bytes_consumed = total_expected;
    result.response = std::move(resp);
    return result;
}

}  // namespace network
}  // namespace kv
