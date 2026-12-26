#pragma once

#include <cstdint>

namespace kv {

// Big-endian (network byte order) encoding, shared by the wire protocol and the on-disk formats.
// The pointers need no particular alignment.

inline void write_u16_be(std::uint8_t* dst, std::uint16_t val) noexcept {
    dst[0] = static_cast<std::uint8_t>(val >> 8);
    dst[1] = static_cast<std::uint8_t>(val);
}

inline void write_u32_be(std::uint8_t* dst, std::uint32_t val) noexcept {
    for (int i = 3; i >= 0; --i) {
        dst[i] = static_cast<std::uint8_t>(val);
        val >>= 8;
    }
}

inline void write_u64_be(std::uint8_t* dst, std::uint64_t val) noexcept {
    for (int i = 7; i >= 0; --i) {
        dst[i] = static_cast<std::uint8_t>(val);
        val >>= 8;
    }
}

inline std::uint16_t read_u16_be(const std::uint8_t* src) noexcept {
    return static_cast<std::uint16_t>((src[0] << 8) | src[1]);
}

inline std::uint32_t read_u32_be(const std::uint8_t* src) noexcept {
    std::uint32_t val = 0;
    for (int i = 0; i < 4; ++i) {
        val = (val << 8) | src[i];
    }
    return val;
}

inline std::uint64_t read_u64_be(const std::uint8_t* src) noexcept {
    std::uint64_t val = 0;
    for (int i = 0; i < 8; ++i) {
        val = (val << 8) | src[i];
    }
    return val;
}

}  // namespace kv
