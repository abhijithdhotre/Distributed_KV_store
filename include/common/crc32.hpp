#pragma once

#include <cstdint>
#include <span>
#include <string_view>

namespace kv {

// Computes the IEEE 802.3 CRC32 checksum over `data`.
// Pass a previous CRC as `initial` to compute a running checksum across chunks.
std::uint32_t compute_crc32(std::span<const std::uint8_t> data, std::uint32_t initial = 0) noexcept;
std::uint32_t compute_crc32(std::string_view data, std::uint32_t initial = 0) noexcept;

}  // namespace kv
