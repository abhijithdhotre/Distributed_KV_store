#include "common/crc32.hpp"

#include <array>

namespace kv {

namespace {

constexpr std::array<std::uint32_t, 256> make_crc32_table() noexcept {
    std::array<std::uint32_t, 256> table{};
    for (std::uint32_t i = 0; i < 256; ++i) {
        std::uint32_t crc = i;
        for (int bit = 0; bit < 8; ++bit) {
            if (crc & 1U) {
                crc = (crc >> 1U) ^ 0xEDB88320U;
            } else {
                crc >>= 1U;
            }
        }
        table[i] = crc;
    }
    return table;
}

constexpr auto kCrc32Table = make_crc32_table();

}  // namespace

std::uint32_t compute_crc32(std::span<const std::uint8_t> data, std::uint32_t initial) noexcept {
    std::uint32_t crc = ~initial;
    for (std::uint8_t byte : data) {
        std::uint8_t lookup_idx = static_cast<std::uint8_t>((crc ^ byte) & 0xFFU);
        crc = (crc >> 8U) ^ kCrc32Table[lookup_idx];
    }
    return ~crc;
}

std::uint32_t compute_crc32(std::string_view data, std::uint32_t initial) noexcept {
    const auto* ptr = reinterpret_cast<const std::uint8_t*>(data.data());
    return compute_crc32(std::span<const std::uint8_t>(ptr, data.size()), initial);
}

}  // namespace kv
