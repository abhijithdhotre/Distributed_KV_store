#include "common/crc32.hpp"

#include <array>
#include <cstddef>

namespace kv {

namespace {

// "Slicing-by-8": kTables[0] is the usual table for one byte at a time, and kTables[k][b] is
// the effect of byte b followed by k zero bytes. Together they process eight bytes per step,
// with the same result. Every SSTable lookup checksums a whole block, so this matters.
using Crc32Tables = std::array<std::array<std::uint32_t, 256>, 8>;

constexpr Crc32Tables make_crc32_tables() noexcept {
    Crc32Tables tables{};
    for (std::uint32_t i = 0; i < 256; ++i) {
        std::uint32_t crc = i;
        for (int bit = 0; bit < 8; ++bit) {
            if (crc & 1U) {
                crc = (crc >> 1U) ^ 0xEDB88320U;
            } else {
                crc >>= 1U;
            }
        }
        tables[0][i] = crc;
    }
    for (std::size_t k = 1; k < tables.size(); ++k) {
        for (std::size_t i = 0; i < 256; ++i) {
            const std::uint32_t previous = tables[k - 1][i];
            tables[k][i] = (previous >> 8U) ^ tables[0][previous & 0xFFU];
        }
    }
    return tables;
}

constexpr Crc32Tables kTables = make_crc32_tables();

}  // namespace

std::uint32_t compute_crc32(std::span<const std::uint8_t> data, std::uint32_t initial) noexcept {
    std::uint32_t crc = ~initial;
    const std::uint8_t* p = data.data();
    std::size_t left = data.size();
    for (; left >= 8; left -= 8, p += 8) {
        crc ^= std::uint32_t{p[0]} | std::uint32_t{p[1]} << 8U | std::uint32_t{p[2]} << 16U |
               std::uint32_t{p[3]} << 24U;
        crc = kTables[7][crc & 0xFFU] ^ kTables[6][(crc >> 8U) & 0xFFU] ^
              kTables[5][(crc >> 16U) & 0xFFU] ^ kTables[4][crc >> 24U] ^ kTables[3][p[4]] ^
              kTables[2][p[5]] ^ kTables[1][p[6]] ^ kTables[0][p[7]];
    }
    for (; left > 0; --left, ++p) {
        crc = (crc >> 8U) ^ kTables[0][(crc ^ *p) & 0xFFU];
    }
    return ~crc;
}

std::uint32_t compute_crc32(std::string_view data, std::uint32_t initial) noexcept {
    const auto* ptr = reinterpret_cast<const std::uint8_t*>(data.data());
    return compute_crc32(std::span<const std::uint8_t>(ptr, data.size()), initial);
}

}  // namespace kv
