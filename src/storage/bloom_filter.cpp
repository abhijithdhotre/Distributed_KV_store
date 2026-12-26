#include "storage/bloom_filter.hpp"

#include <algorithm>
#include <stdexcept>
#include <utility>

namespace kv {
namespace storage {

namespace {

// The position of the i-th probe. Deriving all probes from two halves of one hash
// ("double hashing") is as accurate as computing kProbes independent hashes.
std::uint64_t probe_bit(std::uint64_t key_hash, int i, std::uint64_t bit_count) noexcept {
    const std::uint64_t start = key_hash & 0xFFFFFFFFU;
    const std::uint64_t step = (key_hash >> 32U) | 1U;  // Odd, so never zero.
    return (start + static_cast<std::uint64_t>(i) * step) % bit_count;
}

}  // namespace

std::uint64_t BloomFilter::hash(std::string_view key) noexcept {
    // 64-bit FNV-1a...
    std::uint64_t h = 0xCBF29CE484222325ULL;
    for (char c : key) {
        h ^= static_cast<std::uint8_t>(c);
        h *= 0x100000001B3ULL;
    }
    // ...followed by MurmurHash3's finalizer: FNV-1a alone mixes the last bytes of a key
    // poorly into the high bits, which probe_bit() relies on.
    h ^= h >> 33U;
    h *= 0xFF51AFD7ED558CCDULL;
    h ^= h >> 33U;
    h *= 0xC4CEB9FE1A85EC53ULL;
    h ^= h >> 33U;
    return h;
}

BloomFilter BloomFilter::build(std::span<const std::uint64_t> key_hashes) {
    // A very small filter would have a high false-positive rate, hence the minimum of 64 bits.
    const std::size_t bytes = std::max<std::size_t>((key_hashes.size() * kBitsPerKey + 7) / 8, 8);
    std::vector<std::uint8_t> bits(bytes);
    for (std::uint64_t key_hash : key_hashes) {
        for (int i = 0; i < kProbes; ++i) {
            const std::uint64_t bit = probe_bit(key_hash, i, bytes * 8);
            bits[bit / 8] |= static_cast<std::uint8_t>(1U << (bit % 8));
        }
    }
    return BloomFilter(std::move(bits));
}

BloomFilter::BloomFilter(std::vector<std::uint8_t> bits) : bits_(std::move(bits)) {
    if (bits_.empty()) {
        throw std::invalid_argument("Bloom filter must not be empty");
    }
}

bool BloomFilter::may_contain(std::uint64_t key_hash) const noexcept {
    for (int i = 0; i < kProbes; ++i) {
        const std::uint64_t bit = probe_bit(key_hash, i, bits_.size() * 8);
        if ((bits_[bit / 8] & (1U << (bit % 8))) == 0) {
            return false;
        }
    }
    return true;
}

}  // namespace storage
}  // namespace kv
