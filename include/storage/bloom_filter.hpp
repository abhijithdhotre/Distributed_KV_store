#pragma once

#include <cstddef>
#include <cstdint>
#include <string_view>
#include <vector>

namespace kv {
namespace storage {

// A compact set of keys that answers "definitely not here" or "maybe here".
//
// It never reports a stored key as missing. It wrongly reports about 1% of other keys as
// present. An SSTable keeps one in memory, so most lookups of keys the table does not hold
// cost no disk read.
class BloomFilter {
public:
    static constexpr std::size_t kBitsPerKey = 10;
    static constexpr int kProbes = 7;

    // The hash is part of the on-disk format, so it must never change: that rules out
    // std::hash, which may differ between compilers, versions and even runs.
    static std::uint64_t hash(std::string_view key) noexcept;

    // Creates an empty filter with room for `expected_keys` keys. Adding more still works, but
    // makes wrong "maybe" answers more frequent.
    static BloomFilter with_capacity(std::uint64_t expected_keys);

    // Restores a filter from bytes(). Throws std::invalid_argument if `bits` is empty.
    explicit BloomFilter(std::vector<std::uint8_t> bits);

    void add(std::uint64_t key_hash) noexcept;

    // False: the key is definitely not in the set. True: it probably is.
    bool may_contain(std::uint64_t key_hash) const noexcept;

    const std::vector<std::uint8_t>& bytes() const noexcept { return bits_; }

private:
    std::vector<std::uint8_t> bits_;
};

}  // namespace storage
}  // namespace kv
