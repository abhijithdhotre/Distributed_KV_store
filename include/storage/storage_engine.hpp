#pragma once

#include <cstddef>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>

namespace kv {
namespace storage {

// Thread-safe in-memory key-value store.
// All public methods may be called concurrently from any thread.
class StorageEngine {
public:
    StorageEngine() = default;
    ~StorageEngine() = default;

    StorageEngine(const StorageEngine&) = delete;
    StorageEngine& operator=(const StorageEngine&) = delete;
    StorageEngine(StorageEngine&&) = delete;
    StorageEngine& operator=(StorageEngine&&) = delete;

    // Inserts or overwrites the value for `key`.
    void set(const std::string& key, const std::string& value);

    // Returns a copy of the value for `key`, or std::nullopt if absent.
    std::optional<std::string> get(const std::string& key) const;

    // Removes `key`. Returns true if the key existed.
    bool del(const std::string& key);

    // Number of stored keys.
    std::size_t size() const;

private:
    mutable std::mutex mutex_;
    std::unordered_map<std::string, std::string> store_;
};

}  // namespace storage
}  // namespace kv
