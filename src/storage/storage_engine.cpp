#include "storage/storage_engine.hpp"

namespace kv {
namespace storage {

void StorageEngine::set(const std::string& key, const std::string& value) {
    std::lock_guard<std::mutex> lock(mutex_);
    store_.insert_or_assign(key, value);
}

std::optional<std::string> StorageEngine::get(const std::string& key) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = store_.find(key);
    if (it == store_.end()) {
        return std::nullopt;
    }
    return it->second;
}

bool StorageEngine::del(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);
    return store_.erase(key) > 0;
}

std::size_t StorageEngine::size() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return store_.size();
}

}  // namespace storage
}  // namespace kv
