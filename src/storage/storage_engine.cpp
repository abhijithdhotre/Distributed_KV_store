#include "storage/storage_engine.hpp"

namespace kv {
namespace storage {

StorageEngine::StorageEngine(const std::filesystem::path& wal_path, SyncPolicy policy) {
    if (!wal_path.empty()) {
        wal_ = std::make_unique<Wal>(wal_path, policy);
        wal_->replay([this](const WalRecord& rec) {
            switch (rec.type) {
                case WalRecordType::Set:
                    store_.insert_or_assign(rec.key, rec.value);
                    break;
                case WalRecordType::Delete:
                    store_.erase(rec.key);
                    break;
            }
        });
    }
}

void StorageEngine::set(const std::string& key, const std::string& value) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (wal_) {
        wal_->append_set(key, value);
    }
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
    auto it = store_.find(key);
    if (it == store_.end()) {
        return false;
    }
    if (wal_) {
        wal_->append_delete(key);
    }
    store_.erase(it);
    return true;
}

void StorageEngine::sync() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (wal_) {
        wal_->sync();
    }
}

std::size_t StorageEngine::size() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return store_.size();
}

}  // namespace storage
}  // namespace kv
