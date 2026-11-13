#include "storage/storage_engine.hpp"

#include <utility>

namespace kv {
namespace storage {

namespace {

// Applies the MemTable change for a record the WAL already holds. This step must not fail:
// the client would be told the write failed, yet the record would come back on the next
// restart. Its only possible failure is std::bad_alloc, which `noexcept` turns into
// std::terminate(); the restart then replays the WAL, so memory and disk agree again.
template <typename Mutation>
void apply_logged(Mutation&& mutation) noexcept {
    mutation();
}

}  // namespace

StorageEngine::StorageEngine(const std::filesystem::path& wal_path, SyncPolicy policy) {
    if (!wal_path.empty()) {
        wal_ = std::make_unique<Wal>(wal_path, policy);
        wal_->replay([this](const WalRecord& rec) {
            switch (rec.type) {
                case WalRecordType::Set:
                    memtable_.put(rec.key, rec.value);
                    break;
                case WalRecordType::Delete:
                    memtable_.remove(rec.key);
                    break;
            }
        });
    }
}

void StorageEngine::set(const std::string& key, const std::string& value) {
    // Copy before writing the WAL: if this allocation fails, nothing has changed yet.
    std::string key_copy = key;
    std::string value_copy = value;

    std::lock_guard<std::mutex> lock(mutex_);
    if (!wal_) {
        memtable_.put(std::move(key_copy), std::move(value_copy));
        return;
    }
    wal_->append_set(key_copy, value_copy);
    apply_logged([&] { memtable_.put(std::move(key_copy), std::move(value_copy)); });
}

std::optional<std::string> StorageEngine::get(const std::string& key) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::string value;
    if (memtable_.get(key, &value) != MemTable::Lookup::Found) {
        return std::nullopt;
    }
    return value;
}

bool StorageEngine::del(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (memtable_.get(key) != MemTable::Lookup::Found) {
        return false;  // Nothing to delete, so nothing is logged.
    }

    std::string key_copy = key;  // Allocate before writing the WAL.
    if (!wal_) {
        memtable_.remove(std::move(key_copy));
        return true;
    }
    wal_->append_delete(key_copy);
    apply_logged([&] { memtable_.remove(std::move(key_copy)); });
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
    return memtable_.live_count();
}

}  // namespace storage
}  // namespace kv
