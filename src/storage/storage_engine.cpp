#include "storage/storage_engine.hpp"

#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <iostream>
#include <stdexcept>
#include <system_error>
#include <unordered_set>
#include <utility>

namespace kv {
namespace storage {

namespace {

// The single WAL that versions before SSTables kept in the same default directory.
constexpr const char* kLegacyWalName = "kv.wal";

constexpr std::chrono::milliseconds kMaxCompactionRetryDelay = std::chrono::minutes(1);

// Applies the MemTable change for a record the WAL already holds. This step must not fail:
// the client would be told the write failed, yet the record would come back on the next
// restart. Its only possible failure is std::bad_alloc, which `noexcept` turns into
// std::terminate(); the restart then replays the WAL, so memory and disk agree again.
template <typename Mutation>
void apply_logged(Mutation&& mutation) noexcept {
    mutation();
}

void replay_into(Wal& wal, MemTable& table, InvalidTail tail) {
    wal.replay(
        [&table](const WalRecord& rec) {
            switch (rec.type) {
                case WalRecordType::Set:
                    table.put(rec.key, rec.value);
                    break;
                case WalRecordType::Delete:
                    table.remove(rec.key);
                    break;
            }
        },
        tail);
}

template <typename Step>
void report_step(const std::function<void(Step)>& callback, Step step) {
    if (callback) {
        callback(step);
    }
}

// Logs the outcome of a background task, but only when it changes: a lasting problem is
// reported once, not on every retry.
void log_outcome(const char* task, const std::string& error, std::string& last_error) {
    if (error != last_error) {
        std::cerr << task << (error.empty() ? " succeeded again" : " failed: " + error) << "\n";
        last_error = error;
    }
}

std::string describe(const ReplaceOutcomeUnknown& e) {
    return std::string(e.what()) + "; restart the server to recover";
}

}  // namespace

StorageEngine::StorageEngine(StorageOptions options) : options_(std::move(options)) {
    if (options_.memtable_bytes == 0) {
        throw std::invalid_argument("memtable_bytes must be positive");
    }
    if (!is_persistent()) {
        active_ = std::make_shared<Generation>();
        return;
    }
    recover();
    flush_thread_ = std::thread(&StorageEngine::flush_loop, this);
    try {
        compaction_thread_ = std::thread(&StorageEngine::compaction_loop, this);
    } catch (...) {
        stop_threads();  // The destructor won't run.
        throw;
    }
}

StorageEngine::~StorageEngine() {
    stop_threads();
}

void StorageEngine::stop_threads() noexcept {
    {
        std::lock_guard<std::mutex> lock(mutex_);
        stopping_ = true;
    }
    flush_requested_.notify_all();
    compaction_requested_.notify_all();
    for (std::thread* thread : {&flush_thread_, &compaction_thread_}) {
        if (thread->joinable()) {
            thread->join();
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Recovery

void StorageEngine::recover() {
    create_directories_durably(options_.data_dir);
    directory_lock_.emplace(options_.data_dir);
    load_or_create_manifest();

    // Files the manifest does not account for are leftovers of an interrupted flush or
    // compaction.
    const DataFiles files = list_data_files(options_.data_dir);
    for (std::uint64_t number : files.sstables) {
        if (std::find(manifest_.sstables.begin(), manifest_.sstables.end(), number) ==
            manifest_.sstables.end()) {
            std::filesystem::remove(sstable_path(options_.data_dir, number));
        }
    }
    delete_wals_before(manifest_.log_number);

    // Never reuse a number, not even that of a file just deleted.
    std::uint64_t highest = manifest_.log_number;
    for (const std::vector<std::uint64_t>& numbers :
         {files.wals, files.sstables, manifest_.sstables}) {
        for (std::uint64_t number : numbers) {
            highest = std::max(highest, number);
        }
    }
    next_number_ = highest + 1;

    auto tables = std::make_shared<SSTables>();
    for (std::uint64_t number : manifest_.sstables) {
        tables->push_back(
            std::make_shared<const SSTable>(sstable_path(options_.data_dir, number)));
    }
    sstables_ = std::move(tables);

    replay_wals();
}

void StorageEngine::load_or_create_manifest() {
    const std::filesystem::path& dir = options_.data_dir;
    const std::filesystem::path legacy_wal = dir / kLegacyWalName;

    std::optional<Manifest> loaded = load_manifest(dir);
    if (!loaded) {
        const DataFiles files = list_data_files(dir);
        if (!files.sstables.empty()) {
            // The manifest is created before any SSTable, so it has been lost. Without it
            // there is no telling which SSTables are complete.
            throw std::runtime_error("Data directory " + dir.string() +
                                     " contains SSTables but no MANIFEST");
        }
        if (files.wals.empty() && std::filesystem::exists(legacy_wal)) {
            // Its format is the same, so it simply becomes the first WAL.
            std::filesystem::rename(legacy_wal, wal_path(dir, 1));
            sync_directory(dir);
        }
        loaded = Manifest{};
        commit_manifest(dir, *loaded);
    }
    if (std::filesystem::exists(legacy_wal)) {
        std::cerr << "Warning: ignoring " << legacy_wal.string()
                  << ": this directory already holds a newer database\n";
    }
    manifest_ = std::move(*loaded);
}

void StorageEngine::replay_wals() {
    struct OpenWal {
        std::uint64_t number;
        std::unique_ptr<Wal> wal;
    };
    std::vector<OpenWal> wals;
    for (std::uint64_t number : list_data_files(options_.data_dir).wals) {
        if (number < manifest_.log_number) {
            continue;  // Already in an SSTable, but could not be deleted.
        }
        auto wal = std::make_unique<Wal>(wal_path(options_.data_dir, number), options_.sync_policy);
        if (wal->file_size() == 0) {
            // Never written to: created just before a crash, or by a rotation that failed.
            std::filesystem::remove(wal->path());
            continue;
        }
        wals.push_back(OpenWal{number, std::move(wal)});
    }

    if (wals.empty()) {
        active_ = new_generation();
        return;
    }

    // The newest WAL belongs to the active MemTable, and a crash may have torn its last record.
    active_ = std::make_shared<Generation>();
    active_->number = wals.back().number;
    active_->wal = std::move(wals.back().wal);
    wals.pop_back();
    replay_into(*active_->wal, active_->table, InvalidTail::Truncate);

    // Older ones belong to a MemTable whose flush did not finish. Each was synced before the
    // next one was started, so an invalid record in them is corruption, not a torn write.
    if (!wals.empty()) {
        auto unflushed = std::make_shared<Generation>();
        for (OpenWal& old : wals) {
            replay_into(*old.wal, unflushed->table, InvalidTail::Reject);
            unflushed->number = old.number;
        }
        flushing_ = std::move(unflushed);  // Picked up by the flush thread once it starts.
    }
}

std::shared_ptr<StorageEngine::Generation> StorageEngine::new_generation() {
    auto generation = std::make_shared<Generation>();
    generation->number = next_number_++;
    const std::filesystem::path path = wal_path(options_.data_dir, generation->number);
    try {
        generation->wal = std::make_unique<Wal>(path, options_.sync_policy);
    } catch (...) {
        ::unlink(path.c_str());
        throw;
    }
    return generation;
}

// ---------------------------------------------------------------------------------------------
// Writes

bool StorageEngine::active_is_full() const {
    // Overwriting a key adds to the WAL but not to the MemTable. Without the second check, a
    // workload that keeps updating the same keys would never flush, and its WAL would grow
    // forever.
    return is_persistent() && (active_->table.approximate_bytes() >= options_.memtable_bytes ||
                               active_->wal->size() >= options_.memtable_bytes);
}

// Makes sure the active MemTable can take a write, starting a new one if it is full.
// Returns true if mutex_ was released in the meantime, so that anything the caller had
// looked up before may be outdated.
bool StorageEngine::make_room(std::unique_lock<std::mutex>& lock) {
    bool released = false;
    while (active_is_full()) {
        if (!flushing_) {
            rotate();
            break;
        }
        // Both MemTables are full: writes arrive faster than the disk can take them.
        released = true;
        wait_for_flush(lock);
    }
    return released;
}

void StorageEngine::wait_for_flush(std::unique_lock<std::mutex>& lock) {
    while (flushing_) {
        if (!flush_error_.empty()) {
            throw std::runtime_error("The MemTable cannot be flushed: " + flush_error_);
        }
        flush_finished_.wait(lock);
    }
}

void StorageEngine::rotate() {
    // Recovery relies on a WAL being complete once a newer one has records. With
    // SyncPolicy::EveryWrite this has nothing left to do.
    active_->wal->sync();
    std::shared_ptr<Generation> fresh = new_generation();
    flushing_ = std::move(active_);
    active_ = std::move(fresh);
    flush_requested_.notify_one();
}

void StorageEngine::set(const std::string& key, const std::string& value) {
    // Copy before writing the WAL: if this allocation fails, nothing has changed yet.
    std::string key_copy = key;
    std::string value_copy = value;

    std::unique_lock<std::mutex> lock(mutex_);
    if (!is_persistent()) {
        active_->table.put(std::move(key_copy), std::move(value_copy));
        return;
    }
    make_room(lock);
    active_->wal->append_set(key_copy, value_copy);
    apply_logged([&] { active_->table.put(std::move(key_copy), std::move(value_copy)); });
}

bool StorageEngine::del(const std::string& key) {
    std::string key_copy = key;  // Allocate before writing the WAL.

    // The key may exist only in an SSTable, and those are searched without the mutex. The
    // result still holds afterwards if memory says nothing about the key and the set of
    // SSTables is the same: then nobody has written the key in between. Otherwise, try again.
    std::shared_ptr<const SSTables> searched;
    bool found_in_sstables = false;

    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
        const MemTable::Lookup in_memory = get_from_memory(key);
        if (in_memory == MemTable::Lookup::Absent && searched != sstables_) {
            searched = sstables_;
            found_in_sstables = false;
            if (!searched->empty()) {
                lock.unlock();
                found_in_sstables =
                    get_from_sstables(*searched, key, nullptr) == MemTable::Lookup::Found;
                lock.lock();
                continue;
            }
        }
        const bool exists = in_memory == MemTable::Lookup::Found ||
                            (in_memory == MemTable::Lookup::Absent && found_in_sstables);
        if (!exists) {
            return false;  // Nothing to delete, so nothing is logged.
        }
        if (!make_room(lock)) {
            break;
        }
    }

    if (!is_persistent()) {
        active_->table.remove(std::move(key_copy));
        return true;
    }
    active_->wal->append_delete(key_copy);
    apply_logged([&] { active_->table.remove(std::move(key_copy)); });
    return true;
}

void StorageEngine::sync() {
    std::lock_guard<std::mutex> lock(mutex_);
    if (is_persistent()) {
        active_->wal->sync();
    }
}

void StorageEngine::flush() {
    std::unique_lock<std::mutex> lock(mutex_);
    if (!is_persistent()) {
        return;
    }
    wait_for_flush(lock);
    if (active_->table.entry_count() > 0) {
        rotate();
        wait_for_flush(lock);
    }
}

void StorageEngine::compact() {
    if (!is_persistent()) {
        return;
    }
    flush();
    std::unique_lock<std::mutex> lock(mutex_);
    const std::uint64_t request = ++full_requested_;
    compaction_requested_.notify_one();
    compaction_finished_.wait(
        lock, [&] { return full_succeeded_ >= request || full_failed_ >= request; });
    if (full_succeeded_ < request) {
        throw std::runtime_error("The SSTables cannot be merged: " + compaction_error_);
    }
}

// ---------------------------------------------------------------------------------------------
// Reads

std::optional<std::string> StorageEngine::get(const std::string& key) const {
    std::string value;
    std::shared_ptr<const Generation> flushing;
    std::shared_ptr<const SSTables> tables;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        const MemTable::Lookup lookup = active_->table.get(key, &value);
        if (lookup == MemTable::Lookup::Found) {
            return value;
        }
        if (lookup == MemTable::Lookup::Deleted) {
            return std::nullopt;
        }
        flushing = flushing_;
        tables = sstables_;
    }

    MemTable::Lookup lookup = MemTable::Lookup::Absent;
    if (flushing) {
        lookup = flushing->table.get(key, &value);
    }
    if (lookup == MemTable::Lookup::Absent) {
        lookup = get_from_sstables(*tables, key, &value);
    }
    if (lookup != MemTable::Lookup::Found) {
        return std::nullopt;
    }
    return value;
}

MemTable::Lookup StorageEngine::get_from_memory(std::string_view key) const {
    const MemTable::Lookup lookup = active_->table.get(key);
    if (lookup == MemTable::Lookup::Absent && flushing_) {
        return flushing_->table.get(key);
    }
    return lookup;
}

MemTable::Lookup StorageEngine::get_from_sstables(const SSTables& tables, std::string_view key,
                                                  std::string* value_out) {
    if (tables.empty()) {
        return MemTable::Lookup::Absent;
    }
    const std::uint64_t key_hash = BloomFilter::hash(key);
    for (const auto& table : tables) {
        const MemTable::Lookup lookup = table->get(key, key_hash, value_out);
        if (lookup != MemTable::Lookup::Absent) {
            return lookup;
        }
    }
    return MemTable::Lookup::Absent;
}

std::size_t StorageEngine::size() const {
    std::unordered_set<std::string> seen;
    std::size_t live = 0;
    const auto count = [&](std::string_view key, bool has_value) {
        if (seen.emplace(key).second && has_value) {
            ++live;
        }
    };
    const auto count_memtable = [&](const MemTable& table) {
        table.for_each([&](const std::string& key, const std::optional<std::string>& value) {
            count(key, value.has_value());
        });
    };

    std::unique_lock<std::mutex> lock(mutex_);
    if (!flushing_ && sstables_->empty()) {
        return active_->table.live_count();
    }
    const std::shared_ptr<const Generation> flushing = flushing_;
    const std::shared_ptr<const SSTables> tables = sstables_;
    count_memtable(active_->table);
    lock.unlock();

    if (flushing) {
        count_memtable(flushing->table);
    }
    for (const auto& table : *tables) {
        table->for_each([&](std::string_view key, std::optional<std::string_view> value) {
            count(key, value.has_value());
        });
    }
    return live;
}

StorageStats StorageEngine::stats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    StorageStats stats;
    stats.sstables = sstables_->size();
    for (const auto& table : *sstables_) {
        stats.sstable_bytes += table->file_bytes();
    }
    stats.bytes_flushed = bytes_flushed_;
    stats.bytes_compacted = bytes_compacted_;
    return stats;
}

// ---------------------------------------------------------------------------------------------
// Changing the set of SSTables

// After a failed attempt whose outcome is unknown, the manifest on disk may not be the one this
// engine believes in. Going on could delete files that a restart needs, so nothing may change
// until a restart has found out.
void StorageEngine::require_known_manifest() const {
    if (manifest_failure_) {
        throw *manifest_failure_;
    }
}

void StorageEngine::commit(Manifest manifest) {
    require_known_manifest();
    try {
        commit_manifest(options_.data_dir, manifest);
    } catch (const ReplaceOutcomeUnknown& e) {
        manifest_failure_ = e;
        throw;
    }
    manifest_ = std::move(manifest);
}

// ---------------------------------------------------------------------------------------------
// Flush thread

void StorageEngine::flush_loop() {
    std::string last_error;
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
        flush_requested_.wait(lock, [this] { return stopping_ || flushing_; });
        if (stopping_) {
            return;  // If a flush is pending, its WAL is still there.
        }
        std::shared_ptr<const Generation> generation = flushing_;
        lock.unlock();

        std::string error;
        bool can_retry = true;
        try {
            flush_generation(*generation);
        } catch (const ReplaceOutcomeUnknown& e) {
            error = describe(e);
            can_retry = false;
        } catch (const std::exception& e) {
            error = e.what();
        }
        // Usually the last reference. Freeing a full MemTable takes a while, so do it before
        // taking the mutex again.
        generation.reset();
        log_outcome("MemTable flush", error, last_error);

        lock.lock();
        if (!error.empty()) {
            flush_error_ = error;
            flush_finished_.notify_all();
            const auto stopping = [this] { return stopping_.load(); };
            if (can_retry) {
                flush_requested_.wait_for(lock, options_.retry_delay, stopping);
            } else {
                flush_requested_.wait(lock, stopping);
            }
        }
    }
}

// Writes `generation` to an SSTable, makes it part of the database and deletes its WAL. If this
// throws anything but ReplaceOutcomeUnknown, nothing has changed and it can be tried again.
void StorageEngine::flush_generation(const Generation& generation) {
    report_step(options_.on_flush_step, FlushStep::Started);

    std::uint64_t number = 0;
    std::uint64_t log_number = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        number = next_number_++;
        log_number = active_->number;
    }
    const std::filesystem::path path = sstable_path(options_.data_dir, number);
    write_sstable(path, generation.table);
    report_step(options_.on_flush_step, FlushStep::TableWritten);

    try {
        const auto table = std::make_shared<const SSTable>(path);  // Also verifies it.

        std::lock_guard<std::mutex> manifest_lock(manifest_mutex_);
        Manifest manifest = manifest_;
        manifest.log_number = log_number;
        manifest.sstables.insert(manifest.sstables.begin(), number);
        auto tables = std::make_shared<SSTables>(*sstables_);
        tables->insert(tables->begin(), table);
        commit(std::move(manifest));
        // Committed: nothing below can fail.
        report_step(options_.on_flush_step, FlushStep::ManifestCommitted);

        std::lock_guard<std::mutex> lock(mutex_);
        sstables_ = std::move(tables);
        flushing_ = nullptr;  // The caller still holds a reference, so nothing is freed here.
        flush_error_.clear();
        bytes_flushed_ += table->file_bytes();
    } catch (const ReplaceOutcomeUnknown&) {
        // The manifest on disk may or may not list the new SSTable. Keep both it and the WAL,
        // so that a restart works either way.
        throw;
    } catch (...) {
        ::unlink(path.c_str());
        throw;
    }
    flush_finished_.notify_all();
    compaction_requested_.notify_one();

    delete_wals_before(log_number);
    report_step(options_.on_flush_step, FlushStep::WalDeleted);
}

void StorageEngine::delete_wals_before(std::uint64_t log_number) noexcept {
    try {
        for (std::uint64_t number : list_data_files(options_.data_dir).wals) {
            if (number < log_number) {
                std::filesystem::remove(wal_path(options_.data_dir, number));
            }
        }
    } catch (const std::exception& e) {
        // Harmless: recovery ignores these files and tries again to delete them.
        std::cerr << "Could not delete an old WAL: " << e.what() << "\n";
    }
}

// ---------------------------------------------------------------------------------------------
// Compaction thread

bool StorageEngine::full_compaction_pending() const {
    return full_requested_ > std::max(full_succeeded_, full_failed_);
}

std::optional<CompactionRange> StorageEngine::choose_compaction() const {
    if (full_compaction_pending()) {
        return CompactionRange{0, sstables_->size()};
    }
    std::vector<TableSize> sizes;
    for (const auto& table : *sstables_) {
        sizes.push_back(TableSize{table->entry_count(), table->file_bytes()});
    }
    return pick_compaction(sizes);
}

void StorageEngine::compaction_loop() {
    std::string last_error;
    std::chrono::milliseconds delay = options_.retry_delay;
    std::unique_lock<std::mutex> lock(mutex_);
    while (true) {
        std::optional<CompactionRange> range;
        compaction_requested_.wait(lock, [&] {
            range = choose_compaction();
            return stopping_ || range;
        });
        if (stopping_) {
            return;
        }
        const std::uint64_t request = full_requested_;
        const bool is_full = range->count == sstables_->size();
        const bool includes_oldest = range->first + range->count == sstables_->size();
        const auto first = sstables_->begin() + static_cast<std::ptrdiff_t>(range->first);
        SSTables inputs(first, first + static_cast<std::ptrdiff_t>(range->count));
        lock.unlock();

        std::string error;
        bool can_retry = true;
        try {
            if (!inputs.empty()) {
                compact_tables(inputs, includes_oldest);
            }
        } catch (const CompactionCancelled&) {
            return;  // stopping_ is set.
        } catch (const ReplaceOutcomeUnknown& e) {
            error = describe(e);
            can_retry = false;
        } catch (const std::exception& e) {
            error = e.what();
        }
        inputs.clear();  // Closes the deleted files, unless a reader still uses them.
        log_outcome("SSTable compaction", error, last_error);

        lock.lock();
        if (is_full) {
            (error.empty() ? full_succeeded_ : full_failed_) = request;
        }
        if (error.empty()) {
            delay = options_.retry_delay;
        } else {
            compaction_error_ = error;
        }
        compaction_finished_.notify_all();
        if (!error.empty()) {
            const auto interrupted = [this] { return stopping_ || full_compaction_pending(); };
            if (can_retry) {
                compaction_requested_.wait_for(lock, delay, interrupted);
                delay = std::min(delay * 2, kMaxCompactionRetryDelay);
            } else {
                compaction_requested_.wait(lock, interrupted);
            }
        }
    }
}

// Merges `inputs`, which must be consecutive in sstables_, and puts the result in their place.
// If this throws anything but ReplaceOutcomeUnknown, nothing has changed.
void StorageEngine::compact_tables(const SSTables& inputs, bool includes_oldest) {
    {
        std::lock_guard<std::mutex> manifest_lock(manifest_mutex_);
        require_known_manifest();  // Otherwise a long merge would be for nothing.
    }
    report_step(options_.on_compaction_step, CompactionStep::Started);

    std::uint64_t number = 0;
    {
        std::lock_guard<std::mutex> lock(mutex_);
        number = next_number_++;
    }
    // `includes_oldest` stays true during the merge: flushes only add tables that are newer.
    const std::filesystem::path path = sstable_path(options_.data_dir, number);
    const bool has_output = merge_sstables(inputs, includes_oldest, path, stopping_) > 0;
    report_step(options_.on_compaction_step, CompactionStep::TableWritten);

    try {
        SSTables output;  // One table, or none if all entries were deleted ones.
        std::vector<std::uint64_t> output_number;
        if (has_output) {
            output.push_back(std::make_shared<const SSTable>(path));  // Also verifies it.
            output_number.push_back(number);
        }

        std::lock_guard<std::mutex> manifest_lock(manifest_mutex_);
        // Flushes may have added tables in front of the inputs since the merge started.
        const auto position =
            std::find(sstables_->begin(), sstables_->end(), inputs.front()) - sstables_->begin();
        const auto replace_inputs = [&](auto& list, const auto& replacement) {
            const auto first = list.begin() + position;
            const auto after =
                list.erase(first, first + static_cast<std::ptrdiff_t>(inputs.size()));
            list.insert(after, replacement.begin(), replacement.end());
        };
        Manifest manifest = manifest_;
        replace_inputs(manifest.sstables, output_number);
        auto tables = std::make_shared<SSTables>(*sstables_);
        replace_inputs(*tables, output);
        commit(std::move(manifest));
        // Committed: nothing below can fail.
        report_step(options_.on_compaction_step, CompactionStep::ManifestCommitted);

        std::lock_guard<std::mutex> lock(mutex_);
        sstables_ = std::move(tables);  // `inputs` keeps the old tables alive for now.
        for (const auto& table : output) {
            bytes_compacted_ += table->file_bytes();
        }
    } catch (const ReplaceOutcomeUnknown&) {
        throw;  // The manifest on disk may list either the inputs or the output. Keep both.
    } catch (...) {
        ::unlink(path.c_str());
        throw;
    }

    for (const auto& input : inputs) {
        // Readers that are still using it can go on: the file exists until they close it.
        if (::unlink(input->path().c_str()) != 0) {
            // Harmless: recovery tries again to delete it.
            std::cerr << "Could not delete a merged SSTable: "
                      << std::system_category().message(errno) << "\n";
        }
    }
    report_step(options_.on_compaction_step, CompactionStep::InputsDeleted);
}

}  // namespace storage
}  // namespace kv
