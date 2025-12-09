#include "kv_store.h"
#include <algorithm>
#include <vector>

namespace storage {

KeyValueStore::KeyValueStore() {}

std::optional<std::string> KeyValueStore::get(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = store_.find(key);
    if (it != store_.end()) {
        return it->second;
    }
    return std::nullopt;
}

bool KeyValueStore::set(const std::string& key, const std::string& value) {
    std::lock_guard<std::mutex> lock(mutex_);
    store_[key] = value;
    return true;
}

bool KeyValueStore::remove(const std::string& key) {
    std::lock_guard<std::mutex> lock(mutex_);
    return store_.erase(key) > 0;
}

bool KeyValueStore::exists(const std::string& key) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return store_.find(key) != store_.end();
}

std::vector<std::string> KeyValueStore::getAllKeys() const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<std::string> keys;
    keys.reserve(store_.size());
    for (const auto& pair : store_) {
        keys.push_back(pair.first);
    }
    return keys;
}

} // namespace storage

