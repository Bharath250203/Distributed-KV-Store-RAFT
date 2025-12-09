#pragma once

#include <string>
#include <unordered_map>
#include <mutex>
#include <optional>
#include <vector>

namespace storage {

class KeyValueStore {
public:
    KeyValueStore();
    
    // Get value for key
    std::optional<std::string> get(const std::string& key);
    
    // Set key-value pair
    bool set(const std::string& key, const std::string& value);
    
    // Delete key
    bool remove(const std::string& key);
    
    // Check if key exists
    bool exists(const std::string& key) const;
    
    // Get all keys (for debugging/monitoring)
    std::vector<std::string> getAllKeys() const;
    
    // Get size
    size_t size() const { return store_.size(); }

private:
    std::unordered_map<std::string, std::string> store_;
    mutable std::mutex mutex_;
};

} // namespace storage

