#include "consistent_hash.h"
#include <sstream>
#include <cmath>
#include <algorithm>

namespace sharding {

ConsistentHash::ConsistentHash(int virtual_nodes_per_node)
    : virtual_nodes_per_node_(virtual_nodes_per_node) {}

uint32_t ConsistentHash::hash(const std::string& key) const {
    // Simple hash function (in production, use better hash like MurmurHash)
    std::hash<std::string> hasher;
    return static_cast<uint32_t>(hasher(key));
}

uint32_t ConsistentHash::virtualNodeHash(const std::string& node_id, int replica) const {
    std::ostringstream oss;
    oss << node_id << ":" << replica;
    return hash(oss.str());
}

void ConsistentHash::addNode(const std::string& node_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    
    std::vector<uint32_t> hashes;
    for (int i = 0; i < virtual_nodes_per_node_; i++) {
        uint32_t hash_val = virtualNodeHash(node_id, i);
        ring_[hash_val] = node_id;
        hashes.push_back(hash_val);
    }
    node_hashes_[node_id] = hashes;
}

void ConsistentHash::removeNode(const std::string& node_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    
    auto it = node_hashes_.find(node_id);
    if (it != node_hashes_.end()) {
        for (uint32_t hash_val : it->second) {
            ring_.erase(hash_val);
        }
        node_hashes_.erase(it);
    }
}

std::string ConsistentHash::getNode(const std::string& key) const {
    std::lock_guard<std::mutex> lock(mutex_);
    
    if (ring_.empty()) {
        return "";
    }
    
    uint32_t key_hash = hash(key);
    
    // Find first node with hash >= key_hash (circular)
    auto it = ring_.lower_bound(key_hash);
    if (it == ring_.end()) {
        // Wrap around to beginning
        it = ring_.begin();
    }
    
    return it->second;
}

std::vector<std::string> ConsistentHash::getAllNodes() const {
    std::lock_guard<std::mutex> lock(mutex_);
    
    std::vector<std::string> nodes;
    for (const auto& pair : node_hashes_) {
        nodes.push_back(pair.first);
    }
    return nodes;
}

std::map<std::string, int> ConsistentHash::getLoadDistribution() const {
    std::lock_guard<std::mutex> lock(mutex_);
    
    std::map<std::string, int> distribution;
    for (const auto& pair : node_hashes_) {
        distribution[pair.first] = pair.second.size();
    }
    return distribution;
}

double ConsistentHash::calculateLoadVariance() const {
    auto distribution = getLoadDistribution();
    if (distribution.empty()) return 0.0;
    
    // Calculate mean
    double sum = 0.0;
    for (const auto& pair : distribution) {
        sum += pair.second;
    }
    double mean = sum / distribution.size();
    
    // Calculate variance
    double variance = 0.0;
    for (const auto& pair : distribution) {
        double diff = pair.second - mean;
        variance += diff * diff;
    }
    variance /= distribution.size();
    
    // Calculate standard deviation
    double std_dev = std::sqrt(variance);
    
    // Return coefficient of variation (CV) as percentage
    return mean > 0 ? (std_dev / mean) * 100.0 : 0.0;
}

} // namespace sharding

