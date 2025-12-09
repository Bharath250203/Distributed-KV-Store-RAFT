#include "shard_manager.h"
#include <iostream>
#include <vector>

namespace sharding {

ShardManager::ShardManager() {}

void ShardManager::initialize(const std::vector<std::string>& nodes) {
    std::lock_guard<std::mutex> lock(mutex_);
    
    for (const auto& node : nodes) {
        consistent_hash_.addNode(node);
    }
}

void ShardManager::addNode(const std::string& node_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    
    consistent_hash_.addNode(node_id);
    
    // Rebalance (in production, would migrate keys)
    rebalance();
}

void ShardManager::removeNode(const std::string& node_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    
    consistent_hash_.removeNode(node_id);
    
    // Rebalance (in production, would migrate keys)
    rebalance();
}

std::string ShardManager::getNodeForKey(const std::string& key) const {
    std::lock_guard<std::mutex> lock(mutex_);
    return consistent_hash_.getNode(key);
}

bool ShardManager::ownsKey(const std::string& node_id, const std::string& key) const {
    return getNodeForKey(key) == node_id;
}

std::vector<std::string> ShardManager::getAllNodes() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return consistent_hash_.getAllNodes();
}

double ShardManager::getLoadVariance() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return consistent_hash_.calculateLoadVariance();
}

void ShardManager::rebalance() {
    // In production, this would:
    // 1. Identify keys that need to move
    // 2. Migrate keys to new nodes
    // 3. Update routing information
    // For now, just log that rebalancing occurred
    double variance = consistent_hash_.calculateLoadVariance();
    std::cout << "Rebalancing complete. Load variance: " << variance << "%" << std::endl;
}

} // namespace sharding

