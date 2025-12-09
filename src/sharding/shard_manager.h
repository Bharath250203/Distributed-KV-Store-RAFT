#pragma once

#include "consistent_hash.h"
#include <string>
#include <vector>
#include <mutex>

namespace sharding {

class ShardManager {
public:
    ShardManager();
    
    // Initialize with cluster nodes
    void initialize(const std::vector<std::string>& nodes);
    
    // Add a node (triggers rebalancing)
    void addNode(const std::string& node_id);
    
    // Remove a node (triggers rebalancing)
    void removeNode(const std::string& node_id);
    
    // Get node responsible for a key
    std::string getNodeForKey(const std::string& key) const;
    
    // Check if this node owns the key
    bool ownsKey(const std::string& node_id, const std::string& key) const;
    
    // Get all nodes
    std::vector<std::string> getAllNodes() const;
    
    // Get load variance (should be <10%)
    double getLoadVariance() const;

private:
    ConsistentHash consistent_hash_;
    std::string local_node_id_;
    mutable std::mutex mutex_;
    
    // Rebalance keys when nodes change
    void rebalance();
};

} // namespace sharding

