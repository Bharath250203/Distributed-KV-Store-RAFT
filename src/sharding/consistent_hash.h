#pragma once

#include <string>
#include <map>
#include <vector>
#include <functional>
#include <mutex>
#include <algorithm>

namespace sharding {

class ConsistentHash {
public:
    ConsistentHash(int virtual_nodes_per_node = 150);
    
    // Add a node to the ring
    void addNode(const std::string& node_id);
    
    // Remove a node from the ring
    void removeNode(const std::string& node_id);
    
    // Get the node responsible for a key
    std::string getNode(const std::string& key) const;
    
    // Get all nodes
    std::vector<std::string> getAllNodes() const;
    
    // Get load distribution (for monitoring variance)
    std::map<std::string, int> getLoadDistribution() const;
    
    // Calculate load variance percentage
    double calculateLoadVariance() const;

private:
    int virtual_nodes_per_node_;
    std::map<uint32_t, std::string> ring_; // hash -> node_id
    std::map<std::string, std::vector<uint32_t>> node_hashes_; // node_id -> hashes
    mutable std::mutex mutex_;
    
    // Hash function
    uint32_t hash(const std::string& key) const;
    
    // Generate virtual node hash
    uint32_t virtualNodeHash(const std::string& node_id, int replica) const;
};

} // namespace sharding

