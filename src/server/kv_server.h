#pragma once

#include <string>
#include <vector>
#include <memory>
#include <map>
#include <grpcpp/grpcpp.h>

// Forward declarations
namespace raft {
    class RaftNode;
}
namespace storage {
    class KeyValueStore;
}
namespace sharding {
    class ShardManager;
}

class KVServer {
public:
    KVServer(const std::string& node_id,
             const std::string& address,
             const std::vector<std::string>& peer_addresses);
    
    void start();
    void stop();
    void wait();

private:
    std::string node_id_;
    std::string address_;
    std::vector<std::string> peer_addresses_;
    
    std::unique_ptr<grpc::Server> server_;
    std::unique_ptr<raft::RaftNode> raft_node_;
    std::unique_ptr<storage::KeyValueStore> kv_store_;
    std::unique_ptr<sharding::ShardManager> shard_manager_;
    std::map<std::string, std::string> node_address_map_; // node_id -> address
    
    void buildAndStartServer();
    void buildNodeAddressMap();
};

