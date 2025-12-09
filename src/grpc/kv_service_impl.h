#pragma once

#include "gen/kvstore.pb.h"
#include "gen/kvstore_grpc.pb.h"
#include "../raft/raft_node.h"
#include "../storage/kv_store.h"
#include "../sharding/shard_manager.h"
#include <grpcpp/grpcpp.h>
#include <map>
#include <string>

class KeyValueServiceImpl final : public kvstore::KeyValueService::Service {
public:
    KeyValueServiceImpl(raft::RaftNode* raft_node,
                        storage::KeyValueStore* kv_store,
                        sharding::ShardManager* shard_manager,
                        const std::string& node_id,
                        const std::map<std::string, std::string>& node_address_map);
    
    grpc::Status Get(grpc::ServerContext* context,
                    const kvstore::GetRequest* request,
                    kvstore::GetResponse* response) override;
    
    grpc::Status Set(grpc::ServerContext* context,
                    const kvstore::SetRequest* request,
                    kvstore::SetResponse* response) override;
    
    grpc::Status Delete(grpc::ServerContext* context,
                       const kvstore::DeleteRequest* request,
                       kvstore::DeleteResponse* response) override;
    
    grpc::Status Exists(grpc::ServerContext* context,
                       const kvstore::ExistsRequest* request,
                       kvstore::ExistsResponse* response) override;

private:
    raft::RaftNode* raft_node_;
    storage::KeyValueStore* kv_store_;
    sharding::ShardManager* shard_manager_;
    std::string node_id_;
    std::map<std::string, std::string> node_address_map_; // node_id -> address
    
    // Forward request to correct node if not local
    grpc::Status forwardToNode(const std::string& target_node_id,
                              const std::string& method,
                              const google::protobuf::Message* request,
                              google::protobuf::Message* response);
    
    // Create gRPC stub for a node
    std::unique_ptr<kvstore::KeyValueService::Stub> createStub(const std::string& address);
};

