#include "kv_service_impl.h"
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <google/protobuf/message.h>
#include <iostream>
#include <map>

KeyValueServiceImpl::KeyValueServiceImpl(raft::RaftNode* raft_node,
                                        storage::KeyValueStore* kv_store,
                                        sharding::ShardManager* shard_manager,
                                        const std::string& node_id,
                                        const std::map<std::string, std::string>& node_address_map)
    : raft_node_(raft_node), kv_store_(kv_store), 
      shard_manager_(shard_manager), node_id_(node_id),
      node_address_map_(node_address_map) {}

grpc::Status KeyValueServiceImpl::Get(grpc::ServerContext* context,
                                      const kvstore::GetRequest* request,
                                      kvstore::GetResponse* response) {
    std::string key = request->key();
    
    // Check if we own this key
    if (!shard_manager_->ownsKey(node_id_, key)) {
        // Forward to correct node
        std::string target_node = shard_manager_->getNodeForKey(key);
        return forwardToNode(target_node, "Get", request, response);
    }
    
    // Get from local store
    auto value = kv_store_->get(key);
    if (value.has_value()) {
        response->set_found(true);
        response->set_value(value.value());
    } else {
        response->set_found(false);
    }
    
    return grpc::Status::OK;
}

grpc::Status KeyValueServiceImpl::Set(grpc::ServerContext* context,
                                      const kvstore::SetRequest* request,
                                      kvstore::SetResponse* response) {
    std::string key = request->key();
    std::string value = request->value();
    
    // Check if we own this key
    if (!shard_manager_->ownsKey(node_id_, key)) {
        // Forward to correct node
        std::string target_node = shard_manager_->getNodeForKey(key);
        return forwardToNode(target_node, "Set", request, response);
    }
    
    // Only leader can write (RAFT requirement)
    if (!raft_node_->isLeader()) {
        return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, 
                           "Not the leader");
    }
    
    // Append to RAFT log (async replication)
    // Entry will be applied to state machine after commit via callback
    bool success = raft_node_->appendEntry("SET", key, value);
    
    response->set_success(success);
    return grpc::Status::OK;
}

grpc::Status KeyValueServiceImpl::Delete(grpc::ServerContext* context,
                                         const kvstore::DeleteRequest* request,
                                         kvstore::DeleteResponse* response) {
    std::string key = request->key();
    
    // Check if we own this key
    if (!shard_manager_->ownsKey(node_id_, key)) {
        // Forward to correct node
        std::string target_node = shard_manager_->getNodeForKey(key);
        return forwardToNode(target_node, "Delete", request, response);
    }
    
    // Only leader can write
    if (!raft_node_->isLeader()) {
        return grpc::Status(grpc::StatusCode::FAILED_PRECONDITION, 
                           "Not the leader");
    }
    
    // Append to RAFT log
    // Entry will be applied to state machine after commit via callback
    bool success = raft_node_->appendEntry("DELETE", key, "");
    
    response->set_success(success);
    return grpc::Status::OK;
}

grpc::Status KeyValueServiceImpl::Exists(grpc::ServerContext* context,
                                        const kvstore::ExistsRequest* request,
                                        kvstore::ExistsResponse* response) {
    std::string key = request->key();
    
    // Check if we own this key
    if (!shard_manager_->ownsKey(node_id_, key)) {
        // Forward to correct node
        std::string target_node = shard_manager_->getNodeForKey(key);
        return forwardToNode(target_node, "Exists", request, response);
    }
    
    response->set_exists(kv_store_->exists(key));
    return grpc::Status::OK;
}

grpc::Status KeyValueServiceImpl::forwardToNode(const std::string& target_node_id,
                                                const std::string& method,
                                                const google::protobuf::Message* request,
                                                google::protobuf::Message* response) {
    // Get address for target node
    auto it = node_address_map_.find(target_node_id);
    if (it == node_address_map_.end()) {
        return grpc::Status(grpc::StatusCode::NOT_FOUND, 
                           "Node not found: " + target_node_id);
    }
    
    std::string target_address = it->second;
    auto stub = createStub(target_address);
    if (!stub) {
        return grpc::Status(grpc::StatusCode::UNAVAILABLE, 
                           "Failed to connect to node: " + target_node_id);
    }
    
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
    
    // Forward based on method type
    if (method == "Get") {
        const kvstore::GetRequest* get_req = 
            dynamic_cast<const kvstore::GetRequest*>(request);
        kvstore::GetResponse* get_resp = 
            dynamic_cast<kvstore::GetResponse*>(response);
        if (get_req && get_resp) {
            return stub->Get(&context, *get_req, get_resp);
        }
    } else if (method == "Set") {
        const kvstore::SetRequest* set_req = 
            dynamic_cast<const kvstore::SetRequest*>(request);
        kvstore::SetResponse* set_resp = 
            dynamic_cast<kvstore::SetResponse*>(response);
        if (set_req && set_resp) {
            return stub->Set(&context, *set_req, set_resp);
        }
    } else if (method == "Delete") {
        const kvstore::DeleteRequest* del_req = 
            dynamic_cast<const kvstore::DeleteRequest*>(request);
        kvstore::DeleteResponse* del_resp = 
            dynamic_cast<kvstore::DeleteResponse*>(response);
        if (del_req && del_resp) {
            return stub->Delete(&context, *del_req, del_resp);
        }
    } else if (method == "Exists") {
        const kvstore::ExistsRequest* exists_req = 
            dynamic_cast<const kvstore::ExistsRequest*>(request);
        kvstore::ExistsResponse* exists_resp = 
            dynamic_cast<kvstore::ExistsResponse*>(response);
        if (exists_req && exists_resp) {
            return stub->Exists(&context, *exists_req, exists_resp);
        }
    }
    
    return grpc::Status(grpc::StatusCode::INVALID_ARGUMENT, 
                       "Unknown method: " + method);
}

std::unique_ptr<kvstore::KeyValueService::Stub> KeyValueServiceImpl::createStub(const std::string& address) {
    auto channel = grpc::CreateChannel(address, grpc::InsecureChannelCredentials());
    if (!channel) return nullptr;
    return kvstore::KeyValueService::NewStub(channel);
}

