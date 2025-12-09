#include "kv_server.h"
#include "../raft/raft_node.h"
#include "../storage/kv_store.h"
#include "../sharding/shard_manager.h"
#include "../grpc/raft_service_impl.h"
#include "../grpc/kv_service_impl.h"
#include "gen/raft.pb.h"
#include "gen/kvstore.pb.h"
#include <iostream>
#include <map>
#include <sstream>

KVServer::KVServer(const std::string& node_id,
                   const std::string& address,
                   const std::vector<std::string>& peer_addresses)
    : node_id_(node_id), address_(address), peer_addresses_(peer_addresses) {
    
    // Build node address map first (needed for extracting addresses for RAFT)
    buildNodeAddressMap();
    
    // Extract just addresses for RAFT (peer_addresses may be "node_id:address" format)
    std::vector<std::string> raft_peer_addresses;
    for (const auto& peer : peer_addresses) {
        size_t colon_pos = peer.find(':');
        if (colon_pos != std::string::npos) {
            // Format: "node_id:address" - extract address part
            std::string peer_address = peer.substr(colon_pos + 1);
            raft_peer_addresses.push_back(peer_address);
        } else {
            // Format: just address
            raft_peer_addresses.push_back(peer);
        }
    }
    
    // Initialize components
    raft_node_ = std::make_unique<raft::RaftNode>(node_id, address, raft_peer_addresses);
    kv_store_ = std::make_unique<storage::KeyValueStore>();
    shard_manager_ = std::make_unique<sharding::ShardManager>();
    
    // Initialize shard manager with all node IDs
    std::vector<std::string> all_node_ids;
    all_node_ids.push_back(node_id);
    // Extract node IDs from peer_addresses
    for (const auto& peer : peer_addresses) {
        size_t colon_pos = peer.find(':');
        if (colon_pos != std::string::npos) {
            // Format: "node_id:address" - extract node_id
            std::string peer_node_id = peer.substr(0, colon_pos);
            all_node_ids.push_back(peer_node_id);
        } else {
            // If no colon, use the address as node ID
            all_node_ids.push_back(peer);
        }
    }
    shard_manager_->initialize(all_node_ids);
}

void KVServer::start() {
    // Set state machine callback to apply committed entries
    raft_node_->setStateMachineCallback([this](const std::string& command, 
                                                const std::string& key, 
                                                const std::string& value) {
        if (command == "SET") {
            kv_store_->set(key, value);
        } else if (command == "DELETE") {
            kv_store_->remove(key);
        }
    });
    
    // Start RAFT node
    raft_node_->start();
    
    // Build and start gRPC server
    buildAndStartServer();
    
    std::cout << "KV Server " << node_id_ << " started on " << address_ << std::endl;
}

void KVServer::buildNodeAddressMap() {
    // Add self
    node_address_map_[node_id_] = address_;
    
    // Parse peer addresses
    // Expected format: "node_id:address" or "node_id:host:port" for Docker
    for (const auto& peer : peer_addresses) {
        size_t first_colon = peer.find(':');
        if (first_colon != std::string::npos) {
            std::string peer_node_id = peer.substr(0, first_colon);
            std::string peer_address_part = peer.substr(first_colon + 1);
            
            // Check if there's a second colon (format: "node_id:host:port")
            size_t second_colon = peer_address_part.find(':');
            if (second_colon != std::string::npos) {
                // Format: "node_id:host:port" - use host:port as address
                node_address_map_[peer_node_id] = peer_address_part;
            } else {
                // Format: "node_id:address" - use as is
                node_address_map_[peer_node_id] = peer_address_part;
            }
        } else {
            // Format: just "address" - use address as node_id
            node_address_map_[peer] = peer;
        }
    }
}

void KVServer::buildAndStartServer() {
    grpc::ServerBuilder builder;
    
    // Create services
    RaftServiceImpl raft_service(raft_node_.get());
    KeyValueServiceImpl kv_service(raft_node_.get(), kv_store_.get(), 
                                  shard_manager_.get(), node_id_,
                                  node_address_map_);
    
    // Add services
    builder.AddListeningPort(address_, grpc::InsecureServerCredentials());
    builder.RegisterService(&raft_service);
    builder.RegisterService(&kv_service);
    
    // Build server
    server_ = builder.BuildAndStart();
}

void KVServer::stop() {
    if (server_) {
        server_->Shutdown();
    }
    if (raft_node_) {
        raft_node_->stop();
    }
}

void KVServer::wait() {
    if (server_) {
        server_->Wait();
    }
}

