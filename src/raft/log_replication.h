#pragma once

#include "raft_state.h"
#include <grpcpp/grpcpp.h>
#include "gen/raft.pb.h"
#include "gen/raft_grpc.pb.h"
#include <memory>
#include <future>
#include <queue>
#include <thread>
#include <string>
#include <vector>

namespace raft {

class LogReplication {
public:
    LogReplication(RaftState& state);
    
    // Append entry to log and replicate to followers (async)
    bool appendEntry(const std::string& command, 
                    const std::string& key, 
                    const std::string& value);
    
    // Handle append entries request from leader
    bool handleAppendEntries(const raft::AppendEntriesRequest* request, 
                            raft::AppendEntriesResponse* response);
    
    // Replicate to all followers (async, non-blocking)
    void replicateToFollowers();
    
    // Send heartbeat to all followers
    void sendHeartbeat();
    
    // Update commit index based on match indices
    void updateCommitIndex();

private:
    RaftState& state_;
    
    // Async replication to a single peer
    std::future<bool> replicateToPeerAsync(const std::string& peer_address,
                                          int next_index);
    
    // Create append entries request
    raft::AppendEntriesRequest createAppendEntriesRequest(const std::string& peer,
                                                         int next_index);
    
    // Create gRPC stub
    std::unique_ptr<RaftService::Stub> createStub(const std::string& peer_address);
    
    // Pending entries queue for async replication
    std::queue<LogEntry> pending_entries_;
    std::mutex pending_mutex_;
};

} // namespace raft

