#pragma once

#include "raft_state.h"
#include <grpcpp/grpcpp.h>
#include "gen/raft.pb.h"
#include "gen/raft_grpc.pb.h"
#include <memory>
#include <future>
#include <string>

namespace raft {

class LeaderElection {
public:
    LeaderElection(RaftState& state);
    
    // Start election as candidate
    bool startElection();
    
    // Handle vote request from another candidate
    bool handleVoteRequest(const raft::RequestVoteRequest* request, raft::RequestVoteResponse* response);
    
    // Check if we should become candidate
    bool shouldBecomeCandidate() const;
    
    // Get vote count
    int getVoteCount() const { return vote_count_; }

private:
    RaftState& state_;
    std::atomic<int> vote_count_;
    
    // Request vote from a peer (async)
    std::future<bool> requestVoteAsync(const std::string& peer_address, 
                                       const raft::RequestVoteRequest& request);
    
    // Create gRPC stub for peer
    std::unique_ptr<RaftService::Stub> createStub(const std::string& peer_address);
};

} // namespace raft

