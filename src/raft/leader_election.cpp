#include "leader_election.h"
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <iostream>

namespace raft {

LeaderElection::LeaderElection(RaftState& state) 
    : state_(state), vote_count_(0) {}

bool LeaderElection::startElection() {
    std::lock_guard<std::mutex> lock(state_.getMutex());
    
    // Increment term and become candidate
    int new_term = state_.getCurrentTerm() + 1;
    state_.setCurrentTerm(new_term);
    state_.setState(NodeState::CANDIDATE);
    state_.setVotedFor(state_.getNodeId());
    state_.resetElectionTimeout();
    
    vote_count_ = 1; // Vote for ourselves
    
    // Create vote request
    raft::RequestVoteRequest request;
    request.set_term(new_term);
    request.set_candidate_id(state_.getNodeId());
    request.set_last_log_index(state_.getLastLogIndex());
    request.set_last_log_term(state_.getLastLogTerm());
    
    // Request votes from all peers (async)
    std::vector<std::future<bool>> futures;
    for (const auto& peer : state_.getPeers()) {
        futures.push_back(requestVoteAsync(peer, request));
    }
    
    // Wait for responses (with timeout)
    int quorum = state_.getQuorumSize();
    int votes = 1; // Our own vote
    
    for (auto& future : futures) {
        if (future.wait_for(std::chrono::milliseconds(100)) == std::future_status::ready) {
            if (future.get()) {
                votes++;
                if (votes >= quorum) {
                    // Won election!
                    state_.setState(NodeState::LEADER);
                    return true;
                }
            }
        }
    }
    
    return false;
}

bool LeaderElection::handleVoteRequest(const raft::RequestVoteRequest* request, 
                                       raft::RequestVoteResponse* response) {
    std::lock_guard<std::mutex> lock(state_.getMutex());
    
    response->set_term(state_.getCurrentTerm());
    
    // If request term is less than current term, deny vote
    if (request->term() < state_.getCurrentTerm()) {
        response->set_vote_granted(false);
        return false;
    }
    
    // If request term is greater, update term and become follower
    if (request->term() > state_.getCurrentTerm()) {
        state_.setCurrentTerm(request->term());
        state_.setState(NodeState::FOLLOWER);
        state_.setVotedFor("");
    }
    
    // Check if we already voted for someone else
    if (!state_.getVotedFor().empty() && 
        state_.getVotedFor() != request->candidate_id()) {
        response->set_vote_granted(false);
        return false;
    }
    
    // Check if candidate's log is at least as up-to-date as ours
    bool log_ok = (request->last_log_term() > state_.getLastLogTerm()) ||
                  (request->last_log_term() == state_.getLastLogTerm() &&
                   request->last_log_index() >= state_.getLastLogIndex());
    
    if (log_ok) {
        state_.setVotedFor(request->candidate_id());
        response->set_vote_granted(true);
        state_.resetElectionTimeout();
        return true;
    }
    
    response->set_vote_granted(false);
    return false;
}

bool LeaderElection::shouldBecomeCandidate() const {
    return state_.getState() == NodeState::FOLLOWER && 
           state_.isElectionTimeoutExpired();
}

std::future<bool> LeaderElection::requestVoteAsync(const std::string& peer_address,
                                                   const raft::RequestVoteRequest& request) {
    return std::async(std::launch::async, [this, peer_address, request]() {
        try {
            auto stub = createStub(peer_address);
            if (!stub) return false;
            
            raft::RequestVoteResponse response;
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + 
                                std::chrono::milliseconds(200));
            
            grpc::Status status = stub->RequestVote(&context, request, &response);
            
            if (status.ok() && response.vote_granted()) {
                // Update term if response has higher term
                if (response.term() > state_.getCurrentTerm()) {
                    state_.setCurrentTerm(response.term());
                    state_.setState(NodeState::FOLLOWER);
                }
                return true;
            }
        } catch (...) {
            // Peer unreachable
        }
        return false;
    });
}

std::unique_ptr<RaftService::Stub> LeaderElection::createStub(const std::string& peer_address) {
    auto channel = grpc::CreateChannel(peer_address, grpc::InsecureChannelCredentials());
    if (!channel) return nullptr;
    return RaftService::NewStub(channel);
}

} // namespace raft

