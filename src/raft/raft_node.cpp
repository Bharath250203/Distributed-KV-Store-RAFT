#include "raft_node.h"
#include "leader_election.h"
#include "log_replication.h"
#include <chrono>
#include <thread>
#include <iostream>
#include <algorithm>
#include <functional>

namespace raft {

RaftNode::RaftNode(const std::string& node_id,
                   const std::string& address,
                   const std::vector<std::string>& peer_addresses)
    : node_id_(node_id), address_(address), peer_addresses_(peer_addresses),
      state_(node_id, peer_addresses),
      leader_election_(std::make_unique<raft::LeaderElection>(state_)),
      log_replication_(std::make_unique<raft::LogReplication>(state_)),
      running_(false), state_machine_callback_(nullptr) {
}

RaftNode::~RaftNode() {
    stop();
}

void RaftNode::start() {
    running_ = true;
    raft_thread_ = std::thread(&RaftNode::raftLoop, this);
    std::cout << "RAFT node " << node_id_ << " started" << std::endl;
}

void RaftNode::stop() {
    running_ = false;
    if (raft_thread_.joinable()) {
        raft_thread_.join();
    }
}

bool RaftNode::appendEntry(const std::string& command,
                           const std::string& key,
                           const std::string& value) {
    if (!isLeader()) {
        return false;
    }
    return log_replication_->appendEntry(command, key, value);
}

void RaftNode::applyCommittedEntries() {
    std::lock_guard<std::mutex> lock(state_.getMutex());
    
    int last_applied = state_.getLastApplied();
    int commit_index = state_.getCommitIndex();
    
    // Apply entries from last_applied + 1 to commit_index
    for (int i = last_applied + 1; i <= commit_index; i++) {
        if (i > 0 && i <= state_.getLastLogIndex()) {
            const auto& entry = state_.getLogEntry(i);
            // Apply to state machine via callback
            if (state_machine_callback_) {
                state_machine_callback_(entry.command, entry.key, entry.value);
            }
            state_.setLastApplied(i);
        }
    }
}

void RaftNode::setStateMachineCallback(std::function<void(const std::string&, const std::string&, const std::string&)> callback) {
    state_machine_callback_ = callback;
}

void RaftNode::raftLoop() {
    while (running_) {
        switch (state_.getState()) {
            case NodeState::FOLLOWER:
                handleFollowerState();
                break;
            case NodeState::CANDIDATE:
                handleCandidateState();
                break;
            case NodeState::LEADER:
                handleLeaderState();
                break;
        }
        
        // Apply committed entries
        applyCommittedEntries();
        
        // Small sleep to prevent busy waiting
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
}

void RaftNode::handleFollowerState() {
    if (state_.isElectionTimeoutExpired()) {
        // Become candidate and start election
        state_.setState(NodeState::CANDIDATE);
        leader_election_->startElection();
    }
}

void RaftNode::handleCandidateState() {
    if (leader_election_->shouldBecomeCandidate() || 
        state_.getState() == NodeState::CANDIDATE) {
        bool won = leader_election_->startElection();
        if (won) {
            state_.setState(NodeState::LEADER);
            std::cout << "Node " << node_id_ << " became leader" << std::endl;
        } else if (state_.isElectionTimeoutExpired()) {
            // Election timeout, start new election
            state_.resetElectionTimeout();
        }
    }
}

void RaftNode::handleLeaderState() {
    // Send heartbeats
    if (state_.isHeartbeatTimeoutExpired()) {
        log_replication_->sendHeartbeat();
        state_.resetHeartbeatTimeout();
    }
    
    // Replicate pending entries
    log_replication_->replicateToFollowers();
}

} // namespace raft

