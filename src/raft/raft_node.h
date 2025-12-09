#pragma once

#include "raft_state.h"
#include <string>
#include <vector>
#include <thread>
#include <atomic>
#include <functional>

// Forward declarations
namespace raft {
    class LeaderElection;
    class LogReplication;
}

namespace raft {

class RaftNode {
public:
    RaftNode(const std::string& node_id, 
             const std::string& address,
             const std::vector<std::string>& peer_addresses);
    
    ~RaftNode();
    
    // Start the RAFT node
    void start();
    
    // Stop the RAFT node
    void stop();
    
    // Apply committed entries to state machine
    void applyCommittedEntries();
    
    // Set callback for applying entries to state machine
    void setStateMachineCallback(std::function<void(const std::string&, const std::string&, const std::string&)> callback);
    
    // Get current state
    NodeState getNodeState() const { return state_.getState(); }
    bool isLeader() const { return state_.getState() == NodeState::LEADER; }
    
    // Append entry (only works if leader)
    bool appendEntry(const std::string& command,
                    const std::string& key,
                    const std::string& value);
    
    RaftState& getRaftState() { return state_; }
    raft::LogReplication& getLogReplication() { return log_replication_; }

private:
    std::string node_id_;
    std::string address_;
    std::vector<std::string> peer_addresses_;
    
    RaftState state_;
    std::unique_ptr<raft::LeaderElection> leader_election_;
    std::unique_ptr<raft::LogReplication> log_replication_;
    
    std::atomic<bool> running_;
    std::thread raft_thread_;
    std::function<void(const std::string&, const std::string&, const std::string&)> state_machine_callback_;
    
    // Main RAFT loop
    void raftLoop();
    
    // Handle state transitions
    void handleFollowerState();
    void handleCandidateState();
    void handleLeaderState();
};

} // namespace raft

