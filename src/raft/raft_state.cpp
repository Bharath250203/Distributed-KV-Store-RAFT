#include "raft_state.h"
#include <random>
#include <algorithm>
#include <chrono>
#include <stdexcept>

namespace raft {

RaftState::RaftState(const std::string& node_id, const std::vector<std::string>& peers)
    : node_id_(node_id), peers_(peers), current_term_(0), state_(NodeState::FOLLOWER),
      commit_index_(0), last_applied_(0) {
    resetElectionTimeout();
    resetHeartbeatTimeout();
    
    // Initialize next_index and match_index for each peer
    for (const auto& peer : peers_) {
        next_index_[peer] = 1;
        match_index_[peer] = 0;
    }
}

void RaftState::setCurrentTerm(int term) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (term > current_term_) {
        current_term_ = term;
        voted_for_.clear();
        state_ = NodeState::FOLLOWER;
    }
}

void RaftState::setVotedFor(const std::string& candidate_id) {
    std::lock_guard<std::mutex> lock(mutex_);
    voted_for_ = candidate_id;
}

void RaftState::setState(NodeState state) {
    std::lock_guard<std::mutex> lock(mutex_);
    state_ = state;
    if (state == NodeState::LEADER) {
        resetHeartbeatTimeout();
        // Reinitialize next_index and match_index
        int last_index = getLastLogIndex();
        for (const auto& peer : peers_) {
            next_index_[peer] = last_index + 1;
            match_index_[peer] = 0;
        }
    }
}

void RaftState::appendLogEntry(const LogEntry& entry) {
    std::lock_guard<std::mutex> lock(mutex_);
    log_.push_back(entry);
}

const LogEntry& RaftState::getLogEntry(int index) const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (index < 1 || index > static_cast<int>(log_.size())) {
        throw std::out_of_range("Log index out of range");
    }
    return log_[index - 1]; // Log is 1-indexed
}

int RaftState::getLastLogIndex() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return log_.size();
}

int RaftState::getLastLogTerm() const {
    std::lock_guard<std::mutex> lock(mutex_);
    if (log_.empty()) {
        return 0;
    }
    return log_.back().term;
}

void RaftState::truncateLog(int from_index) {
    std::lock_guard<std::mutex> lock(mutex_);
    if (from_index > 0 && from_index <= static_cast<int>(log_.size())) {
        log_.erase(log_.begin() + (from_index - 1), log_.end());
    }
}

void RaftState::setCommitIndex(int index) {
    std::lock_guard<std::mutex> lock(mutex_);
    commit_index_ = index;
}

void RaftState::setLastApplied(int index) {
    std::lock_guard<std::mutex> lock(mutex_);
    last_applied_ = index;
}

void RaftState::setNextIndex(const std::string& peer, int index) {
    std::lock_guard<std::mutex> lock(mutex_);
    next_index_[peer] = index;
}

int RaftState::getNextIndex(const std::string& peer) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = next_index_.find(peer);
    return (it != next_index_.end()) ? it->second : 1;
}

void RaftState::setMatchIndex(const std::string& peer, int index) {
    std::lock_guard<std::mutex> lock(mutex_);
    match_index_[peer] = index;
}

int RaftState::getMatchIndex(const std::string& peer) const {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = match_index_.find(peer);
    return (it != match_index_.end()) ? it->second : 0;
}

void RaftState::resetElectionTimeout() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> dis(ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX);
    int timeout_ms = dis(gen);
    election_timeout_ = std::chrono::steady_clock::now() + 
                       std::chrono::milliseconds(timeout_ms);
}

bool RaftState::isElectionTimeoutExpired() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return std::chrono::steady_clock::now() >= election_timeout_;
}

void RaftState::resetHeartbeatTimeout() {
    std::lock_guard<std::mutex> lock(mutex_);
    heartbeat_timeout_ = std::chrono::steady_clock::now() + 
                        std::chrono::milliseconds(HEARTBEAT_INTERVAL);
}

bool RaftState::isHeartbeatTimeoutExpired() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return std::chrono::steady_clock::now() >= heartbeat_timeout_;
}

} // namespace raft

