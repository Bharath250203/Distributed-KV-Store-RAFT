#include "log_replication.h"
#include <grpcpp/create_channel.h>
#include <algorithm>
#include <iostream>
#include <thread>
#include <chrono>

namespace raft {

LogReplication::LogReplication(RaftState& state) : state_(state) {}

bool LogReplication::appendEntry(const std::string& command,
                                 const std::string& key,
                                 const std::string& value) {
    std::lock_guard<std::mutex> lock(state_.getMutex());
    
    if (state_.getState() != NodeState::LEADER) {
        return false;
    }
    
    // Create log entry
    int new_index = state_.getLastLogIndex() + 1;
    LogEntry entry(state_.getCurrentTerm(), new_index, command, key, value);
    
    // Append to local log
    state_.appendLogEntry(entry);
    
    // Queue for async replication
    {
        std::lock_guard<std::mutex> pending_lock(pending_mutex_);
        pending_entries_.push(entry);
    }
    
    // Start async replication (non-blocking)
    std::thread([this]() {
        replicateToFollowers();
    }).detach();
    
    return true;
}

bool LogReplication::handleAppendEntries(const raft::AppendEntriesRequest* request,
                                         raft::AppendEntriesResponse* response) {
    std::lock_guard<std::mutex> lock(state_.getMutex());
    
    response->set_term(state_.getCurrentTerm());
    
    // If request term is less than current term, reject
    if (request->term() < state_.getCurrentTerm()) {
        response->set_success(false);
        return false;
    }
    
    // If request term is greater, update term and become follower
    if (request->term() > state_.getCurrentTerm()) {
        state_.setCurrentTerm(request->term());
        state_.setState(NodeState::FOLLOWER);
    }
    
    // Reset election timeout (we heard from leader)
    state_.resetElectionTimeout();
    
    // Check if previous log entry matches
    if (request->prev_log_index() > 0) {
        if (request->prev_log_index() > state_.getLastLogIndex()) {
            response->set_success(false);
            response->set_next_index(state_.getLastLogIndex() + 1);
            return false;
        }
        // Check term matches
        if (state_.getLogEntry(request->prev_log_index()).term != request->prev_log_term()) {
            response->set_success(false);
            response->set_next_index(state_.getLastLogIndex() + 1);
            return false;
        }
    }
    
    // Append new entries
    int last_index = request->prev_log_index();
    bool truncated = false;
    
    for (const auto& entry : request->entries()) {
        last_index++;
        
        // If entry already exists but with different term, truncate and replace
        if (last_index <= state_.getLastLogIndex()) {
            if (state_.getLogEntry(last_index).term != entry.term()) {
                // Truncate log from this point
                state_.truncateLog(last_index);
                truncated = true;
            } else {
                continue; // Entry already matches, skip
            }
        }
        
        // Append new entry
        LogEntry log_entry(entry.term(), entry.index(), entry.command(), 
                          entry.key(), entry.value());
        state_.appendLogEntry(log_entry);
    }
    
    // Update commit index
    if (request->leader_commit() > state_.getCommitIndex()) {
        int new_commit = std::min(request->leader_commit(), state_.getLastLogIndex());
        state_.setCommitIndex(new_commit);
    }
    
    response->set_success(true);
    response->set_next_index(state_.getLastLogIndex() + 1);
    return true;
}

void LogReplication::replicateToFollowers() {
    std::vector<std::future<bool>> futures;
    
    for (const auto& peer : state_.getPeers()) {
        int next_index = state_.getNextIndex(peer);
        futures.push_back(replicateToPeerAsync(peer, next_index));
    }
    
    // Wait for majority (async, non-blocking for throughput)
    int success_count = 0;
    int quorum = state_.getQuorumSize();
    
    for (auto& future : futures) {
        if (future.wait_for(std::chrono::milliseconds(100)) == std::future_status::ready) {
            if (future.get()) {
                success_count++;
            }
        }
    }
    
    // Update commit index if majority replicated
    if (success_count + 1 >= quorum) { // +1 for leader
        updateCommitIndex();
    }
}

void LogReplication::sendHeartbeat() {
    std::lock_guard<std::mutex> lock(state_.getMutex());
    
    if (state_.getState() != NodeState::LEADER) {
        return;
    }
    
    // Send empty append entries as heartbeat
    for (const auto& peer : state_.getPeers()) {
        int next_index = state_.getNextIndex(peer);
            raft::AppendEntriesRequest request = createAppendEntriesRequest(peer, next_index);
            
            std::thread([this, peer, request]() {
                auto stub = createStub(peer);
                if (!stub) return;
                
                raft::AppendEntriesResponse response;
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + 
                                std::chrono::milliseconds(50));
            
            stub->AppendEntries(&context, request, &response);
            
            // Update next_index based on response
            if (response.success()) {
                state_.setNextIndex(peer, response.next_index());
                state_.setMatchIndex(peer, response.next_index() - 1);
            } else {
                if (response.term() > state_.getCurrentTerm()) {
                    state_.setCurrentTerm(response.term());
                    state_.setState(NodeState::FOLLOWER);
                } else {
                    // Decrement next_index for retry
                    int current = state_.getNextIndex(peer);
                    state_.setNextIndex(peer, std::max(1, current - 1));
                }
            }
        }).detach();
    }
}

void LogReplication::updateCommitIndex() {
    std::lock_guard<std::mutex> lock(state_.getMutex());
    
    if (state_.getState() != NodeState::LEADER) {
        return;
    }
    
    // Find the highest index replicated to majority
    std::vector<int> match_indices;
    match_indices.push_back(state_.getLastLogIndex()); // Leader's index
    
    for (const auto& peer : state_.getPeers()) {
        match_indices.push_back(state_.getMatchIndex(peer));
    }
    
    std::sort(match_indices.rbegin(), match_indices.rend());
    int quorum_index = match_indices[state_.getQuorumSize() - 1];
    
    // Only commit entries from current term
    if (quorum_index > state_.getCommitIndex() && 
        quorum_index <= state_.getLastLogIndex()) {
        if (state_.getLogEntry(quorum_index).term == state_.getCurrentTerm()) {
            state_.setCommitIndex(quorum_index);
        }
    }
}

std::future<bool> LogReplication::replicateToPeerAsync(const std::string& peer_address,
                                                       int next_index) {
    return std::async(std::launch::async, [this, peer_address, next_index]() {
        try {
            auto stub = createStub(peer_address);
            if (!stub) return false;
            
            raft::AppendEntriesRequest request = createAppendEntriesRequest(peer_address, next_index);
            raft::AppendEntriesResponse response;
            grpc::ClientContext context;
            context.set_deadline(std::chrono::system_clock::now() + 
                                std::chrono::milliseconds(200));
            
            grpc::Status status = stub->AppendEntries(&context, request, &response);
            
            if (status.ok() && response.success()) {
                state_.setNextIndex(peer_address, response.next_index());
                state_.setMatchIndex(peer_address, response.next_index() - 1);
                return true;
            } else if (response.term() > state_.getCurrentTerm()) {
                state_.setCurrentTerm(response.term());
                state_.setState(NodeState::FOLLOWER);
            }
        } catch (...) {
            // Peer unreachable
        }
        return false;
    });
}

raft::AppendEntriesRequest LogReplication::createAppendEntriesRequest(const std::string& peer,
                                                                       int next_index) {
    raft::AppendEntriesRequest request;
    request.set_term(state_.getCurrentTerm());
    request.set_leader_id(state_.getNodeId());
    request.set_leader_commit(state_.getCommitIndex());
    
    int prev_index = next_index - 1;
    request.set_prev_log_index(prev_index);
    
    if (prev_index > 0 && prev_index <= state_.getLastLogIndex()) {
        const auto& prev_entry = state_.getLogEntry(prev_index);
        request.set_prev_log_term(prev_entry.term);
    } else {
        request.set_prev_log_term(0);
    }
    
    // Add entries from next_index onwards
    for (int i = next_index; i <= state_.getLastLogIndex(); i++) {
        const auto& entry = state_.getLogEntry(i);
        auto* log_entry = request.add_entries();
        log_entry->set_term(entry.term);
        log_entry->set_index(entry.index);
        log_entry->set_command(entry.command);
        log_entry->set_key(entry.key);
        log_entry->set_value(entry.value);
    }
    
    return request;
}

std::unique_ptr<RaftService::Stub> LogReplication::createStub(const std::string& peer_address) {
    auto channel = grpc::CreateChannel(peer_address, grpc::InsecureChannelCredentials());
    if (!channel) return nullptr;
    return RaftService::NewStub(channel);
}

} // namespace raft

