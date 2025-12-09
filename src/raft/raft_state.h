#pragma once

#include <string>
#include <vector>
#include <map>
#include <mutex>
#include <atomic>
#include <chrono>

namespace raft {

enum class NodeState {
    FOLLOWER,
    CANDIDATE,
    LEADER
};

struct LogEntry {
    int term;
    int index;
    std::string command;
    std::string key;
    std::string value;
    
    LogEntry(int t, int idx, const std::string& cmd, 
             const std::string& k, const std::string& v)
        : term(t), index(idx), command(cmd), key(k), value(v) {}
};

class RaftState {
public:
    RaftState(const std::string& node_id, const std::vector<std::string>& peers);
    
    // State accessors
    int getCurrentTerm() const { return current_term_; }
    void setCurrentTerm(int term);
    
    std::string getVotedFor() const { return voted_for_; }
    void setVotedFor(const std::string& candidate_id);
    
    NodeState getState() const { return state_; }
    void setState(NodeState state);
    
    std::string getNodeId() const { return node_id_; }
    
    // Log operations
    void appendLogEntry(const LogEntry& entry);
    const LogEntry& getLogEntry(int index) const;
    int getLastLogIndex() const;
    int getLastLogTerm() const;
    int getLogSize() const { return log_.size(); }
    void truncateLog(int from_index); // Truncate log from index onwards
    
    // Commit index
    int getCommitIndex() const { return commit_index_; }
    void setCommitIndex(int index);
    
    // Last applied index
    int getLastApplied() const { return last_applied_; }
    void setLastApplied(int index);
    
    // Next index and match index for each peer
    void setNextIndex(const std::string& peer, int index);
    int getNextIndex(const std::string& peer) const;
    void setMatchIndex(const std::string& peer, int index);
    int getMatchIndex(const std::string& peer) const;
    
    // Election timeout
    void resetElectionTimeout();
    bool isElectionTimeoutExpired() const;
    
    // Heartbeat
    void resetHeartbeatTimeout();
    bool isHeartbeatTimeoutExpired() const;
    
    // Peers
    const std::vector<std::string>& getPeers() const { return peers_; }
    int getQuorumSize() const { return (peers_.size() + 1) / 2 + 1; }
    
    // Thread safety
    std::mutex& getMutex() { return mutex_; }

private:
    std::string node_id_;
    std::vector<std::string> peers_;
    
    // Persistent state
    std::atomic<int> current_term_;
    std::string voted_for_;
    std::vector<LogEntry> log_;
    
    // Volatile state
    std::atomic<NodeState> state_;
    std::atomic<int> commit_index_;
    std::atomic<int> last_applied_;
    
    // Leader state
    std::map<std::string, int> next_index_;
    std::map<std::string, int> match_index_;
    
    // Timeouts
    std::chrono::steady_clock::time_point election_timeout_;
    std::chrono::steady_clock::time_point heartbeat_timeout_;
    
    mutable std::mutex mutex_;
    
    // Timeout durations (in milliseconds)
    static constexpr int ELECTION_TIMEOUT_MIN = 150;
    static constexpr int ELECTION_TIMEOUT_MAX = 300;
    static constexpr int HEARTBEAT_INTERVAL = 50;
};

} // namespace raft

