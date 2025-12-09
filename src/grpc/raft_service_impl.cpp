#include "raft_service_impl.h"
#include "../raft/raft_node.h"
#include "../raft/leader_election.h"
#include "../raft/log_replication.h"

RaftServiceImpl::RaftServiceImpl(raft::RaftNode* raft_node)
    : raft_node_(raft_node) {}

grpc::Status RaftServiceImpl::RequestVote(grpc::ServerContext* context,
                                          const raft::RequestVoteRequest* request,
                                          raft::RequestVoteResponse* response) {
    // Handle vote request directly using the request object
    raft::LeaderElection election(raft_node_->getRaftState());
    bool granted = election.handleVoteRequest(request, response);
    
    return grpc::Status::OK;
}

grpc::Status RaftServiceImpl::AppendEntries(grpc::ServerContext* context,
                                            const raft::AppendEntriesRequest* request,
                                            raft::AppendEntriesResponse* response) {
    // Handle append entries directly
    raft::LogReplication replication(raft_node_->getRaftState());
    bool success = replication.handleAppendEntries(request, response);
    
    return grpc::Status::OK;
}

grpc::Status RaftServiceImpl::InstallSnapshot(grpc::ServerContext* context,
                                              const raft::InstallSnapshotRequest* request,
                                              raft::InstallSnapshotResponse* response) {
    // Snapshot installation (simplified for now)
    response->set_term(raft_node_->getRaftState().getCurrentTerm());
    return grpc::Status::OK;
}

