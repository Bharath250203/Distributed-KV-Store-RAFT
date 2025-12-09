#pragma once

#include "gen/raft.pb.h"
#include "gen/raft_grpc.pb.h"
#include "../raft/raft_node.h"
#include <grpcpp/grpcpp.h>

class RaftServiceImpl final : public raft::RaftService::Service {
public:
    RaftServiceImpl(raft::RaftNode* raft_node);
    
    grpc::Status RequestVote(grpc::ServerContext* context,
                            const raft::RequestVoteRequest* request,
                            raft::RequestVoteResponse* response) override;
    
    grpc::Status AppendEntries(grpc::ServerContext* context,
                              const raft::AppendEntriesRequest* request,
                              raft::AppendEntriesResponse* response) override;
    
    grpc::Status InstallSnapshot(grpc::ServerContext* context,
                                const raft::InstallSnapshotRequest* request,
                                raft::InstallSnapshotResponse* response) override;

private:
    raft::RaftNode* raft_node_;
};

