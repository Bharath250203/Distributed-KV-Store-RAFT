#pragma once

#include "gen/kvstore.pb.h"
#include "gen/kvstore_grpc.pb.h"
#include <grpcpp/grpcpp.h>
#include <memory>
#include <string>

class KVClient {
public:
    KVClient(const std::string& server_address);
    
    bool get(const std::string& key, std::string& value);
    bool set(const std::string& key, const std::string& value);
    bool remove(const std::string& key);
    bool exists(const std::string& key);

private:
    std::string server_address_;
    std::shared_ptr<grpc::Channel> channel_;
    std::unique_ptr<kvstore::KeyValueService::Stub> stub_;
    
    void createStub();
};

