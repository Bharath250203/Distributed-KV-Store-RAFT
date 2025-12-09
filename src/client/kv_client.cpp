#include "kv_client.h"
#include <grpcpp/create_channel.h>
#include <grpcpp/security/credentials.h>
#include <chrono>
#include <iostream>

KVClient::KVClient(const std::string& server_address)
    : server_address_(server_address) {
    createStub();
}

void KVClient::createStub() {
    channel_ = grpc::CreateChannel(server_address_, grpc::InsecureChannelCredentials());
    stub_ = kvstore::KeyValueService::NewStub(channel_);
}

bool KVClient::get(const std::string& key, std::string& value) {
    kvstore::GetRequest request;
    request.set_key(key);
    
    kvstore::GetResponse response;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
    
    grpc::Status status = stub_->Get(&context, request, &response);
    
    if (status.ok() && response.found()) {
        value = response.value();
        return true;
    }
    return false;
}

bool KVClient::set(const std::string& key, const std::string& value) {
    kvstore::SetRequest request;
    request.set_key(key);
    request.set_value(value);
    
    kvstore::SetResponse response;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
    
    grpc::Status status = stub_->Set(&context, request, &response);
    
    return status.ok() && response.success();
}

bool KVClient::remove(const std::string& key) {
    kvstore::DeleteRequest request;
    request.set_key(key);
    
    kvstore::DeleteResponse response;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
    
    grpc::Status status = stub_->Delete(&context, request, &response);
    
    return status.ok() && response.success();
}

bool KVClient::exists(const std::string& key) {
    kvstore::ExistsRequest request;
    request.set_key(key);
    
    kvstore::ExistsResponse response;
    grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(5));
    
    grpc::Status status = stub_->Exists(&context, request, &response);
    
    return status.ok() && response.exists();
}

