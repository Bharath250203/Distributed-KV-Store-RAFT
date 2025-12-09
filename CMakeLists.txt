cmake_minimum_required(VERSION 3.10)
project(DistributedKVStore VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Find packages
find_package(Protobuf REQUIRED)
find_package(gRPC REQUIRED)
find_package(Threads REQUIRED)

# Include directories
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/src)
include_directories(${CMAKE_CURRENT_BINARY_DIR}/gen)

# Protocol buffer generation
set(PROTO_FILES
    proto/kvstore.proto
    proto/raft.proto
)

# Generate protobuf and gRPC files
set(PROTO_SRCS)
set(PROTO_HDRS)
set(GRPC_SRCS)
set(GRPC_HDRS)

foreach(proto_file ${PROTO_FILES})
    get_filename_component(proto_name ${proto_file} NAME_WE)
    get_filename_component(proto_path ${proto_file} PATH)
    
    set(proto_src "${CMAKE_CURRENT_BINARY_DIR}/gen/${proto_name}.pb.cc")
    set(proto_hdr "${CMAKE_CURRENT_BINARY_DIR}/gen/${proto_name}.pb.h")
    set(grpc_src "${CMAKE_CURRENT_BINARY_DIR}/gen/${proto_name}_grpc.pb.cc")
    set(grpc_hdr "${CMAKE_CURRENT_BINARY_DIR}/gen/${proto_name}_grpc.pb.h")
    
    list(APPEND PROTO_SRCS ${proto_src})
    list(APPEND PROTO_HDRS ${proto_hdr})
    list(APPEND GRPC_SRCS ${grpc_src})
    list(APPEND GRPC_HDRS ${grpc_hdr})
    
    add_custom_command(
        OUTPUT ${proto_src} ${proto_hdr} ${grpc_src} ${grpc_hdr}
        COMMAND protobuf::protoc
        ARGS --cpp_out=${CMAKE_CURRENT_BINARY_DIR}/gen
             --grpc_out=${CMAKE_CURRENT_BINARY_DIR}/gen
             --plugin=protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>
             -I${CMAKE_CURRENT_SOURCE_DIR}/proto
             ${CMAKE_CURRENT_SOURCE_DIR}/${proto_file}
        DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/${proto_file}
    )
endforeach()

# Source files
set(SERVER_SRCS
    src/main.cpp
    src/server/kv_server.cpp
    src/raft/raft_node.cpp
    src/raft/raft_state.cpp
    src/raft/leader_election.cpp
    src/raft/log_replication.cpp
    src/sharding/consistent_hash.cpp
    src/sharding/shard_manager.cpp
    src/storage/kv_store.cpp
    src/grpc/raft_service_impl.cpp
    src/grpc/kv_service_impl.cpp
)

set(CLIENT_SRCS
    src/client/kv_client.cpp
    src/client/client_main.cpp
)

# Server executable
add_executable(kv_server ${SERVER_SRCS} ${PROTO_SRCS} ${GRPC_SRCS})
target_link_libraries(kv_server
    gRPC::grpc++
    protobuf::libprotobuf
    Threads::Threads
)

# Client executable
add_executable(kv_client ${CLIENT_SRCS} ${PROTO_SRCS} ${GRPC_SRCS})
target_link_libraries(kv_client
    gRPC::grpc++
    protobuf::libprotobuf
    Threads::Threads
)

# Include generated headers
target_include_directories(kv_server PRIVATE ${CMAKE_CURRENT_BINARY_DIR}/gen)
target_include_directories(kv_client PRIVATE ${CMAKE_CURRENT_BINARY_DIR}/gen)

