#include "server/kv_server.h"
#include <iostream>
#include <string>
#include <vector>
#include <csignal>
#include <cstdlib>

KVServer* g_server = nullptr;

void signalHandler(int signal) {
    if (g_server) {
        std::cout << "\nShutting down..." << std::endl;
        g_server->stop();
    }
    exit(0);
}

int main(int argc, char* argv[]) {
    if (argc < 3) {
        std::cerr << "Usage: " << argv[0] << " <node_id> <address> [peer1] [peer2] ..." << std::endl;
        std::cerr << "Example: " << argv[0] << " node1 localhost:50051 localhost:50052 localhost:50053" << std::endl;
        return 1;
    }
    
    std::string node_id = argv[1];
    std::string address = argv[2];
    std::vector<std::string> peer_addresses;
    
    for (int i = 3; i < argc; i++) {
        peer_addresses.push_back(argv[i]);
    }
    
    KVServer server(node_id, address, peer_addresses);
    g_server = &server;
    
    // Register signal handler
    std::signal(SIGINT, signalHandler);
    std::signal(SIGTERM, signalHandler);
    
    server.start();
    
    std::cout << "Press Ctrl+C to stop..." << std::endl;
    server.wait();
    
    server.stop();
    return 0;
}

