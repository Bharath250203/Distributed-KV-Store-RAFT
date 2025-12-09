#include "kv_client.h"
#include <iostream>
#include <string>
#include <cstring>

void printUsage(const char* program_name) {
    std::cout << "Usage: " << program_name << " --server <address> <command> [args]" << std::endl;
    std::cout << "Commands:" << std::endl;
    std::cout << "  get <key>        - Get value for key" << std::endl;
    std::cout << "  set <key> <val>  - Set key-value pair" << std::endl;
    std::cout << "  delete <key>     - Delete key" << std::endl;
    std::cout << "  exists <key>     - Check if key exists" << std::endl;
}

int main(int argc, char* argv[]) {
    if (argc < 4) {
        printUsage(argv[0]);
        return 1;
    }
    
    std::string server_address;
    if (std::string(argv[1]) != "--server") {
        printUsage(argv[0]);
        return 1;
    }
    server_address = argv[2];
    
    std::string command = argv[3];
    KVClient client(server_address);
    
    if (command == "get") {
        if (argc < 5) {
            std::cerr << "Error: get requires a key" << std::endl;
            return 1;
        }
        std::string key = argv[4];
        std::string value;
        if (client.get(key, value)) {
            std::cout << value << std::endl;
        } else {
            std::cerr << "Key not found" << std::endl;
            return 1;
        }
    } else if (command == "set") {
        if (argc < 6) {
            std::cerr << "Error: set requires key and value" << std::endl;
            return 1;
        }
        std::string key = argv[4];
        std::string value = argv[5];
        if (client.set(key, value)) {
            std::cout << "OK" << std::endl;
        } else {
            std::cerr << "Failed to set key" << std::endl;
            return 1;
        }
    } else if (command == "delete") {
        if (argc < 5) {
            std::cerr << "Error: delete requires a key" << std::endl;
            return 1;
        }
        std::string key = argv[4];
        if (client.remove(key)) {
            std::cout << "OK" << std::endl;
        } else {
            std::cerr << "Failed to delete key" << std::endl;
            return 1;
        }
    } else if (command == "exists") {
        if (argc < 5) {
            std::cerr << "Error: exists requires a key" << std::endl;
            return 1;
        }
        std::string key = argv[4];
        if (client.exists(key)) {
            std::cout << "true" << std::endl;
        } else {
            std::cout << "false" << std::endl;
        }
    } else {
        std::cerr << "Unknown command: " << command << std::endl;
        printUsage(argv[0]);
        return 1;
    }
    
    return 0;
}

