// Linked against the pre-membership core by the durability crash workflow.
#include <exception>
#include <iostream>
#include <string_view>
#include <utility>

#include "chunkdb/chunk_store.hpp"

int main(int argc, char** argv) {
    if (argc != 2 && (argc != 3 || std::string_view(argv[2]) != "--allow-multiple-processes")) return 2;
    chunkdb::StoreConfig config;
    config.data_dir = argv[1];
    config.geometry_fields = 0U;
    config.allow_multiple_processes = argc == 3;
    try {
        chunkdb::ChunkStore store(std::move(config));
        return 0;
    } catch (const std::exception& error) {
        std::cerr << error.what() << '\n';
        return std::string_view(error.what()).find("catalog-owned table requires its checked directory admission") !=
            std::string_view::npos ? 1 : 2;
    }
}
