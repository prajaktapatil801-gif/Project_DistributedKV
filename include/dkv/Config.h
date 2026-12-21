#pragma once

#include "dkv/Types.h"

#include <cstddef>
#include <filesystem>
#include <string>
#include <vector>

namespace dkv {

enum class FieldType { String, Int32 };

struct FieldDefinition {
    std::string name;
    FieldType type{FieldType::String};
};

struct NodeConfig {
    std::size_t id{0};
    std::filesystem::path inputFile;
};

struct Config {
    std::size_t nodeCount{1};
    std::size_t queueCapacity{1024};
    std::size_t batchSize{64};
    std::size_t maxRecordBytes{1024 * 1024};
    std::uint16_t basePort{39000};
    std::uint32_t socketTimeoutMs{30000};
    std::size_t expectedKeysPerNode{0};
    DuplicatePolicy duplicatePolicy{DuplicatePolicy::LastWriteWins};
    KeyType keyType{KeyType::String};
    std::vector<FieldDefinition> fields;
    std::vector<NodeConfig> nodes;

    static Config load(const std::filesystem::path& path);
    void validate() const;
};

} // namespace dkv
