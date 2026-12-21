#pragma once

#include <cstdint>
#include <string>
#include <variant>
#include <vector>

namespace dkv {

using FieldValue = std::variant<std::string, std::int32_t>;

struct Record {
    std::string key;
    std::vector<FieldValue> fields;
    std::uint64_t version{0};
};

struct StoredRecord {
    std::vector<FieldValue> fields;
    std::uint64_t version{0};
};

enum class DuplicatePolicy {
    FirstWriteWins,
    LastWriteWins,
    Reject
};

enum class KeyType { 
	String, 
	Int32 
};

struct NodeStatistics {
    // Source records routed by this node (local plus remote), retained for compatibility.
    std::uint64_t sent{0};
    // Records actually transmitted to a different node.
    std::uint64_t remoteSent{0};
    // Records received from another node.
    std::uint64_t remoteReceived{0};
    // Records whose owner is this node and were routed locally.
    std::uint64_t storedLocally{0};
    // Source rows owned by this node and inserted without network transfer.
    std::uint64_t routedToSelf{0};
    std::uint64_t rejectedDuplicates{0};
    std::uint64_t processRssBytes{0};
    std::uint64_t received{0};
    std::uint64_t inserted{0};
    std::uint64_t duplicates{0};
};


struct LoadStatistics
{
    std::uint64_t inputRecords{ 0 };
    std::uint64_t parsedRecords{ 0 };
    std::uint64_t queuedRecords{ 0 };
    std::uint64_t insertedRecords{ 0 };
    std::uint64_t duplicateRecords{ 0 };
    std::uint64_t invalidRecords{ 0 };
    std::uint64_t rejectedDuplicateRecords{ 0 };
    std::uint64_t rejectedRecords{ 0 };
    std::uint64_t transferredRecords{ 0 };
    std::uint64_t processRssBytes{ 0 };

    std::vector<NodeStatistics> perNode;
};


} // namespace dkv
