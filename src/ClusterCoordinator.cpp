#include "ProcessInternal.h"
#include "dkv/HashPartitioner.h"

#include <chrono>
#include <fstream>
#include <memory>
#include <stdexcept>
#include <unordered_map>
#include <vector>

namespace dkv {
using namespace process_detail;

LoadStatistics runProcessCluster(const Config& config, const std::filesystem::path& configPath,
                                 const std::filesystem::path& nodeExecutable) {
#if defined(_WIN32)
    WinsockRuntime winsock;
#endif
    if (config.nodeCount == 0 || config.nodeCount > 5) throw std::runtime_error("Process cluster supports 1..5 nodes");
    const auto auditPort = static_cast<unsigned>(config.basePort) + static_cast<unsigned>(config.nodeCount);
    if (auditPort > 65535U) throw std::runtime_error("Coordinator audit port exceeds 65535");
    auto auditListener = createListener(static_cast<std::uint16_t>(auditPort), static_cast<int>(config.nodeCount));

    std::vector<std::unique_ptr<ChildProcess>> children;
    children.reserve(config.nodeCount);
    const auto absoluteConfig = std::filesystem::absolute(configPath).wstring();
    const auto absoluteNode = std::filesystem::absolute(nodeExecutable).wstring();
    for (std::size_t id = 0; id < config.nodeCount; ++id) {
#if defined(_WIN32)
        const auto command = quoteArg(absoluteNode) + L" --node " + quoteArg(absoluteConfig) + L" " + std::to_wstring(id);
        children.push_back(std::make_unique<ChildProcess>(command));
#else
        children.push_back(std::make_unique<ChildProcess>(std::filesystem::absolute(nodeExecutable).string(),
            std::filesystem::absolute(configPath).string(), std::to_string(id)));
#endif
    }

    struct Expected { std::uint64_t version; std::vector<FieldValue> fields; };
    std::vector<std::unordered_map<std::string, Expected>> expected(config.nodeCount);
    for (const auto& source : config.nodes) {
        if (source.inputFile.empty()) continue;
        std::ifstream file(source.inputFile, std::ios::binary);
        if (!file) throw std::runtime_error("Cannot reopen input for verification: " + source.inputFile.string());
        std::string line;
        std::uint64_t row = 0;
        bool oversized = false;
        BoundedLineReader verifierReader(file);
        while (verifierReader.next(line, config.maxRecordBytes, oversized)) {
            ++row;
            if (oversized) continue;
            Record record;
            if (!parseExpectedRecord(line, config, makeVersion(source.id, row), record)) continue;
            const auto owner = verificationOwner(record.key, config.nodeCount);
            auto& table = expected[owner];
            const auto found = table.find(record.key);
            if (found == table.end()) {
                table.emplace(record.key, Expected{record.version, std::move(record.fields)});
            } else {
                bool replace = false;
                if (config.duplicatePolicy == DuplicatePolicy::LastWriteWins)
                    replace = record.version > found->second.version ||
                        (record.version == found->second.version && record.fields < found->second.fields);
                else
                    replace = record.version < found->second.version ||
                        (record.version == found->second.version && record.fields < found->second.fields);
                if (replace) found->second = Expected{record.version, std::move(record.fields)};
            }
        }
        if (file.bad()) throw std::runtime_error("Verification reread failed");
    }

    LoadStatistics stats;
    stats.perNode.resize(config.nodeCount);
    std::vector<bool> seenNode(config.nodeCount, false);
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(120);
    std::size_t audited = 0;
    while (audited < config.nodeCount) {
        if (std::chrono::steady_clock::now() >= deadline)
            throw std::runtime_error("Timed out waiting for node audit streams");
        if (!waitReadable(auditListener.get(), 1000U)) {
            for (std::size_t id = 0; id < config.nodeCount; ++id)
                if (!seenNode[id] && !children[id]->running())
                    throw std::runtime_error("Node process exited before completing its audit: " + std::to_string(id));
            continue;
        }
        SocketGuard connection(::accept(auditListener.get(), nullptr, nullptr));
        if (!connection) throw std::runtime_error("Coordinator failed to accept node audit connection");
        setTimeouts(connection.get(), config.socketTimeoutMs);
        const auto hello = recvFrame(connection.get());
        if (hello.type != MessageType::AuditStart || hello.source >= config.nodeCount ||
            hello.destination != 0xFFFFFFFFU || !hello.payload.empty() || seenNode[hello.source])
            throw std::runtime_error("Invalid node audit handshake");
        const auto nodeId = static_cast<std::size_t>(hello.source);
        auto& nodeStats = stats.perNode[nodeId];
        std::uint64_t actualRecords = 0;
        for (;;) {
            const auto frame = recvFrame(connection.get());
            if (frame.source != nodeId || frame.destination != 0xFFFFFFFFU)
                throw std::runtime_error("Invalid node audit response identity");
            if (frame.type == MessageType::SnapshotRecord) {
                auto record = decodeRecordWire(frame.payload, config);
                if (verificationOwner(record.key, config.nodeCount) != nodeId)
                    throw std::runtime_error("Ownership audit failed: key stored on wrong node");
                auto& table = expected[nodeId];
                const auto found = table.find(record.key);
                if (found == table.end() || found->second.version != record.version ||
                    found->second.fields != record.fields)
                    throw std::runtime_error("Exact verification failed: unexpected or incorrect record on node " + std::to_string(nodeId));
                table.erase(found);
                ++actualRecords;
            } else if (frame.type == MessageType::SnapshotEnd) {
                if (frame.payload.size() != 88U || !expected[nodeId].empty())
                    throw std::runtime_error("Exact verification failed: missing records on node " + std::to_string(nodeId));
                stats.inputRecords += get64(frame.payload.data());
                stats.parsedRecords += get64(frame.payload.data() + 8);
                stats.invalidRecords += get64(frame.payload.data() + 16);
                nodeStats.sent = get64(frame.payload.data() + 24);
                nodeStats.remoteSent = get64(frame.payload.data() + 32);
                nodeStats.routedToSelf = get64(frame.payload.data() + 40);
                nodeStats.storedLocally = nodeStats.routedToSelf;
                nodeStats.remoteReceived = get64(frame.payload.data() + 48);
                nodeStats.received = nodeStats.remoteReceived;
                nodeStats.duplicates = get64(frame.payload.data() + 56);
                nodeStats.rejectedDuplicates = get64(frame.payload.data() + 64);
                nodeStats.inserted = get64(frame.payload.data() + 72);
                nodeStats.processRssBytes = get64(frame.payload.data() + 80);
                if (nodeStats.inserted != actualRecords)
                    throw std::runtime_error("Node audit count mismatch");
                stats.queuedRecords += nodeStats.sent;
                stats.transferredRecords += nodeStats.remoteSent;
                stats.duplicateRecords += nodeStats.duplicates;
                stats.rejectedDuplicateRecords += nodeStats.rejectedDuplicates;
                stats.insertedRecords += nodeStats.inserted;
                seenNode[nodeId] = true;
                ++audited;
                break;
            } else {
                throw std::runtime_error("Unexpected node audit message");
            }
        }
    }
    for (const auto& table : expected)
        if (!table.empty()) throw std::runtime_error("Exact verification failed: expected records remain");
    stats.rejectedRecords = stats.invalidRecords + stats.rejectedDuplicateRecords;
    stats.processRssBytes = processPeakRssBytes();
    return stats;
}

} // namespace dkv
