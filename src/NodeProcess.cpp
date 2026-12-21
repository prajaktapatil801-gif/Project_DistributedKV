#include "ProcessInternal.h"
#include "dkv/HashPartitioner.h"
#include "dkv/NodeStorage.h"
#include "dkv/RecordParser.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <exception>
#include <fstream>
#include <mutex>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

namespace dkv {
using namespace process_detail;

int runNodeProcess(const std::filesystem::path& configPath, std::size_t nodeId) {
#if defined(_WIN32)
    WinsockRuntime winsock;
#endif
    const auto config = Config::load(configPath);
    if (nodeId >= config.nodeCount) throw std::runtime_error("Node id is outside configured cluster");

    const auto nodePort = static_cast<unsigned>(config.basePort) + static_cast<unsigned>(nodeId);
    const auto coordinatorPort = nodePort + static_cast<unsigned>(config.nodeCount - nodeId);
    if (nodePort > 65535U || coordinatorPort > 65535U)
        throw std::runtime_error("Configured process port range exceeds 65535");

    auto peers = establishPeerConnections(config, nodeId);

    NodeStorage storage(nodeId);
    if (config.expectedKeysPerNode != 0) storage.reserve(config.expectedKeysPerNode);
    std::atomic<std::uint64_t> remoteReceived{0}, duplicateRows{0}, rejectedDuplicateRows{0};
    std::mutex receiverErrorMutex;
    std::exception_ptr receiverError;
    std::vector<std::thread> receivers;
    receivers.reserve(config.nodeCount > 0 ? config.nodeCount - 1U : 0U);
    try {
    for (std::size_t peerId = 0; peerId < config.nodeCount; ++peerId) {
        if (peerId == nodeId) continue;
        receivers.emplace_back([&, peerId] {
            try {
                for (;;) {
                    const auto frame = recvFrame(peers[peerId]->socket.get());
                    if (frame.source != peerId || frame.destination != nodeId)
                        throw std::runtime_error("Peer frame identity mismatch");
                    if (frame.type == MessageType::End) {
                        if (!frame.payload.empty()) throw std::runtime_error("Invalid peer EOS payload");
                        break;
                    }
                    if (frame.type != MessageType::Batch)
                        throw std::runtime_error("Unexpected peer message type");
                    auto records = decodeBatchWire(frame.payload, config);
                    for (const auto& record : records)
                        if (verificationOwner(record.key, config.nodeCount) != nodeId)
                            throw std::runtime_error("Received record violates node ownership");
                    remoteReceived.fetch_add(static_cast<std::uint64_t>(records.size()), std::memory_order_relaxed);
                    const auto results = storage.storeBatch(std::move(records), config.duplicatePolicy);
                    std::uint64_t batchDuplicates = 0;
                    std::uint64_t batchRejectedDuplicates = 0;
                    for (const auto result : results) {
                        if (result != StoreResult::Inserted) ++batchDuplicates;
                        if (result == StoreResult::RejectedDuplicate)
                            ++batchRejectedDuplicates;
                    }
                    duplicateRows.fetch_add(batchDuplicates, std::memory_order_relaxed);
                    rejectedDuplicateRows.fetch_add(batchRejectedDuplicates, std::memory_order_relaxed);
                }
            } catch (...) {
                shutdownSocket(peers[peerId]->socket.get());
                std::lock_guard<std::mutex> lock(receiverErrorMutex);
                if (!receiverError) receiverError = std::current_exception();
            }
        });
    }
    } catch (...) {
        for (const auto& peer : peers) if (peer) shutdownSocket(peer->socket.get());
        for (auto& receiver : receivers) if (receiver.joinable()) receiver.join();
        throw;
    }

    std::uint64_t inputRows = 0, parsedRows = 0, invalidRows = 0;
    std::uint64_t sentRows = 0, remoteSentRows = 0, routedToSelfRows = 0;
    std::uint64_t localDuplicateRows = 0, localRejectedDuplicateRows = 0;
    try {
    if (nodeId < config.nodes.size() && !config.nodes[nodeId].inputFile.empty()) {
        const auto& source = config.nodes[nodeId];
        std::ifstream file(source.inputFile, std::ios::binary);
        if (!file) throw std::runtime_error("Cannot open node input file: " + source.inputFile.string());
        const RecordParser parser(config);
        std::vector<std::vector<Record>> batches(config.nodeCount);
        const std::size_t frameOverhead = 64U + config.fields.size() * 4U;
        const std::size_t safeBatchSize = std::max<std::size_t>(1U,
            std::min(config.batchSize, static_cast<std::size_t>(kMaxFrameBytes) /
                (config.maxRecordBytes + frameOverhead)));
        auto flush = [&](std::size_t destination) {
            auto& batch = batches[destination];
            if (batch.empty()) return;
            const auto count = static_cast<std::uint64_t>(batch.size());
            if (destination == nodeId) {
                const auto results = storage.storeBatch(std::move(batch), config.duplicatePolicy);
                for (const auto result : results) {
                    if (result != StoreResult::Inserted) ++localDuplicateRows;
                    if (result == StoreResult::RejectedDuplicate) ++localRejectedDuplicateRows;
                }
                routedToSelfRows += count;
                batch.clear();
            } else {
                const auto payload = encodeBatchWire(batch);
                std::lock_guard<std::mutex> lock(peers[destination]->sendMutex);
                sendFrame(peers[destination]->socket.get(), MessageType::Batch,
                          static_cast<std::uint32_t>(nodeId), static_cast<std::uint32_t>(destination), payload);
                remoteSentRows += count;
                batch.clear();
            }
            sentRows += count;
        };
        BoundedLineReader reader(file);
        std::string line;
        std::uint64_t row = 0;
        bool oversized = false;
        while (reader.next(line, config.maxRecordBytes, oversized)) {
            ++row;
            ++inputRows;
            if (oversized) { ++invalidRows; continue; }
            Record record;
            try { record = parser.parse(line, makeVersion(nodeId, row)); }
            catch (const ParseError&) { ++invalidRows; continue; }
            ++parsedRows;
            const auto owner = HashPartitioner::owner(record.key, config.nodeCount);
            auto& batch = batches[owner];
            batch.push_back(std::move(record));
            if (batch.size() >= safeBatchSize) flush(owner);
        }
        if (file.bad()) throw std::runtime_error("Input read failed: " + source.inputFile.string());
        for (std::size_t destination = 0; destination < config.nodeCount; ++destination)
            flush(destination);
    }

    for (std::size_t peerId = 0; peerId < config.nodeCount; ++peerId) {
        if (peerId == nodeId) continue;
        std::lock_guard<std::mutex> lock(peers[peerId]->sendMutex);
        sendFrame(peers[peerId]->socket.get(), MessageType::End,
                  static_cast<std::uint32_t>(nodeId), static_cast<std::uint32_t>(peerId), {});
    }
    } catch (...) {
        for (const auto& peer : peers) if (peer) shutdownSocket(peer->socket.get());
        for (auto& receiver : receivers) if (receiver.joinable()) receiver.join();
        throw;
    }
    for (auto& receiver : receivers) if (receiver.joinable()) receiver.join();
    if (receiverError) std::rethrow_exception(receiverError);
    duplicateRows.fetch_add(localDuplicateRows, std::memory_order_relaxed);
    rejectedDuplicateRows.fetch_add(localRejectedDuplicateRows, std::memory_order_relaxed);

    auto coordinator = connectNode(static_cast<std::uint16_t>(coordinatorPort),
                                   config.socketTimeoutMs, [] { return true; });
    sendFrame(coordinator.get(), MessageType::AuditStart, static_cast<std::uint32_t>(nodeId),
              0xFFFFFFFFU, {});
    storage.visit([&](const std::string& key, const StoredRecord& stored) {
        Record record; record.key = key; record.fields = stored.fields; record.version = stored.version;
        sendFrame(coordinator.get(), MessageType::SnapshotRecord, static_cast<std::uint32_t>(nodeId),
                  0xFFFFFFFFU, encodeRecordWire(record));
    });
    std::vector<std::uint8_t> summary(88);
    put64(summary.data(), inputRows);
    put64(summary.data() + 8, parsedRows);
    put64(summary.data() + 16, invalidRows);
    put64(summary.data() + 24, sentRows);
    put64(summary.data() + 32, remoteSentRows);
    put64(summary.data() + 40, routedToSelfRows);
    put64(summary.data() + 48, remoteReceived.load());
    put64(summary.data() + 56, duplicateRows.load());
    put64(summary.data() + 64, rejectedDuplicateRows.load());
    put64(summary.data() + 72, static_cast<std::uint64_t>(storage.size()));
    put64(summary.data() + 80, processPeakRssBytes());
    sendFrame(coordinator.get(), MessageType::SnapshotEnd, static_cast<std::uint32_t>(nodeId),
              0xFFFFFFFFU, summary);
    return 0;
}

} // namespace dkv
