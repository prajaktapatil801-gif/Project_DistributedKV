#pragma once

#include "NodeStorage.h"
#include "Types.h"
#include "ITransport.h"
#include "Config.h"

#include <condition_variable>
#include <cstddef>
#include <deque>
#include <memory>
#include <atomic>
#include <thread>
#include <mutex>
#include <vector>
#include <exception>
#include <span>

namespace dkv {

    class MockTransport : public ITransport
    {
    public:
        MockTransport(std::vector<std::shared_ptr<NodeStorage>>& nodes, const std::vector<FieldDefinition>& schema,
                  std::size_t queueCapacity, DuplicatePolicy policy);

        ~MockTransport() override;

        bool connect(std::size_t nodeId) override;

        virtual bool send(
            std::size_t destination,
            std::vector<std::uint8_t>& bytes) override;

        virtual bool recv(
            std::size_t nodeId,
            std::vector<std::uint8_t>& bytes) override;

    void close() override;
    std::vector<NodeStatistics> statistics() const;
    void recordSent(std::size_t sourceNode, std::uint64_t records, bool remote);
    std::uint64_t duplicateCount() const noexcept;
    std::uint64_t rejectedDuplicateCount() const noexcept;

private:
    struct Inbox 
    { 
        std::deque<std::vector<std::uint8_t>> frames; 
        std::mutex mutex; std::condition_variable notEmpty, notFull; 
        bool closed{false}; 
        bool connected{false}; 
    };
    void receiverLoop(std::size_t nodeId);
    Record decode(std::span<const std::uint8_t> bytes) const;
    std::vector<std::shared_ptr<NodeStorage>>& nodes_;
    const std::vector<FieldDefinition>& schema_;
    const std::size_t queueCapacity_;
    const DuplicatePolicy policy_;
    std::vector<std::unique_ptr<Inbox>> inboxes_;
    std::vector<std::thread> receivers_;
    mutable std::mutex errorMutex_;
    std::exception_ptr workerError_;
    std::vector<NodeStatistics> stats_;
    mutable std::mutex statsMutex_;
    std::atomic<std::uint64_t> duplicates_{0}, rejectedDuplicates_{0};
};
std::vector<std::uint8_t> encodeRecord(const Record& record);
std::vector<std::uint8_t> encodeBatch(const std::vector<Record>& records);
}
