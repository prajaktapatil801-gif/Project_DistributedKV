
#pragma once

#include "dkv/Types.h"

#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <vector>
#include <utility>
#include <functional>
#include <string>
#include <unordered_map>

namespace dkv
{

    enum class StoreResult
    {
        Inserted,
        Updated,
        DuplicateIgnored,
        RejectedDuplicate
    };

    class NodeStorage final
    {
    public:
        explicit NodeStorage(std::size_t nodeId) noexcept;

        StoreResult store(
            Record record,
            DuplicatePolicy policy);

        std::vector<StoreResult> storeBatch(
            std::vector<Record> records,
            DuplicatePolicy policy);

        // Reserve hash-table capacity before bulk ingestion.
        void reserve(std::size_t expectedRecords);

        std::optional<StoredRecord> get(
            const std::string& key) const;

        std::size_t size() const;

        template <typename Visitor>
        void visit(const Visitor& visitor) const
        {
            std::lock_guard<std::mutex> lock(mutex_);
            for (const auto& entry : records_)
            {
                visitor(entry.first, entry.second);
            }
        }

        bool contains(const std::string& key) const;

        bool verifyOwnership(std::size_t nodeCount) const;

        std::uint64_t estimatedPayloadBytes() const;

        std::uint64_t keyDigest() const;

        std::size_t nodeId() const noexcept;

    private:
        StoreResult storeUnlocked(Record record, DuplicatePolicy policy);

        std::size_t nodeId_;

        mutable std::mutex mutex_;

        std::unordered_map<std::string, StoredRecord> records_;
    };

} // namespace dkv
