
#include "dkv/NodeStorage.h"
#include "dkv/HashPartitioner.h"

#include <cstdint>
#include <mutex>
#include <utility>
#include <variant>

namespace dkv
{

    NodeStorage::NodeStorage(std::size_t nodeId) noexcept
        : nodeId_(nodeId)
    {
    }

    StoreResult NodeStorage::store(Record record, DuplicatePolicy policy)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        return storeUnlocked(std::move(record), policy);
    }

    std::vector<StoreResult> NodeStorage::storeBatch(
        std::vector<Record> records, DuplicatePolicy policy)
    {
        std::lock_guard<std::mutex> lock(mutex_);
        std::vector<StoreResult> results;
        results.reserve(records.size());
        for (auto& record : records)
        {
            results.push_back(storeUnlocked(std::move(record), policy));
        }
        return results;
    }

    StoreResult NodeStorage::storeUnlocked(Record record, DuplicatePolicy policy)
    {
        auto found = records_.find(record.key);
        if (found == records_.end())
        {
            records_.emplace(std::move(record.key), StoredRecord{
                std::move(record.fields), record.version});
            return StoreResult::Inserted;
        }

        bool replace = false;
        const auto& existing = found->second;
        if (policy == DuplicatePolicy::LastWriteWins)
        {
            replace = record.version > existing.version ||
                (record.version == existing.version && record.fields < existing.fields);
        }
        else
        {
            replace = record.version < existing.version ||
                (record.version == existing.version && record.fields < existing.fields);
        }
        if (replace)
        {
            found->second = StoredRecord{std::move(record.fields), record.version};
        }
        if (policy == DuplicatePolicy::Reject) return StoreResult::RejectedDuplicate;
        if (policy == DuplicatePolicy::FirstWriteWins) return StoreResult::DuplicateIgnored;
        return replace ? StoreResult::Updated : StoreResult::DuplicateIgnored;
    }


    // Reserve hash-table capacity before bulk ingestion.
    // This can reduce rehashing during record insertion.
    void NodeStorage::reserve(std::size_t expectedRecords)
    {
        std::lock_guard<std::mutex> lock(mutex_);

        records_.reserve(expectedRecords);
    }

    std::optional<StoredRecord> NodeStorage::get(
        const std::string& key) const
    {
        std::lock_guard<std::mutex> lock(mutex_);

        const auto it = records_.find(key);

        if (it == records_.end())
        {
            return std::nullopt;
        }

        return it->second;
    }

    std::size_t NodeStorage::size() const
    {
        std::lock_guard<std::mutex> lock(mutex_);

        return records_.size();
    }

    bool NodeStorage::contains(const std::string& key) const
    {
        std::lock_guard<std::mutex> lock(mutex_);

        return records_.find(key) != records_.end();
    }

    bool NodeStorage::verifyOwnership(std::size_t count) const
    {
        if (count == 0)
        {
            return false;
        }

        std::lock_guard<std::mutex> lock(mutex_);

        for (const auto& item : records_)
        {
            if (HashPartitioner::owner(item.first, count) != nodeId_)
            {
                return false;
            }
        }

        return true;
    }

    std::uint64_t NodeStorage::estimatedPayloadBytes() const
    {
        std::lock_guard<std::mutex> lock(mutex_);

        std::uint64_t bytes = 0;

        for (const auto& item : records_)
        {
            // Key payload.
            bytes += item.first.size();

            // Field payload.
            for (const auto& field : item.second.fields)
            {
                if (std::holds_alternative<std::string>(field))
                {
                    bytes += std::get<std::string>(field).size();
                }
                else
                {
                    bytes += sizeof(std::int32_t);
                }
            }
        }

        return bytes;
    }

    std::uint64_t NodeStorage::keyDigest() const
    {
        std::lock_guard<std::mutex> lock(mutex_);

        std::uint64_t digest = 0;

        for (const auto& item : records_)
        {
            digest += HashPartitioner::hash(item.first);
        }

        return digest;
    }

    std::size_t NodeStorage::nodeId() const noexcept
    {
        return nodeId_;
    }

} // namespace dkv
