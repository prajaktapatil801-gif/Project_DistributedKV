
#include "dkv/MockTransport.h"
#include "dkv/HashPartitioner.h"

#include <cstdint>
#include <cstring>
#include <limits>
#include <span>
#include <stdexcept>
#include <utility>
#include <vector>

namespace dkv {
    namespace {

        template <typename T>
        void append(std::vector<std::uint8_t>& output, T value)
        {
            const auto* bytes =
                reinterpret_cast<const std::uint8_t*>(&value);

            output.insert(
                output.end(),
                bytes,
                bytes + sizeof(T));
        }

        template <typename T>
        T read(
            std::span<const std::uint8_t> input,
            std::size_t& position)
        {
            // Prevent out-of-range access and integer overflow.
            if (position > input.size() ||
                sizeof(T) > input.size() - position)
            {
                throw std::runtime_error(
                    "Truncated mock transport frame");
            }

            T value{};

            std::memcpy(
                &value,
                input.data() + position,
                sizeof(T));

            position += sizeof(T);

            return value;
        }

        void appendString(
            std::vector<std::uint8_t>& output,
            const std::string& value)
        {
            if (value.size() >
                std::numeric_limits<std::uint32_t>::max())
            {
                throw std::runtime_error(
                    "String too large for transport frame");
            }

            append<std::uint32_t>(
                output,
                static_cast<std::uint32_t>(value.size()));

            output.insert(
                output.end(),
                value.begin(),
                value.end());
        }

        void appendRecord(
            std::vector<std::uint8_t>& bytes,
            const Record& record)
        {
            appendString(bytes, record.key);

            append<std::uint64_t>(
                bytes,
                record.version);

            // Validate before converting field count to uint32_t.
            if (record.fields.size() >
                std::numeric_limits<std::uint32_t>::max())
            {
                throw std::runtime_error(
                    "Too many fields in record");
            }

            append<std::uint32_t>(
                bytes,
                static_cast<std::uint32_t>(record.fields.size()));

            for (const auto& field : record.fields)
            {
                if (std::holds_alternative<std::string>(field))
                {
                    bytes.push_back(0);

                    appendString(
                        bytes,
                        std::get<std::string>(field));
                }
                else
                {
                    bytes.push_back(1);

                    append<std::int32_t>(
                        bytes,
                        std::get<std::int32_t>(field));
                }
            }
        }

        std::string readString(
            std::span<const std::uint8_t> input,
            std::size_t& position)
        {
            const auto length =
                read<std::uint32_t>(input, position);

            // Check remaining bytes without overflow.
            if (position > input.size() ||
                length > input.size() - position)
            {
                throw std::runtime_error(
                    "Truncated string in transport frame");
            }

            if (length == 0)
            {
                return {};
            }

            std::string value(
                reinterpret_cast<const char*>(
                    input.data() + position),
                length);

            position += length;

            return value;
        }

    } // namespace

    std::vector<std::uint8_t> encodeRecord(
        const Record& record)
    {
        std::vector<std::uint8_t> bytes;

        bytes.reserve(record.key.size() + 64);

        appendRecord(bytes, record);

        return bytes;
    }

    std::vector<std::uint8_t> encodeBatch(
        const std::vector<Record>& records)
    {
        if (records.size() >
            std::numeric_limits<std::uint32_t>::max())
        {
            throw std::runtime_error(
                "Batch too large");
        }

        // Encode records directly into the batch buffer.
        // This avoids one temporary byte-vector allocation per record.
        std::vector<std::uint8_t> output;

        constexpr std::size_t batchHeaderSize =
            sizeof(std::uint32_t);

        constexpr std::size_t estimatedRecordSize = 64;

        // Protect the reserve calculation from overflow.
        if (output.max_size() < batchHeaderSize ||
            records.size() >
            (output.max_size() - batchHeaderSize) /
            estimatedRecordSize)
        {
            throw std::length_error(
                "Batch reserve size exceeds maximum");
        }

        output.reserve(
            batchHeaderSize +
            records.size() * estimatedRecordSize);

        append<std::uint32_t>(
            output,
            static_cast<std::uint32_t>(records.size()));

        for (const auto& record : records)
        {
            const auto lengthOffset = output.size();

            // Reserve space for the record frame length.
            append<std::uint32_t>(output, 0);

            const auto recordStart = output.size();

            appendRecord(output, record);

            const auto frameLength =
                output.size() - recordStart;

            if (frameLength >
                std::numeric_limits<std::uint32_t>::max())
            {
                throw std::runtime_error(
                    "Record frame too large");
            }

            const auto length =
                static_cast<std::uint32_t>(frameLength);

            // Write the actual record frame length.
            std::memcpy(
                output.data() + lengthOffset,
                &length,
                sizeof(length));
        }

        return output;
    }

    MockTransport::MockTransport(
        std::vector<std::shared_ptr<NodeStorage>>& nodes,
        const std::vector<FieldDefinition>& schema,
        std::size_t queueCapacity,
        DuplicatePolicy policy)
        : nodes_(nodes),
        schema_(schema),
        queueCapacity_(queueCapacity),
        policy_(policy),
        stats_(nodes.size())
    {
        inboxes_.reserve(nodes.size());

        for (std::size_t i = 0; i < nodes.size(); ++i)
        {
            inboxes_.push_back(
                std::make_unique<Inbox>());
        }

        // Start one receiver per mock node.
        // If thread creation fails, stop and join
        // receivers that were already started.
        try
        {
            for (std::size_t i = 0; i < nodes.size(); ++i)
            {
                connect(i);

                receivers_.emplace_back(
                    &MockTransport::receiverLoop,
                    this,
                    i);
            }
        }
        catch (...)
        {
            try
            {
                close();
            }
            catch (...)
            {
                // Preserve the original thread-construction exception.
            }

            throw;
        }
    }

    MockTransport::~MockTransport()
    {
        try
        {
            close();
        }
        catch (...)
        {
            // Destructors must not throw.
        }
    }

    bool MockTransport::connect(std::size_t nodeId)
    {
        if (nodeId >= inboxes_.size())
        {
            return false;
        }

        auto& inbox = *inboxes_[nodeId];

        std::lock_guard<std::mutex> lock(inbox.mutex);

        inbox.connected = true;

        return true;
    }

    bool MockTransport::send(
        std::size_t destination,
        std::vector<std::uint8_t>& bytes)
    {
        if (destination >= inboxes_.size())
        {
            return false;
        }

        auto& inbox = *inboxes_[destination];

        std::unique_lock<std::mutex> lock(inbox.mutex);

        inbox.notFull.wait(
            lock,
            [this, &inbox]()
            {
                return inbox.closed ||
                    inbox.frames.size() < queueCapacity_;
            });

        if (inbox.closed || !inbox.connected)
        {
            return false;
        }

        inbox.frames.push_back(std::move(bytes));

        lock.unlock();

        inbox.notEmpty.notify_one();

        return true;
    }

    bool MockTransport::recv(
        std::size_t nodeId,
        std::vector<std::uint8_t>& bytes)
    {
        if (nodeId >= inboxes_.size())
        {
            return false;
        }

        auto& inbox = *inboxes_[nodeId];

        std::unique_lock<std::mutex> lock(inbox.mutex);

        inbox.notEmpty.wait(
            lock,
            [&inbox]()
            {
                return inbox.closed ||
                    !inbox.frames.empty();
            });

        if (inbox.frames.empty())
        {
            return false;
        }

        bytes = std::move(inbox.frames.front());

        inbox.frames.pop_front();

        lock.unlock();

        inbox.notFull.notify_one();

        return true;
    }

    Record MockTransport::decode(
        std::span<const std::uint8_t> bytes) const
    {
        std::size_t position = 0;

        Record record;

        record.key = readString(bytes, position);

        record.version =
            read<std::uint64_t>(bytes, position);

        const auto fieldCount =
            read<std::uint32_t>(bytes, position);

        if (fieldCount != schema_.size())
        {
            throw std::runtime_error(
                "Transport schema field count mismatch");
        }

        record.fields.reserve(fieldCount);

        for (std::size_t i = 0; i < fieldCount; ++i)
        {
            if (position >= bytes.size())
            {
                throw std::runtime_error(
                    "Truncated field tag");
            }

            const auto tag = bytes[position++];

            if (schema_[i].type == FieldType::String)
            {
                if (tag != 0)
                {
                    throw std::runtime_error(
                        "Transport string type mismatch");
                }

                record.fields.emplace_back(
                    readString(bytes, position));
            }
            else
            {
                if (tag != 1)
                {
                    throw std::runtime_error(
                        "Transport int32 type mismatch");
                }

                record.fields.emplace_back(
                    read<std::int32_t>(bytes, position));
            }
        }

        if (position != bytes.size())
        {
            throw std::runtime_error(
                "Trailing bytes in transport record");
        }

        return record;
    }

    void MockTransport::receiverLoop(std::size_t nodeId)
    {
        try
        {
            std::vector<std::uint8_t> batchFrame;

            while (recv(nodeId, batchFrame))
            {
                std::size_t position = 0;

                const auto recordCount =
                    read<std::uint32_t>(
                        batchFrame,
                        position);

                for (std::uint32_t i = 0;
                    i < recordCount;
                    ++i)
                {
                    const auto frameLength =
                        read<std::uint32_t>(
                            batchFrame,
                            position);

                    // Validate frame boundaries without overflow.
                    if (position > batchFrame.size() ||
                        frameLength >
                        batchFrame.size() - position)
                    {
                        throw std::runtime_error(
                            "Truncated batch frame");
                    }

                    const std::span<const std::uint8_t> recordFrame(
                        batchFrame.data() + position,
                        frameLength);

                    position += frameLength;

                    auto record = decode(recordFrame);

                    if (HashPartitioner::owner(
                        record.key,
                        nodes_.size()) != nodeId)
                    {
                        throw std::runtime_error(
                            "Received record at non-owner node");
                    }

                    const auto result =
                        nodes_[nodeId]->store(
                            std::move(record),
                            policy_);

                    {
                        std::lock_guard<std::mutex> lock(
                            statsMutex_);

                        ++stats_[nodeId].received;
                        ++stats_[nodeId].remoteReceived;

                        if (result == StoreResult::Inserted)
                        {
                            // Count only new unique keys as inserted.
                            ++stats_[nodeId].inserted;
                        }
                        else
                        {
                            // Updated, DuplicateIgnored and
                            // RejectedDuplicate are duplicate arrivals.
                            ++stats_[nodeId].duplicates;

                            duplicates_.fetch_add(
                                1,
                                std::memory_order_relaxed);

                            if (result ==
                                StoreResult::RejectedDuplicate)
                            {
                                rejectedDuplicates_.fetch_add(
                                    1,
                                    std::memory_order_relaxed);
                            }
                        }
                    }
                }

                // Reject unexpected data after the final record.
                if (position != batchFrame.size())
                {
                    throw std::runtime_error(
                        "Trailing bytes in batch frame");
                }
            }
        }
        catch (...)
        {
            {
                std::lock_guard<std::mutex> lock(errorMutex_);

                if (!workerError_)
                {
                    workerError_ = std::current_exception();
                }
            }

            // Stop all inboxes so blocked senders and
            // receivers can wake up and terminate.
            for (auto& inbox : inboxes_)
            {
                {
                    std::lock_guard<std::mutex> lock(
                        inbox->mutex);

                    inbox->closed = true;
                }

                inbox->notEmpty.notify_all();
                inbox->notFull.notify_all();
            }
        }
    }

    void MockTransport::close()
    {
        for (auto& inbox : inboxes_)
        {
            {
                std::lock_guard<std::mutex> lock(
                    inbox->mutex);

                inbox->closed = true;
            }

            inbox->notEmpty.notify_all();
            inbox->notFull.notify_all();
        }

        for (auto& receiver : receivers_)
        {
            if (receiver.joinable())
            {
                receiver.join();
            }
        }

        std::exception_ptr error;

        {
            std::lock_guard<std::mutex> lock(errorMutex_);

            error = workerError_;
        }

        if (error)
        {
            std::rethrow_exception(error);
        }
    }

    std::vector<NodeStatistics> MockTransport::statistics() const
    {
        std::lock_guard<std::mutex> lock(statsMutex_);

        return stats_;
    }

    void MockTransport::recordSent(
        std::size_t sourceNode,
        std::uint64_t records,
        bool remote)
    {
        std::lock_guard<std::mutex> lock(statsMutex_);

        if (sourceNode < stats_.size())
        {
            stats_[sourceNode].sent += records;
            if (remote)
            {
                stats_[sourceNode].remoteSent += records;
            }
            else
            {
                stats_[sourceNode].storedLocally += records;
            }
        }
    }

    std::uint64_t MockTransport::duplicateCount() const noexcept
    {
        return duplicates_.load(
            std::memory_order_relaxed);
    }

    std::uint64_t MockTransport::rejectedDuplicateCount() const noexcept
    {
        return rejectedDuplicates_.load(
            std::memory_order_relaxed);
    }

} // namespace dkv
