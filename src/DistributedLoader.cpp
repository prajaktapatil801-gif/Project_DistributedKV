
#include "dkv/DistributedLoader.h"
#include "dkv/HashPartitioner.h"
#include "dkv/MockTransport.h"
#include "dkv/RecordParser.h"

#include <algorithm>
#include <array>
#include <charconv>
#include <atomic>
#include <cstdint>
#include <exception>
#include <fstream>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <variant>
#include <vector>

#if defined(_WIN32)
#include <windows.h>
#include <psapi.h>
#else
#include <unistd.h>
#endif

namespace dkv
{
    namespace
    {
        class BoundedLineReader final
        {
        public:
            explicit BoundedLineReader(std::istream& input)
                : input_(input)
            {
            }

            bool next(
                std::string& line,
                std::size_t limit,
                bool& oversized)
            {
                line.clear();
                oversized = false;

                bool sawCharacter = false;

                for (;;)
                {
                    if (position_ == available_)
                    {
                        if (eof_)
                        {
                            return sawCharacter;
                        }

                        input_.read(
                            buffer_.data(),
                            static_cast<std::streamsize>(buffer_.size()));

                        available_ =
                            static_cast<std::size_t>(input_.gcount());

                        position_ = 0;

                        if (available_ < buffer_.size())
                        {
                            eof_ = true;
                        }

                        if (available_ == 0)
                        {
                            return sawCharacter;
                        }
                    }

                    const char character = buffer_[position_++];
                    sawCharacter = true;

                    if (character == '\n')
                    {
                        return true;
                    }

                    if (line.size() < limit)
                    {
                        line.push_back(character);
                    }
                    else
                    {
                        oversized = true;
                    }
                }
            }

        private:
            std::istream& input_;

            std::array<char, 64U * 1024U> buffer_{};

            std::size_t position_{ 0 };
            std::size_t available_{ 0 };

            bool eof_{ false };
        };

        std::uint64_t processRssBytes()
        {
#if defined(_WIN32)

            PROCESS_MEMORY_COUNTERS_EX counters{};
            counters.cb = sizeof(counters);

            if (GetProcessMemoryInfo(
                GetCurrentProcess(),
                reinterpret_cast<PROCESS_MEMORY_COUNTERS*>(&counters),
                sizeof(counters)))
            {
                return static_cast<std::uint64_t>(
                    counters.WorkingSetSize);
            }

            return 0;

#else

            std::ifstream statm("/proc/self/statm");

            std::uint64_t totalPages = 0;
            std::uint64_t residentPages = 0;

            if (!(statm >> totalPages >> residentPages))
            {
                return 0;
            }

            const long pageSize = sysconf(_SC_PAGESIZE);

            return pageSize > 0
                ? residentPages * static_cast<std::uint64_t>(pageSize)
                : 0;

#endif
        }

        std::uint64_t makeVersion(
            std::size_t sourceNode,
            std::uint64_t rowNumber)
        {
            constexpr std::uint64_t rowMask =
                (std::uint64_t{ 1 } << 48U) - 1U;

            if (sourceNode > 0xFFFFU ||
                rowNumber > rowMask)
            {
                throw std::runtime_error(
                    "Source version range exceeded");
            }

            return
                (static_cast<std::uint64_t>(sourceNode) << 48U)
                | rowNumber;
        }

        // Verification deliberately uses a separate parser and hash routine.
        // It does not call RecordParser or HashPartitioner, so a defect in the
        // production parsing/partitioning path is less likely to be repeated.
        std::string_view trimVerificationNumeric(std::string_view value) noexcept
        {
            constexpr std::string_view whitespace = " \r\n";
            const auto first = value.find_first_not_of(whitespace);
            if (first == std::string_view::npos) return {};
            const auto last = value.find_last_not_of(whitespace);
            return value.substr(first, last - first + 1);
        }

        bool parseVerificationRecord(
            const std::string& line,
            const Config& config,
            std::uint64_t version,
            Record& record)
        {
            std::string_view input(line);
            if (!input.empty() && input.back() == '\r') input.remove_suffix(1);
            std::vector<std::string_view> columns;
            std::size_t start = 0;
            for (;;)
            {
                const auto tab = input.find('\t', start);
                columns.emplace_back(
                    input.data() + start,
                    (tab == std::string_view::npos ? input.size() : tab) - start);
                if (tab == std::string_view::npos) break;
                start = tab + 1;
            }
            if (columns.size() != config.fields.size() + 1) return false;
            const auto key = trimVerificationNumeric(columns[0]);
            if (key.empty()) return false;

            record = Record{};
            record.key.assign(key);
            record.version = version;
            if (config.keyType == KeyType::Int32)
            {
                std::int32_t keyValue = 0;
                const auto result = std::from_chars(
                    key.data(), key.data() + key.size(), keyValue);
                if (result.ec != std::errc{} ||
                    result.ptr != key.data() + key.size()) return false;
                record.key = std::to_string(keyValue);
            }

            record.fields.reserve(config.fields.size());
            for (std::size_t i = 0; i < config.fields.size(); ++i)
            {
                const auto value = columns[i + 1];
                if (config.fields[i].type == FieldType::String)
                {
                    record.fields.emplace_back(std::string(value));
                }
                else
                {
                    const auto numeric = trimVerificationNumeric(value);
                    std::int32_t number = 0;
                    const auto result = std::from_chars(
                        numeric.data(), numeric.data() + numeric.size(), number);
                    if (numeric.empty() || result.ec != std::errc{} ||
                        result.ptr != numeric.data() + numeric.size()) return false;
                    record.fields.emplace_back(number);
                }
            }
            return true;
        }

        std::uint64_t verificationHash(std::string_view value) noexcept
        {
            // Independent FNV-1a implementation (not HashPartitioner::hash).
            std::uint64_t result = 14695981039346656037ULL;
            for (const char character : value)
            {
                result = (result ^ static_cast<unsigned char>(character)) * 1099511628211ULL;
            }
            return result;
        }

        std::size_t verificationOwner(
            std::string_view key, std::size_t nodeCount) noexcept
        {
            // Independently build and cache a sorted ring for verification.
            // This intentionally does not call HashPartitioner or share its ring.
            using Entry = std::pair<std::uint64_t, std::size_t>;
            constexpr std::size_t partitionsPerNode = 16384;
            constexpr std::size_t maximumNodes = 5;
            static const auto verificationRings = []
            {
                std::array<std::vector<Entry>, maximumNodes + 1> result;
                for (std::size_t count = 1; count <= maximumNodes; ++count)
                {
                    auto& ring = result[count];
                    ring.reserve(count * partitionsPerNode);
                    for (std::size_t node = 0; node < count; ++node)
                    {
                        for (std::size_t part = 0; part < partitionsPerNode; ++part)
                        {
                            std::uint64_t position =
                                static_cast<std::uint64_t>(node) * partitionsPerNode
                                + static_cast<std::uint64_t>(part)
                                + 0x9E3779B97F4A7C15ULL;
                            position = (position ^ (position >> 30U)) * 0xBF58476D1CE4E5B9ULL;
                            position = (position ^ (position >> 27U)) * 0x94D049BB133111EBULL;
                            position ^= position >> 31U;
                            ring.emplace_back(position, node);
                        }
                    }
                    std::sort(ring.begin(), ring.end(),
                        [](const Entry& left, const Entry& right)
                        { return left.first < right.first; });
                }
                return result;
            }();

            const auto& ring = verificationRings[nodeCount];
            const auto keyHash = verificationHash(key);
            const auto found = std::lower_bound(
                ring.begin(), ring.end(), keyHash,
                [](const Entry& entry, std::uint64_t position)
                { return entry.first < position; });
            return (found == ring.end() ? ring.front() : *found).second;
        }

    } // namespace

    DistributedLoader::DistributedLoader(Config config)
        : config_(std::move(config))
    {
        config_.validate();

        nodes_.reserve(config_.nodeCount);

        for (std::size_t id = 0;
            id < config_.nodeCount;
            ++id)
        {
            nodes_.push_back(
                std::make_shared<NodeStorage>(id));
        }
    }

    LoadStatistics DistributedLoader::run()
    {
        if (hasRun_)
        {
            throw std::logic_error(
                "DistributedLoader::run() can only be called once");
        }

        hasRun_ = true;

        // Reset cancellation before starting the reader threads.
        cancellationRequested_.store(
            false,
            std::memory_order_relaxed);

        std::atomic<std::uint64_t> inputRecords{ 0 };
        std::atomic<std::uint64_t> parsedRecords{ 0 };
        std::atomic<std::uint64_t> queuedRecords{ 0 };
        std::atomic<std::uint64_t> rejectedRecords{ 0 };
        std::atomic<std::uint64_t> transferredRecords{ 0 };

        MockTransport transport(
            nodes_,
            config_.fields,
            config_.queueCapacity,
            config_.duplicatePolicy);

        for (std::size_t nodeId = 0;
            nodeId < config_.nodeCount;
            ++nodeId)
        {
            if (!transport.connect(nodeId))
            {
                throw std::runtime_error(
                    "Failed to connect to node "
                    + std::to_string(nodeId));
            }
        }

        const RecordParser parser(config_);

        std::vector<std::thread> readers;
        readers.reserve(config_.nodes.size());

        std::mutex errorMutex;
        std::exception_ptr readerError;

        try
        {
            for (const auto& source : config_.nodes)
            {
                // Empty input paths are valid for receiver-only nodes.
                if (source.inputFile.empty())
                {
                    continue;
                }

                readers.emplace_back(
                    [&, source]()
                    {
                        try
                        {
                            std::ifstream file(
                                source.inputFile,
                                std::ios::binary);

                            if (!file)
                            {
                                throw std::runtime_error(
                                    "Cannot open input file: "
                                    + source.inputFile.string());
                            }

                            BoundedLineReader lineReader(file);

                            std::vector<std::vector<Record>> batches(
                                config_.nodeCount);

                            const auto sendBatch =
                                [&](std::size_t destination)
                                {
                                    if (cancellationRequested_.load(
                                        std::memory_order_relaxed))
                                    {
                                        return;
                                    }

                                    auto& batch = batches[destination];

                                    if (batch.empty())
                                    {
                                        return;
                                    }

                                    const std::uint64_t recordCount =
                                        static_cast<std::uint64_t>(
                                            batch.size());

                                    auto bytes = encodeBatch(batch);

                                    if (cancellationRequested_.load(
                                        std::memory_order_relaxed))
                                    {
                                        return;
                                    }

                                    if (!transport.send(destination, bytes))
                                    {
                                        throw std::runtime_error(
                                            "Failed to send batch to node "
                                            + std::to_string(destination));
                                    }

                                    transport.recordSent(
                                        source.id,
                                        recordCount,
                                        destination != source.id);

                                    queuedRecords.fetch_add(
                                        recordCount,
                                        std::memory_order_relaxed);

                                    if (destination != source.id)
                                    {
                                        transferredRecords.fetch_add(
                                            recordCount,
                                            std::memory_order_relaxed);
                                    }

                                    batch.clear();
                                };

                            std::string line;
                            bool oversized = false;
                            std::uint64_t rowNumber = 0;

                            while (
                                !cancellationRequested_.load(
                                    std::memory_order_relaxed) &&
                                lineReader.next(
                                    line,
                                    config_.maxRecordBytes,
                                    oversized))
                            {
                                inputRecords.fetch_add(
                                    1,
                                    std::memory_order_relaxed);

                                ++rowNumber;

                                if (oversized)
                                {
                                    rejectedRecords.fetch_add(
                                        1,
                                        std::memory_order_relaxed);

                                    continue;
                                }

                                // Version generation is outside the parser
                                // exception handler. Version errors are fatal.
                                const std::uint64_t version =
                                    makeVersion(source.id, rowNumber);

                                Record record;

                                try
                                {
                                    record = parser.parse(line, version);
                                }
                                catch (const ParseError&)
                                {
                                    rejectedRecords.fetch_add(
                                        1,
                                        std::memory_order_relaxed);

                                    continue;
                                }

                                parsedRecords.fetch_add(
                                    1,
                                    std::memory_order_relaxed);

                                const std::size_t destination =
                                    HashPartitioner::owner(
                                        record.key,
                                        config_.nodeCount);

                                auto& batch = batches[destination];

                                batch.push_back(std::move(record));

                                if (batch.size() >= config_.batchSize)
                                {
                                    sendBatch(destination);
                                }
                            }

                            // Do not flush partial batches after another
                            // reader has requested cancellation.
                            if (cancellationRequested_.load(
                                std::memory_order_relaxed))
                            {
                                return;
                            }

                            if (file.bad())
                            {
                                throw std::runtime_error(
                                    "Error reading input file: "
                                    + source.inputFile.string());
                            }

                            for (std::size_t destination = 0;
                                destination < config_.nodeCount;
                                ++destination)
                            {
                                if (cancellationRequested_.load(
                                    std::memory_order_relaxed))
                                {
                                    return;
                                }

                                sendBatch(destination);
                            }
                        }
                        catch (...)
                        {
                            // Notify all other readers to stop.
                            cancellationRequested_.store(
                                true,
                                std::memory_order_relaxed);

                            std::lock_guard<std::mutex> lock(errorMutex);

                            if (!readerError)
                            {
                                readerError = std::current_exception();
                            }
                        }
                    });
            }
        }
        catch (...)
        {
            // Thread creation failed. Stop any readers already started.
            cancellationRequested_.store(
                true,
                std::memory_order_relaxed);

            for (auto& reader : readers)
            {
                if (reader.joinable())
                {
                    reader.join();
                }
            }

            try
            {
                transport.close();
            }
            catch (...)
            {
                // Preserve the original thread-creation exception.
            }

            throw;
        }

        // Wait for all reader threads to finish.
        for (auto& reader : readers)
        {
            if (reader.joinable())
            {
                reader.join();
            }
        }

        // All readers have stopped sending. Close the transport and
        // wait for receiver threads to finish processing queued messages.
        transport.close();

        // Do not report a successful load if a reader failed.
        if (readerError)
        {
            std::rethrow_exception(readerError);
        }

        LoadStatistics stats;

        stats.inputRecords = inputRecords.load();
        stats.parsedRecords = parsedRecords.load();
        stats.queuedRecords = queuedRecords.load();

        stats.invalidRecords = rejectedRecords.load();

        stats.rejectedDuplicateRecords =
            transport.rejectedDuplicateCount();

        stats.rejectedRecords =
            stats.invalidRecords +
            stats.rejectedDuplicateRecords;

        stats.duplicateRecords =
            transport.duplicateCount();

        stats.transferredRecords =
            transferredRecords.load();

        stats.perNode = transport.statistics();

        for (const auto& nodeStats : stats.perNode)
        {
            stats.insertedRecords += nodeStats.inserted;
        }

        stats.processRssBytes = processRssBytes();

        return stats;
    }

    bool DistributedLoader::verify() const
    {
        struct ExpectedSignature
        {
            std::uint64_t version{ 0 };
            std::vector<FieldValue> fields;
        };

        std::vector<std::unordered_map<
            std::string,
            ExpectedSignature>> expected(config_.nodeCount);

        for (const auto& source : config_.nodes)
        {
            if (source.inputFile.empty())
            {
                continue;
            }

            std::ifstream file(
                source.inputFile,
                std::ios::binary);

            if (!file)
            {
                return false;
            }

            BoundedLineReader lineReader(file);

            std::string line;
            bool oversized = false;
            std::uint64_t rowNumber = 0;

            while (lineReader.next(
                line,
                config_.maxRecordBytes,
                oversized))
            {
                ++rowNumber;

                if (oversized)
                {
                    continue;
                }

                // Version-generation failures must not be treated as
                // malformed input rows.
                const std::uint64_t version =
                    makeVersion(source.id, rowNumber);

                Record record;
                if (!parseVerificationRecord(line, config_, version, record))
                {
                    // Invalid input rows are excluded from expected storage.
                    continue;
                }

                const auto owner =
                    verificationOwner(record.key, config_.nodeCount);

                auto& expectedNode = expected[owner];

                const auto found =
                    expectedNode.find(record.key);

                if (found == expectedNode.end())
                {
                    expectedNode.emplace(
                        std::move(record.key),
                        ExpectedSignature{
                            record.version,
                            std::move(record.fields)
                        });

                    continue;
                }

                bool replace = false;

                if (config_.duplicatePolicy ==
                    DuplicatePolicy::LastWriteWins)
                {
                    if (record.version > found->second.version)
                    {
                        replace = true;
                    }
                    else if (
                        record.version == found->second.version &&
                        record.fields < found->second.fields)
                    {
                        replace = true;
                    }
                }
                else
                {
                    // FirstWriteWins and Reject:
                    // lowest version wins.
                    if (record.version < found->second.version)
                    {
                        replace = true;
                    }
                    else if (
                        record.version == found->second.version &&
                        record.fields < found->second.fields)
                    {
                        replace = true;
                    }
                }

                if (replace)
                {
                    found->second = ExpectedSignature{
                        record.version,
                        std::move(record.fields)
                    };
                }
            }

            if (file.bad())
            {
                return false;
            }
        }

        for (std::size_t nodeId = 0;
            nodeId < nodes_.size();
            ++nodeId)
        {
            const auto& node = nodes_[nodeId];
            const auto& expectedNode = expected[nodeId];

            if (node->size() != expectedNode.size())
            {
                return false;
            }

            for (const auto& entry : expectedNode)
            {
                const auto actual = node->get(entry.first);

                if (!actual)
                {
                    return false;
                }

                if (actual->version != entry.second.version)
                {
                    return false;
                }

                if (actual->fields != entry.second.fields)
                {
                    return false;
                }
            }
        }

        return true;
    }

    const std::vector<std::shared_ptr<NodeStorage>>&
        DistributedLoader::nodes() const noexcept
    {
        return nodes_;
    }

} // namespace dkv
