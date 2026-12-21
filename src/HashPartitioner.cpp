#include "dkv/HashPartitioner.h"

#include <algorithm>
#include <array>
#include <stdexcept>
#include <utility>
#include <vector>

namespace dkv
{
    namespace
    {
        constexpr std::size_t virtualPartitionsPerNode = 16384;
        constexpr std::size_t maximumNodes = 5;

        struct RingEntry
        {
            std::uint64_t position;
            std::size_t node;
        };

        std::uint64_t hashVirtualPartition(
            std::size_t nodeId,
            std::size_t partitionId) noexcept
        {
            // SplitMix64 gives virtual-partition identifiers well-spread ring
            // positions even though the identifiers themselves are sequential.
            std::uint64_t value =
                static_cast<std::uint64_t>(nodeId) * virtualPartitionsPerNode
                + static_cast<std::uint64_t>(partitionId)
                + 0x9E3779B97F4A7C15ULL;
            value = (value ^ (value >> 30U)) * 0xBF58476D1CE4E5B9ULL;
            value = (value ^ (value >> 27U)) * 0x94D049BB133111EBULL;
            return value ^ (value >> 31U);
        }

        const std::array<std::vector<RingEntry>, maximumNodes + 1>& rings()
        {
            static const auto value = []
            {
                std::array<std::vector<RingEntry>, maximumNodes + 1> result;
                for (std::size_t count = 1; count <= maximumNodes; ++count)
                {
                    auto& ring = result[count];
                    ring.reserve(count * virtualPartitionsPerNode);
                    for (std::size_t node = 0; node < count; ++node)
                    {
                        for (std::size_t partition = 0;
                            partition < virtualPartitionsPerNode;
                            ++partition)
                        {
                            ring.push_back({
                                hashVirtualPartition(node, partition), node });
                        }
                    }
                    std::sort(ring.begin(), ring.end(),
                        [](const RingEntry& left, const RingEntry& right)
                        {
                            return left.position < right.position;
                        });
                }
                return result;
            }();
            return value;
        }
    }

    std::uint64_t HashPartitioner::hash(std::string_view key) noexcept 
    {
        constexpr std::uint64_t offsetBasis = 14695981039346656037ULL;
        constexpr std::uint64_t prime = 1099511628211ULL;
        std::uint64_t value = offsetBasis;
        for (const char character : key)
        {
            value ^= static_cast<unsigned char>(character);
            value *= prime;
        }
        return value;
    }

    // Resolve ownership on the precomputed virtual-node consistent-hash ring.
    // Keep this implementation stable across all processes and platforms.

    std::size_t HashPartitioner::owner(std::string_view key, std::size_t nodeCount) 
    {
        if (nodeCount == 0 || nodeCount > maximumNodes)
        {
            throw std::invalid_argument("nodeCount must be between 1 and 5");
        }

        const auto& ring = rings()[nodeCount];
        const auto keyHash = hash(key);
        const auto found = std::lower_bound(
            ring.begin(), ring.end(), keyHash,
            [](const RingEntry& entry, std::uint64_t position)
            {
                return entry.position < position;
            });
        return (found == ring.end() ? ring.front() : *found).node;
    }
} // namespace dkv
