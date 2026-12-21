#pragma once
#include <cstddef>
#include <cstdint>
#include <string_view>

namespace dkv {

class HashPartitioner final {
public:
    // Stable FNV-1a hash: unlike std::hash, its result is specified by this project.
    static std::uint64_t hash(std::string_view key) noexcept;
    static std::size_t owner(std::string_view key, std::size_t nodeCount);
};

} // namespace dkv
