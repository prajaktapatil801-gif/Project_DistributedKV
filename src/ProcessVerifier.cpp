#include "ProcessInternal.h"

#include <algorithm>
#include <charconv>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include<array>

namespace dkv::process_detail {

std::uint64_t verificationHash(std::string_view value) noexcept
{
    std::uint64_t result = 14695981039346656037ULL;
    for (const char character : value)
        result = (result ^ static_cast<unsigned char>(character)) * 1099511628211ULL;
    return result;
}
std::size_t verificationOwner(std::string_view key, std::size_t nodeCount) noexcept
{
    using Entry = std::pair<std::uint64_t, std::size_t>;
    constexpr std::size_t partitionsPerNode = 16384;
    constexpr std::size_t maximumNodes = 5;
    static const auto rings = [] {
        std::array<std::vector<Entry>, maximumNodes + 1> result;
        for (std::size_t count = 1; count <= maximumNodes; ++count) {
            auto& ring = result[count]; ring.reserve(count * partitionsPerNode);
            for (std::size_t node = 0; node < count; ++node) {
                for (std::size_t part = 0; part < partitionsPerNode; ++part) {
                    std::uint64_t position = static_cast<std::uint64_t>(node) * partitionsPerNode + part + 0x9E3779B97F4A7C15ULL;
                    position = (position ^ (position >> 30U)) * 0xBF58476D1CE4E5B9ULL;
                    position = (position ^ (position >> 27U)) * 0x94D049BB133111EBULL;
                    position ^= position >> 31U; ring.emplace_back(position, node);
                }
            }
            std::sort(ring.begin(), ring.end(), [](const Entry& a, const Entry& b) { return a.first < b.first; });
        }
        return result;
    }();
    const auto& ring = rings[nodeCount]; const auto hash = verificationHash(key);
    const auto found = std::lower_bound(ring.begin(), ring.end(), hash,
        [](const Entry& entry, std::uint64_t value) { return entry.first < value; });
    return (found == ring.end() ? ring.front() : *found).second;
}

std::string_view trimExpected(std::string_view value) noexcept
{
    constexpr std::string_view whitespace = " \r\n";
    const auto first = value.find_first_not_of(whitespace);
    if (first == std::string_view::npos) return {};
    const auto last = value.find_last_not_of(whitespace);
    return value.substr(first, last - first + 1U);
}

bool parseExpectedRecord(const std::string& line, const Config& config,
                         std::uint64_t version, Record& record)
{
    std::string_view input(line);
    if (!input.empty() && input.back() == '\r') input.remove_suffix(1U);
    std::vector<std::string_view> columns;
    std::size_t start = 0;
    for (;;) {
        const auto tab = input.find('\t', start);
        const auto end = tab == std::string_view::npos ? input.size() : tab;
        columns.emplace_back(input.data() + start, end - start);
        if (tab == std::string_view::npos) break;
        start = tab + 1U;
    }
    if (columns.size() != config.fields.size() + 1U) return false;
    const auto key = trimExpected(columns.front());
    if (key.empty()) return false;
    record = Record{};
    record.version = version;
    if (config.keyType == KeyType::Int32) {
        std::int32_t keyValue = 0;
        const auto result = std::from_chars(key.data(), key.data() + key.size(), keyValue);
        if (result.ec != std::errc{} || result.ptr != key.data() + key.size()) return false;
        record.key = std::to_string(keyValue);
    } else {
        record.key.assign(key);
    }
    record.fields.reserve(config.fields.size());
    for (std::size_t i = 0; i < config.fields.size(); ++i) {
        const auto value = columns[i + 1U];
        if (config.fields[i].type == FieldType::String) {
            record.fields.emplace_back(std::string(value));
        } else {
            const auto numeric = trimExpected(value);
            std::int32_t number = 0;
            const auto result = std::from_chars(numeric.data(), numeric.data() + numeric.size(), number);
            if (numeric.empty() || result.ec != std::errc{} || result.ptr != numeric.data() + numeric.size()) return false;
            record.fields.emplace_back(number);
        }
    }
    return true;
}

std::uint64_t makeVersion(std::size_t source, std::uint64_t row) {
    constexpr std::uint64_t mask = (std::uint64_t{1} << 48U) - 1U;
    if (source > 0xFFFFU || row > mask) throw std::runtime_error("Source version range exceeded");
    return (static_cast<std::uint64_t>(source) << 48U) | row;
}

} // namespace dkv::process_detail
