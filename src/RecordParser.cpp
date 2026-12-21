
#include "dkv/RecordParser.h"

#include <charconv>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

namespace dkv
{
    namespace
    {
        std::string_view trimNumeric(
            std::string_view value) noexcept
        {
            constexpr std::string_view whitespace = " \r\n";

            const auto first =
                value.find_first_not_of(whitespace);

            if (first == std::string_view::npos)
            {
                return {};
            }

            const auto last =
                value.find_last_not_of(whitespace);

            return value.substr(
                first,
                last - first + 1);
        }
    }

    RecordParser::RecordParser(const Config& config) noexcept
        : config_(config)
    {
    }

    Record RecordParser::parse(
        std::string_view line,
        std::uint64_t version) const
    {
        // Remove the CR character from Windows CRLF input.
        if (!line.empty() && line.back() == '\r')
        {
            line.remove_suffix(1);
        }

        // Split the record using tab delimiters.
        // Empty fields are preserved.
        std::vector<std::string_view> tokens;

        tokens.reserve(config_.fields.size() + 1);

        std::size_t start = 0;

        while (start <= line.size())
        {
            const auto end = line.find('\t', start);

            tokens.push_back(
                line.substr(
                    start,
                    end == std::string_view::npos
                    ? end
                    : end - start));

            if (end == std::string_view::npos)
            {
                break;
            }

            start = end + 1;
        }

        // One key plus the configured number of fields is expected.
        if (tokens.size() != config_.fields.size() + 1)
        {
            throw ParseError(
                "Column count does not match schema");
        }

        // Validate the record key.
        const auto key = trimNumeric(tokens.front());

        if (key.empty())
        {
            throw ParseError(
                "Record key cannot be empty");
        }

        Record record;

        record.version = version;

        if (config_.keyType == KeyType::Int32)
        {
            std::int32_t keyValue{};

            const auto result = std::from_chars(
                key.data(),
                key.data() + key.size(),
                keyValue);

            if (result.ec != std::errc{} ||
                result.ptr != key.data() + key.size())
            {
                throw ParseError(
                    "Invalid int32 key");
            }

            // Canonicalize numeric keys.
            record.key = std::to_string(keyValue);
        }
        else
        {
            record.key.assign(key);
        }

        record.fields.reserve(config_.fields.size());

        for (std::size_t i = 0;
            i < config_.fields.size();
            ++i)
        {
            const auto raw = tokens[i + 1];

            if (config_.fields[i].type == FieldType::String)
            {
                // Preserve string whitespace exactly.
                record.fields.emplace_back(
                    std::string(raw));
            }
            else
            {
                const auto value = trimNumeric(raw);

                std::int32_t integerValue{};

                const auto result = std::from_chars(
                    value.data(),
                    value.data() + value.size(),
                    integerValue);

                if (value.empty() ||
                    result.ec != std::errc{} ||
                    result.ptr != value.data() + value.size())
                {
                    throw ParseError(
                        "Invalid int32 value in field: "
                        + config_.fields[i].name);
                }

                record.fields.emplace_back(integerValue);
            }
        }

        return record;
    }

} // namespace dkv
