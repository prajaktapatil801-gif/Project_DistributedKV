
#pragma once

#include "dkv/Config.h"
#include "dkv/Types.h"

#include <stdexcept>
#include <string>
#include <string_view>

namespace dkv
{

    // Represents an invalid input record.
    // The loader catches this exception and counts the row as rejected.
    class ParseError : public std::runtime_error
    {
    public:
        explicit ParseError(const std::string& message)
            : std::runtime_error(message)
        {
        }
    };

    class RecordParser final
    {
    public:
        explicit RecordParser(const Config& config) noexcept;

        Record parse(
            std::string_view line,
            std::uint64_t version) const;

    private:
        const Config& config_;
    };

} // namespace dkv
