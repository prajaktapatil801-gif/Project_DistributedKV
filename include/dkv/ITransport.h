#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

namespace dkv
{
    class ITransport
    {
    public:
        virtual ~ITransport() = default;

        virtual bool connect(std::size_t nodeId) = 0;

        virtual bool send(
            std::size_t destination,
            std::vector<std::uint8_t>& bytes) = 0;

        virtual bool recv(
            std::size_t nodeId,
            std::vector<std::uint8_t>& bytes) = 0;

        virtual void close() = 0;
    };
}