
#include "ProcessInternal.h"

#include <algorithm>
#include <array>
#include <bit>
#include <charconv>
#include <climits>
#include <cstring>
#include <limits>
#include <stdexcept>
#include <string>
#include <vector>

#if defined(_WIN32)
#include <winsock2.h>
#else
#include <cerrno>
#include <sys/socket.h>
#endif

namespace dkv::process_detail
{

void put16(std::uint8_t* out, std::uint16_t v)
{
    out[0] = static_cast<std::uint8_t>(v >> 8U);
    out[1] = static_cast<std::uint8_t>(v);
}

void put32(std::uint8_t* out, std::uint32_t v)
{
    out[0] = static_cast<std::uint8_t>(v >> 24U);
    out[1] = static_cast<std::uint8_t>(v >> 16U);
    out[2] = static_cast<std::uint8_t>(v >> 8U);
    out[3] = static_cast<std::uint8_t>(v);
}

void put64(std::uint8_t* out, std::uint64_t v)
{
    for (int i = 7; i >= 0; --i)
    {
        out[i] = static_cast<std::uint8_t>(v);
        v >>= 8U;
    }
}

std::uint16_t get16(const std::uint8_t* p)
{
    return static_cast<std::uint16_t>((static_cast<std::uint16_t>(p[0]) << 8U) | p[1]);
}

std::uint32_t get32(const std::uint8_t* p)
{
    return (static_cast<std::uint32_t>(p[0]) << 24U) | (static_cast<std::uint32_t>(p[1]) << 16U) |
           (static_cast<std::uint32_t>(p[2]) << 8U) | p[3];
}

std::uint64_t get64(const std::uint8_t* p)
{
    std::uint64_t v = 0;

    for (std::size_t i = 0; i < 8; ++i)
    {
        v = (v << 8U) | p[i];
    }

    return v;
}

// Transfers exactly the requested number of bytes.
//
// On failure, errorMessage contains the transfer direction,
// number of bytes transferred, expected bytes, and OS error code.
bool transferAll(NativeSocket socket, std::uint8_t* data, std::size_t bytes, bool sending,
                 std::string& errorMessage)
{

    std::size_t offset = 0;

    while (offset < bytes)
    {

#if defined(_WIN32)

        const int chunkSize = static_cast<int>(std::min<std::size_t>(bytes - offset, INT_MAX));

        const int amount =
            sending ? ::send(socket, reinterpret_cast<const char*>(data + offset), chunkSize, 0)
                    : ::recv(socket, reinterpret_cast<char*>(data + offset), chunkSize, 0);

        if (amount == SOCKET_ERROR)
        {

            const int errorCode = WSAGetLastError();

            if (errorCode == WSAEINTR)
            {
                continue;
            }

            errorMessage = std::string(sending ? "send" : "recv") +
                           " failed. Windows socket error=" + std::to_string(errorCode) +
                           ", transferred=" + std::to_string(offset) +
                           ", expected=" + std::to_string(bytes);

            return false;
        }

#else

        const auto amount = sending ? ::send(socket, data + offset, bytes - offset, MSG_NOSIGNAL)
                                    : ::recv(socket, data + offset, bytes - offset, 0);

        if (amount < 0)
        {

            const int errorCode = errno;

            if (errorCode == EINTR)
            {
                continue;
            }

            errorMessage = std::string(sending ? "send" : "recv") +
                           " failed. errno=" + std::to_string(errorCode) +
                           ", transferred=" + std::to_string(offset) +
                           ", expected=" + std::to_string(bytes);

            return false;
        }

#endif

        if (amount == 0)
        {

            errorMessage =
                std::string(sending ? "send" : "recv") + " returned zero (connection closed). " +
                "transferred=" + std::to_string(offset) + ", expected=" + std::to_string(bytes);

            return false;
        }

        offset += static_cast<std::size_t>(amount);
    }

    return true;
}

void sendFrame(NativeSocket socket, MessageType type, std::uint32_t source,
               std::uint32_t destination, const std::vector<std::uint8_t>& payload)
{

    if (payload.size() > kMaxFrameBytes)
    {
        throw std::runtime_error("TCP frame exceeds 16 MiB limit");
    }

    std::array<std::uint8_t, kHeaderBytes> header{};

    put32(header.data(), kMagic);
    put16(header.data() + 4, kProtocolVersion);

    header[6] = static_cast<std::uint8_t>(type);
    header[7] = 0;

    put32(header.data() + 8, source);
    put32(header.data() + 12, destination);

    put32(header.data() + 16, static_cast<std::uint32_t>(payload.size()));

    std::string errorMessage;

    if (!transferAll(socket, header.data(), header.size(), true, errorMessage))
    {

        throw std::runtime_error("TCP send failed while sending frame header: " + errorMessage);
    }

    if (!payload.empty())
    {

        if (!transferAll(socket, const_cast<std::uint8_t*>(payload.data()), payload.size(), true,
                         errorMessage))
        {

            throw std::runtime_error("TCP send failed while sending frame payload: " +
                                     errorMessage);
        }
    }
}

Frame recvFrame(NativeSocket socket)
{

    std::array<std::uint8_t, kHeaderBytes> header{};

    std::string errorMessage;

    // Receive frame header.
    if (!transferAll(socket, header.data(), header.size(), false, errorMessage))
    {

        throw std::runtime_error("TCP receive failed while reading frame header: " + errorMessage);
    }

    // Validate frame header.
    if (get32(header.data()) != kMagic || get16(header.data() + 4) != kProtocolVersion ||
        header[7] != 0)
    {

        throw std::runtime_error("Invalid DKV protocol header");
    }

    const auto rawType = header[6];

    if (rawType < static_cast<std::uint8_t>(MessageType::Hello) ||
        rawType > static_cast<std::uint8_t>(MessageType::Error))
    {

        throw std::runtime_error("Unknown DKV message type");
    }

    const auto length = get32(header.data() + 16);

    if (length > kMaxFrameBytes)
    {
        throw std::runtime_error("Incoming TCP frame exceeds 16 MiB limit. "
                                 "Received length=" +
                                 std::to_string(length));
    }

    Frame frame;

    frame.type = static_cast<MessageType>(rawType);
    frame.source = get32(header.data() + 8);
    frame.destination = get32(header.data() + 12);

    frame.payload.resize(length);

    // Receive frame payload.
    if (length != 0)
    {

        if (!transferAll(socket, frame.payload.data(), length, false, errorMessage))
        {

            throw std::runtime_error("Truncated DKV frame payload. "
                                     "Source=" +
                                     std::to_string(frame.source) +
                                     ", destination=" + std::to_string(frame.destination) +
                                     ", messageType=" + std::to_string(rawType) +
                                     ", payloadLength=" + std::to_string(length) + ". " +
                                     errorMessage);
        }
    }

    return frame;
}

void appendString(std::vector<std::uint8_t>& out, const std::string& value)
{

    if (value.size() > std::numeric_limits<std::uint32_t>::max())
    {

        throw std::runtime_error("String exceeds wire limit");
    }

    const auto at = out.size();

    out.resize(at + 4);

    put32(out.data() + at, static_cast<std::uint32_t>(value.size()));

    out.insert(out.end(), value.begin(), value.end());
}

std::string readString(const std::vector<std::uint8_t>& in, std::size_t& pos)
{

    if (pos > in.size() || in.size() - pos < 4)
    {
        throw std::runtime_error("Truncated string length");
    }

    const auto length = get32(in.data() + pos);

    pos += 4;

    if (length > in.size() - pos)
    {
        throw std::runtime_error("Truncated string value");
    }

    std::string value(reinterpret_cast<const char*>(in.data() + pos), length);

    pos += length;

    return value;
}

std::vector<std::uint8_t> encodeRecordWire(const Record& record)
{

    if (record.fields.size() > std::numeric_limits<std::uint32_t>::max())
    {

        throw std::runtime_error("Too many fields for wire record");
    }

    std::vector<std::uint8_t> out;

    appendString(out, record.key);

    auto at = out.size();

    out.resize(at + 8);

    put64(out.data() + at, record.version);

    at = out.size();

    out.resize(at + 4);

    put32(out.data() + at, static_cast<std::uint32_t>(record.fields.size()));

    for (const auto& field : record.fields)
    {

        if (const auto* text = std::get_if<std::string>(&field))
        {

            out.push_back(0);

            appendString(out, *text);
        }
        else
        {

            out.push_back(1);

            at = out.size();

            out.resize(at + 4);

            put32(out.data() + at, static_cast<std::uint32_t>(std::get<std::int32_t>(field)));
        }
    }

    return out;
}

Record decodeRecordWire(const std::vector<std::uint8_t>& in, const Config& config)
{

    std::size_t pos = 0;

    Record record;

    record.key = readString(in, pos);

    if (record.key.empty())
    {
        throw std::runtime_error("Wire record key cannot be empty");
    }

    if (config.keyType == KeyType::Int32)
    {

        std::int32_t keyValue = 0;

        const auto result =
            std::from_chars(record.key.data(), record.key.data() + record.key.size(), keyValue);

        if (result.ec != std::errc{} || result.ptr != record.key.data() + record.key.size() ||
            std::to_string(keyValue) != record.key)
        {

            throw std::runtime_error("Wire int32 key is not canonical");
        }
    }

    if (pos > in.size() || in.size() - pos < 12)
    {
        throw std::runtime_error("Truncated record metadata");
    }

    record.version = get64(in.data() + pos);

    pos += 8;

    const auto count = get32(in.data() + pos);

    pos += 4;

    if (count != config.fields.size())
    {
        throw std::runtime_error("Wire record schema mismatch");
    }

    record.fields.reserve(count);

    for (std::uint32_t i = 0; i < count; ++i)
    {

        if (pos >= in.size())
        {
            throw std::runtime_error("Truncated field type");
        }

        const auto type = in[pos++];

        if (type == 0)
        {

            if (config.fields[i].type != FieldType::String)
            {
                throw std::runtime_error("Wire field type mismatch");
            }

            record.fields.emplace_back(readString(in, pos));
        }
        else if (type == 1)
        {

            if (config.fields[i].type != FieldType::Int32 || pos > in.size() || in.size() - pos < 4)
            {

                throw std::runtime_error("Invalid int32 field");
            }

            record.fields.emplace_back(std::bit_cast<std::int32_t>(get32(in.data() + pos)));

            pos += 4;
        }
        else
        {

            throw std::runtime_error("Unknown wire field type");
        }
    }

    if (pos != in.size())
    {
        throw std::runtime_error("Trailing bytes in record");
    }

    return record;
}

std::vector<std::uint8_t> encodeBatchWire(const std::vector<Record>& records)
{

    if (records.size() > std::numeric_limits<std::uint32_t>::max())
    {

        throw std::runtime_error("Too many records in wire batch");
    }

    std::vector<std::uint8_t> out;

    const auto at = out.size();

    out.resize(4);

    put32(out.data() + at, static_cast<std::uint32_t>(records.size()));

    for (const auto& record : records)
    {

        auto bytes = encodeRecordWire(record);

        const auto p = out.size();

        out.resize(p + 4);

        put32(out.data() + p, static_cast<std::uint32_t>(bytes.size()));

        out.insert(out.end(), bytes.begin(), bytes.end());
    }

    return out;
}

std::vector<Record> decodeBatchWire(const std::vector<std::uint8_t>& in, const Config& config)
{

    if (in.size() < 4)
    {
        throw std::runtime_error("Truncated batch");
    }

    std::size_t pos = 4;

    const auto count = get32(in.data());

    if (count == 0 || count > config.batchSize || count > 65536U || count > (in.size() - 4U) / 4U)
    {

        throw std::runtime_error("Batch count exceeds configured or encoded limits");
    }

    std::vector<Record> records;

    records.reserve(count);

    for (std::uint32_t i = 0; i < count; ++i)
    {

        if (pos > in.size() || in.size() - pos < 4)
        {
            throw std::runtime_error("Truncated batch record length");
        }

        const auto n = get32(in.data() + pos);

        pos += 4;

        if (n > in.size() - pos)
        {
            throw std::runtime_error("Truncated batch record");
        }

        std::vector<std::uint8_t> bytes(in.begin() + static_cast<std::ptrdiff_t>(pos),
                                        in.begin() + static_cast<std::ptrdiff_t>(pos + n));

        pos += n;

        records.push_back(decodeRecordWire(bytes, config));
    }

    if (pos != in.size())
    {
        throw std::runtime_error("Trailing bytes in batch");
    }

    return records;
}

} // namespace dkv::process_detail
