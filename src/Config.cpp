
#include "dkv/Config.h"

#include <charconv>
#include <fstream>
#include <limits>
#include <stdexcept>
#include <string>
#include <system_error>
#include <unordered_set>
#include <utility>

namespace dkv
{
    namespace
    {
        std::string trim(const std::string& value)
        {
            const auto first =
                value.find_first_not_of(" \t\r\n");

            if (first == std::string::npos)
            {
                return {};
            }

            const auto last =
                value.find_last_not_of(" \t\r\n");

            return value.substr(first, last - first + 1);
        }

        std::size_t parseSize(
            const std::string& value,
            const std::string& key)
        {
            if (value.empty() || value.front() == '-')
            {
                throw std::runtime_error(
                    "Invalid non-negative numeric configuration value for: "
                    + key);
            }

            unsigned long long parsed = 0;

            const auto result = std::from_chars(
                value.data(),
                value.data() + value.size(),
                parsed);

            if (result.ec != std::errc{} ||
                result.ptr != value.data() + value.size() ||
                parsed > static_cast<unsigned long long>(
                    std::numeric_limits<std::size_t>::max()))
            {
                throw std::runtime_error(
                    "Invalid or out-of-range numeric configuration value for: "
                    + key);
            }

            return static_cast<std::size_t>(parsed);
        }
    }

    Config Config::load(const std::filesystem::path& path)
    {
        std::ifstream input(path);

        if (!input)
        {
            throw std::runtime_error(
                "Cannot open configuration: " + path.string());
        }

        Config config;

        std::string line;
        std::size_t lineNumber = 0;

        // Tracks every configuration key, including node.N.file entries.
        std::unordered_set<std::string> seenKeys;

        while (std::getline(input, line))
        {
            ++lineNumber;

            line = trim(line);

            if (line.empty() || line.front() == '#')
            {
                continue;
            }

            const auto separator = line.find('=');

            if (separator == std::string::npos)
            {
                throw std::runtime_error(
                    "Expected key=value at config line "
                    + std::to_string(lineNumber));
            }

            const auto key =
                trim(line.substr(0, separator));

            const auto value =
                trim(line.substr(separator + 1));

            if (key.empty())
            {
                throw std::runtime_error(
                    "Empty configuration key at line "
                    + std::to_string(lineNumber));
            }

            // Reject duplicate configuration keys.
            if (!seenKeys.insert(key).second)
            {
                throw std::runtime_error(
                    "Duplicate configuration key '" + key
                    + "' at line "
                    + std::to_string(lineNumber));
            }

            if (key == "nodes")
            {
                config.nodeCount = parseSize(value, key);
            }
            else if (key == "queue_capacity")
            {
                config.queueCapacity = parseSize(value, key);
            }
            else if (key == "batch_size")
            {
                config.batchSize = parseSize(value, key);
            }
            else if (key == "max_record_bytes")
            {
                config.maxRecordBytes = parseSize(value, key);
            }
            else if (key == "base_port")
            {
                const auto parsed = parseSize(value, key);
                if (parsed > 65535U) throw std::runtime_error("base_port must be <= 65535");
                config.basePort = static_cast<std::uint16_t>(parsed);
            }
            else if (key == "socket_timeout_ms")
            {
                const auto parsed = parseSize(value, key);
                if (parsed == 0 || parsed > 300000U) throw std::runtime_error("socket_timeout_ms must be 1..300000");
                config.socketTimeoutMs = static_cast<std::uint32_t>(parsed);
            }
            else if (key == "expected_keys_per_node")
            {
                config.expectedKeysPerNode = parseSize(value, key);
            }
            else if (key == "key_type")
            {
                if (value == "string")
                {
                    config.keyType = KeyType::String;
                }
                else if (value == "int32")
                {
                    config.keyType = KeyType::Int32;
                }
                else
                {
                    throw std::runtime_error(
                        "Unsupported key_type: " + value);
                }
            }
            else if (key == "duplicate_policy")
            {
                if (value == "first_write_wins")
                {
                    config.duplicatePolicy =
                        DuplicatePolicy::FirstWriteWins;
                }
                else if (value == "last_write_wins")
                {
                    config.duplicatePolicy =
                        DuplicatePolicy::LastWriteWins;
                }
                else if (value == "reject")
                {
                    config.duplicatePolicy =
                        DuplicatePolicy::Reject;
                }
                else
                {
                    throw std::runtime_error(
                        "Unknown duplicate_policy: " + value);
                }
            }
            else if (key == "schema")
            {
                config.fields.clear();

                std::size_t start = 0;

                while (start <= value.size())
                {
                    const auto comma =
                        value.find(',', start);

                    const auto token = trim(
                        value.substr(
                            start,
                            comma == std::string::npos
                            ? comma
                            : comma - start));

                    if (token.empty())
                    {
                        throw std::runtime_error(
                            "Empty schema field definition");
                    }

                    const auto colon =
                        token.find(':');

                    if (colon == std::string::npos)
                    {
                        throw std::runtime_error(
                            "Invalid schema field: " + token);
                    }

                    FieldDefinition field;

                    field.name =
                        trim(token.substr(0, colon));

                    const auto type =
                        trim(token.substr(colon + 1));

                    if (field.name.empty() || type.empty())
                    {
                        throw std::runtime_error(
                            "Schema field name and type cannot be empty: "
                            + token);
                    }

                    if (type == "string")
                    {
                        field.type = FieldType::String;
                    }
                    else if (type == "int32")
                    {
                        field.type = FieldType::Int32;
                    }
                    else
                    {
                        throw std::runtime_error(
                            "Unsupported schema type: " + type);
                    }

                    config.fields.push_back(
                        std::move(field));

                    if (comma == std::string::npos)
                    {
                        break;
                    }

                    start = comma + 1;
                }
            }
            else if (
                key.rfind("node.", 0) == 0 &&
                key.size() > 5 &&
                key.ends_with(".file"))
            {
                const auto idText =
                    key.substr(5, key.size() - 10);

                const auto id =
                    parseSize(idText, key);

                if (id >= 5)
                {
                    throw std::runtime_error(
                        "Node ID exceeds supported maximum: " + key);
                }

                if (config.nodes.size() <= id)
                {
                    config.nodes.resize(id + 1);
                }

                config.nodes[id].id = id;

                config.nodes[id].inputFile =
                    std::filesystem::path(value);

                if (!config.nodes[id].inputFile.empty() &&
                    config.nodes[id].inputFile.is_relative())
                {
                    config.nodes[id].inputFile =
                        std::filesystem::absolute(path).parent_path()
                        / config.nodes[id].inputFile;
                }
            }
            else
            {
                throw std::runtime_error(
                    "Unknown configuration key: " + key);
            }
        }

        // Detect file read errors after processing all available lines.
        if (input.bad())
        {
            throw std::runtime_error(
                "Error reading configuration file: " + path.string());
        }

        config.validate();

        return config;
    }

    void Config::validate() const
    {
        if (nodeCount == 0 || nodeCount > 5)
        {
            throw std::runtime_error(
                "Node count must be between 1 and 5");
        }

        if (static_cast<std::size_t>(basePort) + nodeCount > 65535U)
        {
            throw std::runtime_error("Configured node and audit port range exceeds 65535");
        }

        if (queueCapacity == 0)
        {
            throw std::runtime_error(
                "Queue capacity must be greater than zero");
        }

        if (batchSize == 0)
        {
            throw std::runtime_error(
                "Batch size must be greater than zero");
        }

        if (batchSize > 65536U)
        {
            throw std::runtime_error("batch_size must not exceed 65536 records");
        }

        if (maxRecordBytes == 0)
        {
            throw std::runtime_error(
                "Maximum record size must be greater than zero");
        }

        if (maxRecordBytes > 16U * 1024U * 1024U - 4096U)
        {
            throw std::runtime_error("max_record_bytes must leave room for the bounded TCP frame header");
        }

        if (fields.empty())
        {
            throw std::runtime_error(
                "Schema must contain at least one field");
        }

        if (fields.size() > 512U || maxRecordBytes + 64U + fields.size() * 4U > 16U * 1024U * 1024U)
        {
            throw std::runtime_error("Schema and max_record_bytes exceed the TCP frame budget");
        }

        std::unordered_set<std::string> fieldNames;

        for (const auto& field : fields)
        {
            if (field.name.empty())
            {
                throw std::runtime_error(
                    "Schema field name cannot be empty");
            }

            if (!fieldNames.insert(field.name).second)
            {
                throw std::runtime_error(
                    "Duplicate schema field: " + field.name);
            }
        }

        // Nodes without input files are valid receiver-only nodes.
        if (nodes.size() > nodeCount)
        {
            throw std::runtime_error(
                "Input file configuration contains an invalid node ID");
        }

        bool hasInputFile = false;

        for (std::size_t i = 0; i < nodes.size(); ++i)
        {
            const auto& node = nodes[i];

            if (node.inputFile.empty())
            {
                continue;
            }

            hasInputFile = true;

            if (node.id != i)
            {
                throw std::runtime_error(
                    "Invalid node ID in input file configuration");
            }

            if (node.id >= nodeCount)
            {
                throw std::runtime_error(
                    "Input file configured for an invalid node ID");
            }

            if (node.inputFile.filename().empty())
            {
                throw std::runtime_error(
                    "Invalid input file path for node "
                    + std::to_string(node.id));
            }
        }

        if (!hasInputFile)
        {
            throw std::runtime_error(
                "No input files configured for any node");
        }
    }

} // namespace dkv
