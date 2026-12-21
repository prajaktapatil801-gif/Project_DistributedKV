#include "dkv/ProcessCluster.h"

#include <charconv>
#include <exception>
#include <iostream>
#include <string>

int main(int argc, char* argv[])
{
    try
    {
        if (argc != 4 || std::string(argv[1]) != "--node")
        {
            std::cerr << "Usage: dkv_node --node <config-file> <node-id>\n";
            return 2;
        }
        std::size_t nodeId = 0;
        const std::string value(argv[3]);
        const auto parsed = std::from_chars(value.data(), value.data() + value.size(), nodeId);
        if (parsed.ec != std::errc{} || parsed.ptr != value.data() + value.size())
            throw std::runtime_error("Invalid node id");
        return dkv::runNodeProcess(argv[2], nodeId);
    }
    catch (const std::exception& error)
    {
        std::cerr << "Node process error: " << error.what() << '\n';
        return 1;
    }
}
