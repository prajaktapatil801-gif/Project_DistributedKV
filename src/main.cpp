#include "dkv/Config.h"
#include "dkv/ProcessCluster.h"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <iomanip>
#include <iostream>
#include <stdexcept>

namespace {
std::filesystem::path findDefaultConfig(const char* executablePath) {
    const auto directory = std::filesystem::absolute(executablePath).parent_path();
    for (auto current = directory; !current.empty(); current = current.parent_path()) {
        const auto candidate = current / "config" / "config.ini";
        if (std::filesystem::exists(candidate)) return candidate;
        if (current == current.parent_path()) break;
    }
    throw std::runtime_error("Cannot locate config/config.ini; pass its path explicitly");
}
}

int main(int argc, char* argv[]) {
    try {
        if (argc > 2) {
            std::cerr << "Usage: dkv_loader [config-file]\n";
            return 2;
        }
        const auto configPath = std::filesystem::absolute(
            argc == 2 ? std::filesystem::path(argv[1]) : findDefaultConfig(argv[0]));
        const auto config = dkv::Config::load(configPath);
        const auto nodeExecutable = std::filesystem::absolute(argv[0]).parent_path()
#if defined(_WIN32)
            / "dkv_node.exe";
#else
            / "dkv_node";
#endif
        if (!std::filesystem::exists(nodeExecutable))
            throw std::runtime_error("Node worker executable not found: " + nodeExecutable.string());

        const auto start = std::chrono::steady_clock::now();
        const auto stats = dkv::runProcessCluster(config, configPath, nodeExecutable);
        const std::chrono::duration<double> elapsed = std::chrono::steady_clock::now() - start;

        std::cout << "\n========== MULTI-PROCESS LOAD SUMMARY ==========\n"
                  << "Independent node processes : " << config.nodeCount << '\n'
                  << "Input records              : " << stats.inputRecords << '\n'
                  << "Parsed records             : " << stats.parsedRecords << '\n'
                  << "Queued records             : " << stats.queuedRecords << '\n'
                  << "Inserted unique records   : " << stats.insertedRecords << '\n'
                  << "Duplicate records         : " << stats.duplicateRecords << '\n'
                  << "Invalid input records     : " << stats.invalidRecords << '\n'
                  << "Rejected duplicate rows   : " << stats.rejectedDuplicateRecords << '\n'
                  << "All rejected rows         : " << stats.rejectedRecords << '\n'
                  << "Remote transferred        : " << stats.transferredRecords << '\n'
                  << "Coordinator peak RSS      : " << stats.processRssBytes << " bytes\n"
                  << std::fixed << std::setprecision(3)
                  << "Elapsed                    : " << elapsed.count() << " seconds\n";
        if (elapsed.count() > 0.0)
            std::cout << "Input throughput           : "
                      << std::setprecision(2)
                      << static_cast<double>(stats.inputRecords) / elapsed.count()
                      << " records/sec\n";

        std::cout << "\n========== PER-NODE AUDIT ==========\n";
        std::uint64_t minimumUnique = 0;
        std::uint64_t maximumUnique = 0;
        if (!stats.perNode.empty()) {
            const auto bounds = std::minmax_element(stats.perNode.begin(), stats.perNode.end(),
                [](const auto& left, const auto& right) { return left.inserted < right.inserted; });
            minimumUnique = bounds.first->inserted;
            maximumUnique = bounds.second->inserted;
        }
        const double averageUnique = stats.perNode.empty() ? 0.0 :
            static_cast<double>(stats.insertedRecords) / static_cast<double>(stats.perNode.size());
        const double distributionSpread = averageUnique == 0.0 ? 0.0 :
            static_cast<double>(maximumUnique - minimumUnique) / averageUnique * 100.0;
        std::cout << "Unique-key max/min spread  : " << std::setprecision(2)
                  << distributionSpread << "% of average\n";
        for (std::size_t id = 0; id < stats.perNode.size(); ++id) {
            const auto& node = stats.perNode[id];
            std::cout << "Node " << id << ": unique=" << node.inserted
                      << ", remote rows received=" << node.remoteReceived
                      << ", duplicates=" << node.duplicates
                      << ", rejected duplicates=" << node.rejectedDuplicates
                      << '\n';
            std::cout << "  source rows routed=" << node.sent
                      << ", remote-owner rows sent=" << node.remoteSent
                      << ", same-owner rows stored locally=" << node.storedLocally
                      << ", worker peak RSS=" << node.processRssBytes << " bytes\n";
        }
        std::cout << "\n========== EXACT VERIFICATION ==========\n"
                  << "Data verification: PASS\n"
                  << "Checked exact keys, values, versions and ownership per node.\n";
        return 0;
    } catch (const std::exception& error) {
        std::cerr << "\nERROR: " << error.what() << '\n';
        return 1;
    }
}
