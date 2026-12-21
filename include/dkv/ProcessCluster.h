#pragma once

#include "dkv/Config.h"
#include "dkv/Types.h"

#include <filesystem>

namespace dkv {

// Runs one isolated node worker. Intended only for the dkv_node executable.
int runNodeProcess(const std::filesystem::path& configPath,
                   std::size_t nodeId);

// Launches independent node processes, streams records over framed TCP, and
// performs an exact coordinator-side key/value/version audit.
LoadStatistics runProcessCluster(const Config& config,
                                 const std::filesystem::path& configPath,
                                 const std::filesystem::path& nodeExecutable);

} // namespace dkv
