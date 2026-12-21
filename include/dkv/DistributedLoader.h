#pragma once

#include "dkv/Config.h"
#include "dkv/NodeStorage.h"
#include "dkv/Types.h"

#include <atomic>
#include <memory>
#include <vector>
namespace dkv {

class DistributedLoader final {
public:
    explicit DistributedLoader(Config config);
    LoadStatistics run();
    bool verify() const;
    const std::vector<std::shared_ptr<NodeStorage>>& nodes() const noexcept;

private:
    Config config_;
    std::vector<std::shared_ptr<NodeStorage>> nodes_;
    bool hasRun_{false};
    std::atomic<bool> cancellationRequested_{ false };
};

} // namespace dkv
