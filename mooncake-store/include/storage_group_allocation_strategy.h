#pragma once

#include <chrono>
#include <memory>
#include <mutex>
#include <set>
#include <unordered_map>

#include "allocation_strategy.h"
#include "network_transfer_cost.h"
#include "storage_group.h"

namespace mooncake {

// Allocates one MEMORY replica in each configured storage group. Within a
// group, the medoid (minimum total cost to all other candidates) is preferred.
// Candidates without a complete cost score remain usable as ordered fallbacks.
class StorageGroupAllocationStrategy final : public AllocationStrategy {
   public:
    StorageGroupAllocationStrategy(
        std::shared_ptr<const StorageGroupManager> topology,
        const NetworkTransferCostTable& costs,
        std::shared_ptr<AllocationStrategy> fallback =
            std::make_shared<RandomAllocationStrategy>())
        : topology_(std::move(topology)),
          costs_(costs),
          fallback_(std::move(fallback)) {}

    tl::expected<std::vector<Replica>, ErrorCode> Allocate(
        const AllocatorManager& allocator_manager, size_t slice_length,
        size_t replica_num = 1,
        const std::vector<std::string>& preferred_segments = {},
        const std::set<std::string>& excluded_segments = {},
        ReplicaType replica_type = ReplicaType::MEMORY) override;

    tl::expected<std::vector<Replica>, ErrorCode> Allocate(
        const ScopedAllocatorAccess& placement, size_t slice_length,
        size_t replica_num = 1,
        const std::vector<std::string>& preferred_segments = {},
        const std::set<std::string>& excluded_segments = {},
        ReplicaType replica_type = ReplicaType::MEMORY) override;

    tl::expected<Replica, ErrorCode> AllocateFrom(
        const AllocatorManager& allocator_manager, size_t slice_length,
        const std::string& segment_name) override;

    void ReAddCandidates(const std::set<std::string>& segment_names);

   private:
    tl::expected<std::vector<Replica>, ErrorCode> AllocateImpl(
        const AllocatorManager& allocator_manager,
        const ScopedAllocatorAccess* placement, size_t slice_length,
        size_t replica_num,
        const std::vector<std::string>& preferred_segments,
        const std::set<std::string>& excluded_segments,
        ReplicaType replica_type);

    std::shared_ptr<const StorageGroupManager> topology_;
    const NetworkTransferCostTable& costs_;
    std::mutex blacklist_mutex_;
    std::unordered_map<std::string, std::chrono::steady_clock::time_point>
        blacklisted_segments_;
    static constexpr std::chrono::seconds kAllocationFailureCooldown{5};
    std::shared_ptr<AllocationStrategy> fallback_;
};

}  // namespace mooncake
