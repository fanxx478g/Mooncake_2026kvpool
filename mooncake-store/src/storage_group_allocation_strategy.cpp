#include "storage_group_allocation_strategy.h"

#include <algorithm>
#include <cmath>
#include <limits>
#include <optional>
#include <vector>

#include <glog/logging.h>

#include "segment.h"

namespace mooncake {

tl::expected<std::vector<Replica>, ErrorCode>
StorageGroupAllocationStrategy::Allocate(
    const AllocatorManager& allocator_manager, size_t slice_length,
    size_t replica_num, const std::vector<std::string>& preferred_segments,
    const std::set<std::string>& excluded_segments,
    ReplicaType replica_type) {
    return AllocateImpl(allocator_manager, nullptr, slice_length, replica_num,
                        preferred_segments, excluded_segments, replica_type);
}

tl::expected<std::vector<Replica>, ErrorCode>
StorageGroupAllocationStrategy::Allocate(
    const ScopedAllocatorAccess& placement, size_t slice_length,
    size_t replica_num, const std::vector<std::string>& preferred_segments,
    const std::set<std::string>& excluded_segments,
    ReplicaType replica_type) {
    return AllocateImpl(placement.getAllocatorManager(), &placement,
                        slice_length, replica_num, preferred_segments,
                        excluded_segments, replica_type);
}

tl::expected<std::vector<Replica>, ErrorCode>
StorageGroupAllocationStrategy::AllocateImpl(
    const AllocatorManager& allocator_manager,
    const ScopedAllocatorAccess* placement, size_t slice_length,
    size_t replica_num, const std::vector<std::string>& preferred_segments,
    const std::set<std::string>& excluded_segments,
    ReplicaType replica_type) {
    if (slice_length == 0 || replica_num == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    if (replica_type != ReplicaType::MEMORY || !topology_ ||
        topology_->storageGroupNum() == 0) {
        if (placement) {
            return fallback_->Allocate(*placement, slice_length, replica_num,
                                       preferred_segments, excluded_segments,
                                       replica_type);
        }
        return fallback_->Allocate(allocator_manager, slice_length, replica_num,
                                   preferred_segments, excluded_segments,
                                   replica_type);
    }

    struct Candidate {
        std::string name;
        std::optional<UUID> owner;
        std::optional<double> score;
        size_t preference_rank{std::numeric_limits<size_t>::max()};
    };

    std::set<std::string> blacklist;
    {
        std::lock_guard<std::mutex> lock(blacklist_mutex_);
        const auto now = std::chrono::steady_clock::now();
        for (auto it = blacklisted_segments_.begin();
             it != blacklisted_segments_.end();) {
            if (it->second <= now) {
                it = blacklisted_segments_.erase(it);
            } else {
                blacklist.insert(it->first);
                ++it;
            }
        }
    }

    std::vector<Replica> replicas;
    std::set<std::string> selected_segments;
    replicas.reserve(topology_->storageGroupNum());
    for (size_t group_index = 0; group_index < topology_->storageGroupNum();
         ++group_index) {
        std::vector<Candidate> candidates;
        for (const auto& segment : topology_->storageGroup(group_index)) {
            if (excluded_segments.contains(segment.name) ||
                selected_segments.contains(segment.name) ||
                blacklist.contains(segment.name) ||
                allocator_manager.getAllocators(segment.name) == nullptr) {
                continue;
            }
            Candidate candidate{
                segment.name,
                placement ? placement->GetOwnerClientId(segment.name)
                          : std::nullopt,
                std::nullopt,
                std::numeric_limits<size_t>::max()};
            const auto preferred = std::find(preferred_segments.begin(),
                                             preferred_segments.end(),
                                             segment.name);
            if (preferred != preferred_segments.end()) {
                candidate.preference_rank = static_cast<size_t>(
                    std::distance(preferred_segments.begin(), preferred));
            }
            candidates.push_back(std::move(candidate));
        }

        // Score once per request. Incomplete matrices make a candidate
        // unranked, never ineligible; stable ordering is the deterministic
        // fallback until observations become available.
        for (auto& candidate : candidates) {
            if (!candidate.owner) {
                continue;
            }
            double score = 0.0;
            bool complete = true;
            for (const auto& peer : candidates) {
                if (&peer == &candidate) {
                    continue;
                }
                if (!peer.owner) {
                    complete = false;
                    break;
                }
                const auto cost = costs_.EstimateCostUs(
                    *candidate.owner, *peer.owner, slice_length);
                if (!cost) {
                    complete = false;
                    break;
                }
                score += *cost;
            }
            if (complete && std::isfinite(score)) {
                candidate.score = score;
            }
        }
        std::stable_sort(candidates.begin(), candidates.end(),
                         [](const Candidate& left, const Candidate& right) {
                             if (left.score.has_value() !=
                                 right.score.has_value()) {
                                 return left.score.has_value();
                             }
                             if (!left.score) {
                                 return left.preference_rank <
                                        right.preference_rank;
                             }
                             return *left.score < *right.score;
                         });

        for (const auto& candidate : candidates) {
            auto replica =
                AllocateFrom(allocator_manager, slice_length, candidate.name);
            if (replica) {
                selected_segments.insert(candidate.name);
                replicas.push_back(std::move(*replica));
                break;
            }
            if (replica.error() == ErrorCode::NO_AVAILABLE_HANDLE) {
                std::lock_guard<std::mutex> lock(blacklist_mutex_);
                blacklisted_segments_[candidate.name] =
                    std::chrono::steady_clock::now() +
                    kAllocationFailureCooldown;
            }
            VLOG(2) << "Storage-group allocation failed on segment="
                    << candidate.name << ", error=" << replica.error();
        }
    }

    if (replicas.empty()) {
        return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
    }
    return replicas;
}

tl::expected<Replica, ErrorCode> StorageGroupAllocationStrategy::AllocateFrom(
    const AllocatorManager& allocator_manager, size_t slice_length,
    const std::string& segment_name) {
    if (slice_length == 0 || segment_name.empty()) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto* allocators = allocator_manager.getAllocators(segment_name);
    if (allocators == nullptr || allocators->empty()) {
        return tl::make_unexpected(ErrorCode::SEGMENT_NOT_FOUND);
    }
    for (const auto& allocator : *allocators) {
        if (auto buffer = allocator->allocate(slice_length)) {
            return Replica{std::move(buffer), ReplicaStatus::PROCESSING,
                           ReplicaType::MEMORY};
        }
    }
    return tl::make_unexpected(ErrorCode::NO_AVAILABLE_HANDLE);
}

void StorageGroupAllocationStrategy::ReAddCandidates(
    const std::set<std::string>& segment_names) {
    std::lock_guard<std::mutex> lock(blacklist_mutex_);
    for (const auto& name : segment_names) {
        blacklisted_segments_.erase(name);
    }
}

}  // namespace mooncake
