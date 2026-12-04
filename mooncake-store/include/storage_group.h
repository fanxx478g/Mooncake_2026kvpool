#pragma once

#include <optional>
#include <string>
#include <vector>

#include "types.h"

namespace mooncake {

class SegmentManager;

struct StorageGroupJsonSegment {
    std::string group_id;
    std::string ip;
    YLT_REFL(StorageGroupJsonSegment, group_id, ip);
};

struct StorageGroupJsonCluster {
    std::string group_id;
    std::vector<StorageGroupJsonSegment> segments;
    YLT_REFL(StorageGroupJsonCluster, group_id, segments);
};

struct StorageGroupJsonConfig {
    std::vector<StorageGroupJsonCluster> storage_groups;
    YLT_REFL(StorageGroupJsonConfig, storage_groups);
};

// Resolved storage-group topology. Callers reading groups hold the segment
// manager's shared allocation lock; mutations hold its exclusive segment lock.
class StorageGroupManager {
   public:
    size_t storageGroupNum() const { return groups_.size(); }

    const std::vector<Segment>& storageGroup(size_t index) const {
        return groups_.at(index);
    }

    std::optional<std::string> LoadFromJsonString(
        const std::string& json_text, SegmentManager& segment_manager);

    void AddMountedSegment(const Segment& segment);
    void ClearMountedSegments();
    bool RemoveMountedSegment(const std::string& segment_name);

    // Accepts IPv4/hostname endpoints and bracketed IPv6 endpoints. A bare
    // IPv6 literal is returned unchanged instead of being mistaken for a port.
    static std::string ExtractIpFromEndpoint(const std::string& endpoint);

   private:
    std::vector<std::vector<Segment>> groups_;
    std::vector<std::vector<std::string>> group_ips_;
};

std::optional<std::string> ReadStorageGroupsFromJsonFile(
    const std::string& path, StorageGroupManager& manager,
    SegmentManager& segment_manager);

}  // namespace mooncake
