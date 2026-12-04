#include "storage_group.h"

#include <algorithm>
#include <fstream>
#include <sstream>
#include <unordered_map>
#include <unordered_set>

#include "segment.h"

namespace mooncake {

std::string StorageGroupManager::ExtractIpFromEndpoint(
    const std::string& endpoint) {
    if (!endpoint.empty() && endpoint.front() == '[') {
        const size_t closing = endpoint.find(']');
        return closing == std::string::npos ? endpoint
                                            : endpoint.substr(1, closing - 1);
    }
    if (std::count(endpoint.begin(), endpoint.end(), ':') == 1) {
        const size_t separator = endpoint.find(':');
        return endpoint.substr(0, separator);
    }
    return endpoint;
}

std::optional<std::string> StorageGroupManager::LoadFromJsonString(
    const std::string& json_text, SegmentManager& segment_manager) {
    StorageGroupJsonConfig config;
    try {
        struct_json::from_json(config, json_text);
    } catch (const std::exception& error) {
        return std::string("failed to parse storage-group JSON: ") +
               error.what();
    }
    if (config.storage_groups.empty()) {
        return "storage-group configuration contains no groups";
    }

    // Keep one exclusive lock from the mounted snapshot through publication,
    // so a concurrent mount cannot be lost between those two steps.
    auto access = segment_manager.getSegmentAccess();
    std::vector<std::pair<Segment, UUID>> mounted;
    if (access.GetAllSegments(mounted) != ErrorCode::OK) {
        return "failed to enumerate mounted segments";
    }
    std::unordered_map<std::string, std::vector<Segment>> by_ip;
    for (const auto& [segment, client_id] : mounted) {
        (void)client_id;
        by_ip[ExtractIpFromEndpoint(segment.te_endpoint)].push_back(segment);
    }
    for (auto& [_, segments] : by_ip) {
        std::sort(segments.begin(), segments.end(),
                  [](const Segment& left, const Segment& right) {
                      return left.name < right.name;
                  });
    }

    std::vector<std::vector<Segment>> groups;
    std::vector<std::vector<std::string>> group_ips;
    groups.reserve(config.storage_groups.size());
    group_ips.reserve(config.storage_groups.size());
    for (const auto& cluster : config.storage_groups) {
        if (cluster.segments.empty()) {
            return "storage group \"" + cluster.group_id + "\" is empty";
        }
        std::vector<Segment> group;
        std::vector<std::string> ips;
        std::unordered_set<std::string> segment_names;
        for (const auto& entry : cluster.segments) {
            if (entry.ip.empty()) {
                return "storage group \"" + cluster.group_id +
                       "\" contains an empty IP";
            }
            ips.push_back(entry.ip);
            const auto matches = by_ip.find(entry.ip);
            if (matches == by_ip.end()) {
                // Keep the desired IP: AddMountedSegment resolves it when the
                // client mounts, without blocking other groups or nodes.
                continue;
            }
            for (const auto& segment : matches->second) {
                if (segment_names.insert(segment.name).second) {
                    group.push_back(segment);
                }
            }
        }
        groups.push_back(std::move(group));
        group_ips.push_back(std::move(ips));
    }

    groups_ = std::move(groups);
    group_ips_ = std::move(group_ips);
    return std::nullopt;
}

void StorageGroupManager::ClearMountedSegments() {
    for (auto& group : groups_) {
        group.clear();
    }
}

void StorageGroupManager::AddMountedSegment(const Segment& segment) {
    const std::string ip = ExtractIpFromEndpoint(segment.te_endpoint);
    if (ip.empty()) {
        return;
    }
    const size_t count = std::min(groups_.size(), group_ips_.size());
    for (size_t i = 0; i < count; ++i) {
        if (std::find(group_ips_[i].begin(), group_ips_[i].end(), ip) ==
            group_ips_[i].end()) {
            continue;
        }
        auto& group = groups_[i];
        const auto existing = std::find_if(
            group.begin(), group.end(), [&](const Segment& candidate) {
                return candidate.name == segment.name;
            });
        if (existing == group.end()) {
            group.push_back(segment);
        } else {
            *existing = segment;
        }
    }
}

bool StorageGroupManager::RemoveMountedSegment(
    const std::string& segment_name) {
    bool removed = false;
    for (auto& group : groups_) {
        const auto first = std::remove_if(
            group.begin(), group.end(), [&](const Segment& candidate) {
                return candidate.name == segment_name;
            });
        removed |= first != group.end();
        group.erase(first, group.end());
    }
    return removed;
}

std::optional<std::string> ReadStorageGroupsFromJsonFile(
    const std::string& path, StorageGroupManager& manager,
    SegmentManager& segment_manager) {
    std::ifstream input(path);
    if (!input) {
        return "cannot open storage-group config file: " + path;
    }
    std::ostringstream contents;
    contents << input.rdbuf();
    return manager.LoadFromJsonString(contents.str(), segment_manager);
}

}  // namespace mooncake
