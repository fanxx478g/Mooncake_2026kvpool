#include "master_service.h"
#include "storage_group.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <optional>
#include <set>
#include <string>
#include <system_error>
#include <utility>
#include <vector>

#include <unistd.h>

namespace mooncake {
namespace {

class ScopedEnvVar {
   public:
    ScopedEnvVar(const char* name, const char* value) : name_(name) {
        if (const char* previous = std::getenv(name)) {
            previous_value_ = previous;
        }
        ::setenv(name, value, 1);
    }

    ~ScopedEnvVar() {
        if (previous_value_) {
            ::setenv(name_.c_str(), previous_value_->c_str(), 1);
        } else {
            ::unsetenv(name_.c_str());
        }
    }

   private:
    std::string name_;
    std::optional<std::string> previous_value_;
};

class MasterStorageGroupTest : public ::testing::Test {
   protected:
    struct Mounted {
        Segment segment;
        UUID owner;
    };

    MasterStorageGroupTest() {
        const auto id = generate_uuid();
        temp_dir_ = std::filesystem::temp_directory_path() /
                    ("mooncake_master_storage_group_" +
                     std::to_string(::getpid()) + "_" +
                     std::to_string(id.first) + "_" +
                     std::to_string(id.second));
        std::filesystem::create_directories(temp_dir_);
    }

    ~MasterStorageGroupTest() override {
        std::error_code error;
        std::filesystem::remove_all(temp_dir_, error);
    }

    std::string WriteTwoGroupConfig(const std::string& first_endpoint,
                                    const std::string& second_endpoint) {
        const auto path = temp_dir_ / "storage_groups.json";
        std::ofstream output(path);
        output << R"({"storage_groups":[)"
               << R"({"group_id":"g0","segments":[{"ip":")"
               << StorageGroupManager::ExtractIpFromEndpoint(first_endpoint)
               << R"("}]},)"
               << R"({"group_id":"g1","segments":[{"ip":")"
               << StorageGroupManager::ExtractIpFromEndpoint(second_endpoint)
               << R"("}]}]})";
        output.close();
        EXPECT_TRUE(output.good()) << "Failed to write " << path;
        return path.string();
    }

    MasterServiceConfig MakeConfig(const std::string& first_endpoint,
                                   const std::string& second_endpoint) {
        return MasterServiceConfig::builder()
            .set_active_push_hijack(true)
            .set_storage_groups_config(
                WriteTwoGroupConfig(first_endpoint, second_endpoint))
            .build();
    }

    Mounted Mount(MasterService& service, const std::string& name,
                  const std::string& endpoint, UUID owner) {
        Mounted mounted;
        mounted.segment.id = generate_uuid();
        mounted.segment.name = name;
        mounted.segment.base = next_base_;
        mounted.segment.size = 1024 * 1024;
        mounted.segment.te_endpoint = endpoint;
        mounted.segment.protocol = "tcp";
        mounted.segment.host_id = name;
        mounted.owner = owner;
        next_base_ += 2 * 1024 * 1024;

        auto result = service.MountSegment(mounted.segment, owner);
        EXPECT_TRUE(result.has_value()) << toString(result.error());
        return mounted;
    }

    static std::set<std::string> MemoryEndpoints(
        const std::vector<Replica::Descriptor>& replicas) {
        std::set<std::string> endpoints;
        for (const auto& replica : replicas) {
            if (replica.is_memory_replica()) {
                endpoints.insert(replica.get_memory_descriptor()
                                     .buffer_descriptor.transport_endpoint_);
            }
        }
        return endpoints;
    }

    static NetworkTransferSample MakeReadSample(const Mounted& remote,
                                                double bandwidth_bps) {
        NetworkTransferSample sample;
        sample.remote_client_id = remote.owner;
        sample.remote_endpoint = remote.segment.te_endpoint;
        sample.protocol = remote.segment.protocol;
        sample.direction = NetworkTransferDirection::READ;
        sample.transferred_bytes = 4096;
        sample.duration_us = 1000;
        sample.effective_bandwidth_bps = bandwidth_bps;
        sample.rtt_us = 100.0;
        sample.bandwidth_sample_count = 1;
        sample.rtt_sample_count = 1;
        sample.success = true;
        return sample;
    }

    std::filesystem::path temp_dir_;

   private:
    uintptr_t next_base_{0x500000000ULL};
};

TEST_F(MasterStorageGroupTest, PutStartAllocatesOneReplicaPerGroup) {
    MasterService service(
        MakeConfig("10.70.0.1:1001", "10.70.0.2:1002"));
    const auto first =
        Mount(service, "group-a", "10.70.0.1:1001", UUID{101, 1});
    const auto second =
        Mount(service, "group-b", "10.70.0.2:1002", UUID{102, 1});

    ReplicateConfig config;
    config.replica_num = 1;
    auto result = service.PutStart(first.owner, "two_groups",
                                   TenantId::Default(), 4096, config);
    ASSERT_TRUE(result.has_value()) << toString(result.error());
    ASSERT_EQ(result->size(), 2);
    for (const auto& replica : *result) {
        EXPECT_TRUE(replica.is_memory_replica());
    }
    EXPECT_EQ(MemoryEndpoints(*result),
              (std::set<std::string>{first.segment.te_endpoint,
                                     second.segment.te_endpoint}));
}

TEST_F(MasterStorageGroupTest, ReadCostMovesBestReplicaFirstAndRetainsAll) {
    MasterService service(
        MakeConfig("10.71.0.1:1001", "10.71.0.2:1002"));
    const auto first =
        Mount(service, "read-a", "10.71.0.1:1001", UUID{201, 1});
    const auto second =
        Mount(service, "read-b", "10.71.0.2:1002", UUID{202, 1});

    ReplicateConfig config;
    config.replica_num = 1;
    const std::string key = "read_cost_order";
    auto put = service.PutStart(first.owner, key, TenantId::Default(), 4096,
                                config);
    ASSERT_TRUE(put.has_value()) << toString(put.error());
    ASSERT_TRUE(service
                    .PutEnd(first.owner, key, TenantId::Default(),
                            ReplicaType::MEMORY)
                    .has_value());

    // READ samples describe payload flow from each remote owner to the
    // reporting requester. The second owner has the lower transfer cost.
    const UUID requester{203, 1};
    ASSERT_TRUE(service.ReMountSegment({}, requester).has_value());
    ASSERT_TRUE(service.ReMountSegment({first.segment}, first.owner).has_value());
    ASSERT_TRUE(
        service.ReMountSegment({second.segment}, second.owner).has_value());
    const std::vector<NetworkTransferSample> samples = {
        MakeReadSample(first, 8.0 * 1000000.0),
        MakeReadSample(second, 8.0 * 1000000000.0)};
    auto report = service.ReportNetworkTransferSamples(requester, 1, samples);
    ASSERT_TRUE(report.has_value()) << toString(report.error());

    auto replicas =
        service.GetReplicaList(key, TenantId::Default(), requester);
    ASSERT_TRUE(replicas.has_value()) << toString(replicas.error());
    ASSERT_EQ(replicas->replicas.size(), 2);
    EXPECT_EQ(replicas->replicas.front()
                  .get_memory_descriptor()
                  .buffer_descriptor.transport_endpoint_,
              second.segment.te_endpoint);
    EXPECT_EQ(MemoryEndpoints(replicas->replicas),
              (std::set<std::string>{first.segment.te_endpoint,
                                     second.segment.te_endpoint}));
}

TEST_F(MasterStorageGroupTest, SameSizeDfsUpsertAcceptsExpandedMemoryTopology) {
    const auto dfs_root = temp_dir_ / "dfs";
    std::filesystem::create_directories(dfs_root);
    const std::string dfs_root_string = dfs_root.string();
    ScopedEnvVar enable_dfs("MOONCAKE_ENABLE_DFS", "1");
    ScopedEnvVar fs_adapter("MOONCAKE_DFS_FS_ADAPTER", "posix");
    ScopedEnvVar root_dir("MOONCAKE_DFS_ROOT_DIR", dfs_root_string.c_str());
    ScopedEnvVar shard_count("MOONCAKE_DFS_SHARD_COUNT", "1");
    ScopedEnvVar shard_capacity("MOONCAKE_DFS_SHARD_CAPACITY", "1048576");
    ScopedEnvVar alignment("MOONCAKE_DFS_ALIGNMENT", "4096");
    ScopedEnvVar eviction("MOONCAKE_DFS_EVICTION_ENABLED", "0");
    ScopedEnvVar deferred_free("MOONCAKE_DFS_DEFERRED_FREE_SECONDS", "0");
    ScopedEnvVar single_tenant("MOONCAKE_DFS_SINGLE_TENANT", "true");

    MasterService service(
        MakeConfig("10.72.0.1:1001", "10.72.0.2:1002"));
    const auto first =
        Mount(service, "dfs-a", "10.72.0.1:1001", UUID{301, 1});
    const auto second =
        Mount(service, "dfs-b", "10.72.0.2:1002", UUID{302, 1});

    ReplicateConfig config;
    config.replica_num = 1;
    config.dfs_replica_num = 1;
    const std::string key = "same_size_dfs_upsert";
    auto put = service.PutStart(first.owner, key, TenantId::Default(), 4096,
                                config);
    ASSERT_TRUE(put.has_value()) << toString(put.error());
    ASSERT_EQ(put->size(), 3);
    ASSERT_TRUE(service
                    .PutEnd(first.owner, key, TenantId::Default(),
                            ReplicaType::ALL)
                    .has_value());

    auto upsert = service.UpsertStart(first.owner, key, TenantId::Default(),
                                      4096, config);
    ASSERT_TRUE(upsert.has_value()) << toString(upsert.error());
    EXPECT_EQ(upsert->size(), 3);
    ASSERT_TRUE(service
                    .UpsertEnd(first.owner, key, TenantId::Default(),
                               ReplicaType::ALL)
                    .has_value());
}

TEST(MasterStorageGroupConfigTest, BuilderPropagatesStorageGroupSettings) {
    const auto config = MasterServiceConfig::builder()
                            .set_active_push_hijack(true)
                            .set_storage_groups_config("groups.json")
                            .build();
    EXPECT_TRUE(config.active_push_hijack);
    EXPECT_EQ(config.storage_groups_config, "groups.json");
}

}  // namespace
}  // namespace mooncake
