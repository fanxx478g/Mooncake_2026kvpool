#include "storage_group.h"

#include <gtest/gtest.h>

#include <cstdint>
#include <string>

#include "segment.h"

namespace mooncake {
namespace {

class StorageGroupTest : public ::testing::Test {
   protected:
    Segment Mount(const std::string& name, const std::string& endpoint) {
        Segment segment;
        segment.id = generate_uuid();
        segment.name = name;
        segment.base = next_base_;
        segment.size = 64 * 1024;
        segment.te_endpoint = endpoint;
        segment.protocol = "tcp";
        segment.host_id = name;
        next_base_ += 128 * 1024;

        const UUID owner{++next_owner_, next_owner_ + 1000};
        auto access = segment_manager_.getSegmentAccess();
        EXPECT_EQ(access.MountSegment(segment, owner), ErrorCode::OK);
        return segment;
    }

    void AddMounted(StorageGroupManager& manager, const Segment& segment) {
        auto access = segment_manager_.getSegmentAccess();
        manager.AddMountedSegment(segment);
    }

    bool RemoveMounted(StorageGroupManager& manager,
                       const std::string& segment_name) {
        auto access = segment_manager_.getSegmentAccess();
        return manager.RemoveMountedSegment(segment_name);
    }

    SegmentManager segment_manager_{BufferAllocatorType::OFFSET};

   private:
    uintptr_t next_base_{0x100000000ULL};
    uint64_t next_owner_{0};
};

TEST(StorageGroupEndpointTest, ExtractsIpv4HostnameAndIpv6Hosts) {
    using Manager = StorageGroupManager;

    EXPECT_EQ(Manager::ExtractIpFromEndpoint("10.0.0.1:12345"), "10.0.0.1");
    EXPECT_EQ(Manager::ExtractIpFromEndpoint("10.0.0.1"), "10.0.0.1");
    EXPECT_EQ(Manager::ExtractIpFromEndpoint("storage-host:12345"),
              "storage-host");
    EXPECT_EQ(Manager::ExtractIpFromEndpoint("storage-host"), "storage-host");
    EXPECT_EQ(Manager::ExtractIpFromEndpoint("[::1]:17813"), "::1");
    EXPECT_EQ(Manager::ExtractIpFromEndpoint("[2001:db8::1]"),
              "2001:db8::1");
    EXPECT_EQ(Manager::ExtractIpFromEndpoint(
                  "[fe80::a236:bcff:fecb:a1be%eno2]:15773"),
              "fe80::a236:bcff:fecb:a1be%eno2");
    EXPECT_EQ(Manager::ExtractIpFromEndpoint("::1"), "::1");
    EXPECT_EQ(Manager::ExtractIpFromEndpoint("2001:db8::1"), "2001:db8::1");
    EXPECT_EQ(Manager::ExtractIpFromEndpoint("fe80::1%eno2"),
              "fe80::1%eno2");
    EXPECT_TRUE(Manager::ExtractIpFromEndpoint("").empty());
}

TEST_F(StorageGroupTest, PartiallyMountedTopologyResolvesAndUpdatesDynamically) {
    const auto ipv4_a = Mount("ipv4-a", "10.0.0.1:1001");
    const auto ipv6_a = Mount("ipv6-a", "[2001:db8::1]:2001");

    StorageGroupManager manager;
    const auto error = manager.LoadFromJsonString(
        R"({
          "storage_groups": [
            {"group_id": "ipv4", "segments": [
              {"ip": "10.0.0.1"}, {"ip": "10.0.0.2"}
            ]},
            {"group_id": "ipv6", "segments": [
              {"ip": "2001:db8::1"}, {"ip": "2001:db8::2"}
            ]}
          ]
        })",
        segment_manager_);
    ASSERT_FALSE(error.has_value()) << *error;
    ASSERT_EQ(manager.storageGroupNum(), 2);
    ASSERT_EQ(manager.storageGroup(0).size(), 1);
    ASSERT_EQ(manager.storageGroup(1).size(), 1);
    EXPECT_EQ(manager.storageGroup(0)[0].name, ipv4_a.name);
    EXPECT_EQ(manager.storageGroup(1)[0].name, ipv6_a.name);

    const auto ipv4_b = Mount("ipv4-b", "10.0.0.2:1002");
    const auto ipv6_b = Mount("ipv6-b", "[2001:db8::2]:2002");
    AddMounted(manager, ipv4_b);
    AddMounted(manager, ipv6_b);
    ASSERT_EQ(manager.storageGroup(0).size(), 2);
    ASSERT_EQ(manager.storageGroup(1).size(), 2);
    EXPECT_EQ(manager.storageGroup(0)[1].name, ipv4_b.name);
    EXPECT_EQ(manager.storageGroup(1)[1].name, ipv6_b.name);

    // A second segment on an already configured host is a distinct candidate.
    const auto ipv4_a_extra = Mount("ipv4-a-extra", "10.0.0.1:1011");
    AddMounted(manager, ipv4_a_extra);
    ASSERT_EQ(manager.storageGroup(0).size(), 3);
    EXPECT_EQ(manager.storageGroup(0)[2].name, ipv4_a_extra.name);

    // Re-adding a name updates it instead of creating a duplicate candidate.
    AddMounted(manager, ipv4_a_extra);
    EXPECT_EQ(manager.storageGroup(0).size(), 3);

    EXPECT_TRUE(RemoveMounted(manager, ipv4_b.name));
    ASSERT_EQ(manager.storageGroup(0).size(), 2);
    EXPECT_EQ(manager.storageGroup(0)[0].name, ipv4_a.name);
    EXPECT_EQ(manager.storageGroup(0)[1].name, ipv4_a_extra.name);
    EXPECT_EQ(manager.storageGroup(1).size(), 2);
    EXPECT_FALSE(RemoveMounted(manager, "not-mounted"));
}

TEST_F(StorageGroupTest, SameConfiguredHostCanBelongToMultipleGroups) {
    const auto first = Mount("shared-a", "10.1.0.1:1001");
    StorageGroupManager manager;
    const auto error = manager.LoadFromJsonString(
        R"({
          "storage_groups": [
            {"group_id": "g0", "segments": [{"ip": "10.1.0.1"}]},
            {"group_id": "g1", "segments": [{"ip": "10.1.0.1"}]}
          ]
        })",
        segment_manager_);
    ASSERT_FALSE(error.has_value()) << *error;
    ASSERT_EQ(manager.storageGroupNum(), 2);
    ASSERT_EQ(manager.storageGroup(0).size(), 1);
    ASSERT_EQ(manager.storageGroup(1).size(), 1);

    const auto second = Mount("shared-b", "10.1.0.1:1002");
    AddMounted(manager, second);
    ASSERT_EQ(manager.storageGroup(0).size(), 2);
    ASSERT_EQ(manager.storageGroup(1).size(), 2);
    EXPECT_EQ(manager.storageGroup(0)[1].name, second.name);
    EXPECT_EQ(manager.storageGroup(1)[1].name, second.name);

    EXPECT_TRUE(RemoveMounted(manager, second.name));
    EXPECT_EQ(manager.storageGroup(0).size(), 1);
    EXPECT_EQ(manager.storageGroup(1).size(), 1);
    EXPECT_EQ(manager.storageGroup(0)[0].name, first.name);
    EXPECT_EQ(manager.storageGroup(1)[0].name, first.name);
}

TEST_F(StorageGroupTest, InvalidReloadDoesNotReplaceResolvedTopology) {
    const auto segment = Mount("stable", "10.2.0.1:1001");
    StorageGroupManager manager;
    const auto initial = manager.LoadFromJsonString(
        R"({"storage_groups": [
          {"group_id": "stable", "segments": [{"ip": "10.2.0.1"}]}
        ]})",
        segment_manager_);
    ASSERT_FALSE(initial.has_value()) << *initial;
    ASSERT_EQ(manager.storageGroupNum(), 1);
    ASSERT_EQ(manager.storageGroup(0).size(), 1);

    EXPECT_TRUE(manager.LoadFromJsonString("{ not json", segment_manager_)
                    .has_value());
    EXPECT_TRUE(manager.LoadFromJsonString(R"({"storage_groups": []})",
                                           segment_manager_)
                    .has_value());
    EXPECT_TRUE(manager.LoadFromJsonString(
                    R"({"storage_groups": [{"group_id": "empty"}]})",
                    segment_manager_)
                    .has_value());
    const auto valid_reload = manager.LoadFromJsonString(
        R"({"storage_groups": [
          {"group_id": "one", "segments": [{"ip": "10.2.0.1"}]},
          {"group_id": "two", "segments": [{"ip": "10.2.0.2"}]}
        ]})",
        segment_manager_);
    ASSERT_FALSE(valid_reload.has_value()) << *valid_reload;
    ASSERT_EQ(manager.storageGroupNum(), 2);
    ASSERT_EQ(manager.storageGroup(0).size(), 1);
    EXPECT_EQ(manager.storageGroup(0)[0].name, segment.name);
    EXPECT_EQ(manager.storageGroup(0)[0].te_endpoint, segment.te_endpoint);
    EXPECT_TRUE(manager.storageGroup(1).empty());
}

}  // namespace
}  // namespace mooncake
