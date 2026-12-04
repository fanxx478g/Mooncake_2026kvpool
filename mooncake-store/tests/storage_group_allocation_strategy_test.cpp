#include "storage_group_allocation_strategy.h"

#include <gtest/gtest.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <set>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "allocator.h"
#include "segment.h"

namespace mooncake {
namespace {

class CountingOffsetBufferAllocator final : public OffsetBufferAllocator {
   public:
    CountingOffsetBufferAllocator(std::string segment_name, size_t base,
                                  size_t size, std::string transport_endpoint,
                                  bool fail)
        : OffsetBufferAllocator(std::move(segment_name), base, size,
                                std::move(transport_endpoint)),
          fail_(fail) {}

    std::unique_ptr<AllocatedBuffer> allocate(size_t size) override {
        ++allocate_calls_;
        if (fail_.load(std::memory_order_relaxed)) {
            return nullptr;
        }
        return OffsetBufferAllocator::allocate(size);
    }

    std::atomic<size_t> allocate_calls_{0};

   private:
    std::atomic<bool> fail_;
};

class StorageGroupAllocationStrategyTest : public ::testing::Test {
   protected:
    static constexpr size_t kSliceLength = 1000;

    struct Mounted {
        Segment segment;
        UUID owner;
        std::shared_ptr<CountingOffsetBufferAllocator> counting;
    };

    Mounted Mount(const std::string& name, const std::string& endpoint,
                  size_t capacity = 64 * 1024, bool count_calls = false,
                  bool fail = false) {
        Mounted mounted;
        mounted.segment.id = generate_uuid();
        mounted.segment.name = name;
        mounted.segment.base = next_base_;
        mounted.segment.size = capacity;
        mounted.segment.te_endpoint = endpoint;
        mounted.segment.protocol = "tcp";
        mounted.segment.host_id = name;
        mounted.owner = UUID{++next_owner_, next_owner_ + 1000};
        next_base_ += capacity + 4096;

        {
            auto access = segment_manager_.getSegmentAccess();
            EXPECT_EQ(access.MountSegment(mounted.segment, mounted.owner),
                      ErrorCode::OK);
        }

        if (count_calls || fail) {
            auto counting = std::make_shared<CountingOffsetBufferAllocator>(
                mounted.segment.name, mounted.segment.base, capacity,
                mounted.segment.te_endpoint, fail);
            auto access = segment_manager_.getSegmentAccess();
            auto original = access.GetAllocator(mounted.segment.id);
            EXPECT_TRUE(access.ReplaceAllocators(
                {{mounted.segment.id, original, counting}}));
            mounted.counting = std::move(counting);
        }
        return mounted;
    }

    std::shared_ptr<StorageGroupManager> MakeTopology(
        const std::vector<std::vector<Mounted>>& groups) {
        std::ostringstream json;
        json << R"({"storage_groups":[)";
        for (size_t group_index = 0; group_index < groups.size();
             ++group_index) {
            if (group_index != 0) json << ',';
            json << R"({"group_id":")" << group_index << R"(","segments":[)";
            for (size_t member_index = 0;
                 member_index < groups[group_index].size(); ++member_index) {
                if (member_index != 0) json << ',';
                json << R"({"ip":")"
                     << StorageGroupManager::ExtractIpFromEndpoint(
                            groups[group_index][member_index]
                                .segment.te_endpoint)
                     << R"("})";
            }
            json << "]}";
        }
        json << "]}";

        auto manager = std::make_shared<StorageGroupManager>();
        const auto error =
            manager->LoadFromJsonString(json.str(), segment_manager_);
        EXPECT_FALSE(error.has_value()) << (error ? *error : "");
        return manager;
    }

    void SetCost(const UUID& src, const UUID& dst, double cost_us) {
        constexpr double kRttUs = 0.5;
        const double bandwidth_bps = 8.0 * 1000000.0 * kSliceLength /
                                     (cost_us - kRttUs);
        ASSERT_TRUE(costs_.Update(src, dst, bandwidth_bps, kRttUs));
    }

    tl::expected<std::vector<Replica>, ErrorCode> Allocate(
        StorageGroupAllocationStrategy& strategy, size_t replica_num = 1,
        const std::vector<std::string>& preferred_segments = {},
        const std::set<std::string>& excluded_segments = {}) {
        auto placement = segment_manager_.getAllocatorAccess();
        return strategy.Allocate(placement, kSliceLength, replica_num,
                                 preferred_segments, excluded_segments,
                                 ReplicaType::MEMORY);
    }

    static std::vector<std::string> ReplicaNames(
        const std::vector<Replica>& replicas) {
        std::vector<std::string> result;
        result.reserve(replicas.size());
        for (const auto& replica : replicas) {
            const auto names = replica.get_segment_names();
            result.push_back(!names.empty() && names[0].has_value()
                                 ? *names[0]
                                 : std::string());
        }
        return result;
    }

    SegmentManager segment_manager_{BufferAllocatorType::OFFSET};
    NetworkTransferCostTable costs_;

   private:
    uintptr_t next_base_{0x200000000ULL};
    uint64_t next_owner_{0};
};

TEST_F(StorageGroupAllocationStrategyTest, SelectsDirectedMedoid) {
    const auto a = Mount("a", "10.10.0.1:1001");
    const auto b = Mount("b", "10.10.0.2:1002");
    const auto c = Mount("c", "10.10.0.3:1003");
    auto topology = MakeTopology({{a, b, c}});
    StorageGroupAllocationStrategy strategy(topology, costs_);

    // Sums are a=200, b=2, c=200. Costs are candidate -> peer, not
    // requester -> candidate.
    SetCost(a.owner, b.owner, 100.0);
    SetCost(b.owner, a.owner, 1.0);
    SetCost(a.owner, c.owner, 100.0);
    SetCost(c.owner, a.owner, 100.0);
    SetCost(b.owner, c.owner, 1.0);
    SetCost(c.owner, b.owner, 100.0);

    auto result = Allocate(strategy, 7);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), 1);
    EXPECT_EQ(ReplicaNames(*result),
              std::vector<std::string>{b.segment.name});
}

TEST_F(StorageGroupAllocationStrategyTest, MissingAllCostsUsesStableOrder) {
    const auto first = Mount("first", "10.11.0.1:1001");
    const auto second = Mount("second", "10.11.0.2:1002");
    auto topology = MakeTopology({{first, second}});
    StorageGroupAllocationStrategy strategy(topology, costs_);

    auto result = Allocate(strategy);
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), 1);
    EXPECT_EQ(ReplicaNames(*result),
              std::vector<std::string>{first.segment.name});
}

TEST_F(StorageGroupAllocationStrategyTest, MissingReverseEdgeStillAllocates) {
    const auto first = Mount("first", "10.12.0.1:1001");
    const auto second = Mount("second", "10.12.0.2:1002");
    auto topology = MakeTopology({{first, second}});
    StorageGroupAllocationStrategy strategy(topology, costs_);

    // Only second -> first is known. Second is scorable, first is not, but the
    // missing reverse edge must not make the whole group unavailable.
    SetCost(second.owner, first.owner, 1.0);
    auto result = Allocate(strategy);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(ReplicaNames(*result),
              std::vector<std::string>{second.segment.name});
}

TEST_F(StorageGroupAllocationStrategyTest,
       AllocatesExactlyOnePerGroupRegardlessOfRequestedCount) {
    const auto a = Mount("a", "10.13.0.1:1001");
    const auto b = Mount("b", "10.13.0.2:1002");
    const auto c = Mount("c", "10.13.1.1:2001");
    const auto d = Mount("d", "10.13.1.2:2002");
    auto topology = MakeTopology({{a, b}, {c, d}});
    StorageGroupAllocationStrategy strategy(topology, costs_);

    auto result = Allocate(strategy, 99);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(ReplicaNames(*result),
              (std::vector<std::string>{a.segment.name, c.segment.name}));
}

TEST_F(StorageGroupAllocationStrategyTest,
       FailedMedoidRetriesAndExplicitReAddRestoresRetry) {
    const auto a = Mount("a", "10.14.0.1:1001", 64 * 1024, true, true);
    const auto b = Mount("b", "10.14.0.2:1002", 64 * 1024, true, false);
    auto topology = MakeTopology({{a, b}});
    StorageGroupAllocationStrategy strategy(topology, costs_);
    SetCost(a.owner, b.owner, 1.0);
    SetCost(b.owner, a.owner, 100.0);

    auto first = Allocate(strategy);
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(ReplicaNames(*first),
              std::vector<std::string>{b.segment.name});
    EXPECT_EQ(a.counting->allocate_calls_.load(), 1);
    EXPECT_EQ(b.counting->allocate_calls_.load(), 1);

    auto second = Allocate(strategy);
    ASSERT_TRUE(second.has_value());
    EXPECT_EQ(a.counting->allocate_calls_.load(), 1);
    EXPECT_EQ(b.counting->allocate_calls_.load(), 2);

    // Re-adding an unrelated candidate must not re-admit the failed one.
    strategy.ReAddCandidates({b.segment.name});
    auto third = Allocate(strategy);
    ASSERT_TRUE(third.has_value());
    EXPECT_EQ(a.counting->allocate_calls_.load(), 1);
    EXPECT_EQ(b.counting->allocate_calls_.load(), 3);

    strategy.ReAddCandidates({a.segment.name});
    auto fourth = Allocate(strategy);
    ASSERT_TRUE(fourth.has_value());
    EXPECT_EQ(ReplicaNames(*fourth),
              std::vector<std::string>{b.segment.name});
    EXPECT_EQ(a.counting->allocate_calls_.load(), 2);
    EXPECT_EQ(b.counting->allocate_calls_.load(), 4);
}

TEST_F(StorageGroupAllocationStrategyTest, ExcludedCandidateIsNotBlacklisted) {
    const auto a = Mount("a", "10.15.0.1:1001", 64 * 1024, true, true);
    const auto b = Mount("b", "10.15.0.2:1002", 64 * 1024, true, false);
    auto topology = MakeTopology({{a, b}});
    StorageGroupAllocationStrategy strategy(topology, costs_);
    SetCost(a.owner, b.owner, 1.0);
    SetCost(b.owner, a.owner, 100.0);

    auto excluded = Allocate(strategy, 1, {}, {a.segment.name});
    ASSERT_TRUE(excluded.has_value());
    EXPECT_EQ(ReplicaNames(*excluded),
              std::vector<std::string>{b.segment.name});
    EXPECT_EQ(a.counting->allocate_calls_.load(), 0);

    auto included = Allocate(strategy);
    ASSERT_TRUE(included.has_value());
    EXPECT_EQ(a.counting->allocate_calls_.load(), 1);
    EXPECT_EQ(b.counting->allocate_calls_.load(), 2);
}

TEST_F(StorageGroupAllocationStrategyTest, SharedSegmentIsNotDuplicatedAcrossGroups) {
    const auto shared = Mount("shared-segment", "10.13.2.1:1001");
    auto topology = MakeTopology({{shared}, {shared}});
    StorageGroupAllocationStrategy strategy(topology, costs_);

    auto result = Allocate(strategy, 1);
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(result->size(), 1);
    EXPECT_EQ(ReplicaNames(*result),
              std::vector<std::string>{shared.segment.name});
}

TEST_F(StorageGroupAllocationStrategyTest, MissingCostsUsesPreferredOrder) {
    const auto a = Mount("preferred-a", "10.15.1.1:1001");
    const auto b = Mount("preferred-b", "10.15.1.2:1002");
    auto topology = MakeTopology({{a, b}});
    StorageGroupAllocationStrategy strategy(topology, costs_);

    auto result = Allocate(strategy, 1, {b.segment.name});
    ASSERT_TRUE(result.has_value());
    EXPECT_EQ(ReplicaNames(*result),
              std::vector<std::string>{b.segment.name});
}

TEST_F(StorageGroupAllocationStrategyTest, NullTopologyPreservesFallbackInput) {
    const auto a = Mount("a", "10.16.0.1:1001");
    const auto b = Mount("b", "10.16.0.2:1002");
    StorageGroupAllocationStrategy strategy(nullptr, costs_);

    auto result = Allocate(strategy, 2, {b.segment.name});
    ASSERT_TRUE(result.has_value());
    ASSERT_EQ(result->size(), 2);
    const auto names = ReplicaNames(*result);
    EXPECT_EQ(names.front(), b.segment.name);
    const std::set<std::string> unique(names.begin(), names.end());
    EXPECT_EQ(unique,
              (std::set<std::string>{a.segment.name, b.segment.name}));
}

TEST_F(StorageGroupAllocationStrategyTest, ConcurrentAllocateAndReAdd) {
    const auto a = Mount("a", "10.17.0.1:1001", 1024 * 1024, true, true);
    const auto b = Mount("b", "10.17.0.2:1002", 1024 * 1024, true, false);
    auto topology = MakeTopology({{a, b}});
    StorageGroupAllocationStrategy strategy(topology, costs_);
    SetCost(a.owner, b.owner, 1.0);
    SetCost(b.owner, a.owner, 100.0);

    constexpr int kWorkerCount = 4;
    constexpr int kIterations = 100;
    std::atomic<bool> start{false};
    std::atomic<bool> workers_done{false};
    std::atomic<int> allocation_failures{0};
    std::atomic<int> wrong_replicas{0};
    std::vector<std::thread> workers;
    workers.reserve(kWorkerCount);

    for (int worker = 0; worker < kWorkerCount; ++worker) {
        workers.emplace_back([&] {
            while (!start.load(std::memory_order_acquire)) {
                std::this_thread::yield();
            }
            for (int i = 0; i < kIterations; ++i) {
                auto result = Allocate(strategy);
                if (!result.has_value()) {
                    ++allocation_failures;
                    continue;
                }
                if (ReplicaNames(*result) !=
                    std::vector<std::string>{b.segment.name}) {
                    ++wrong_replicas;
                }
            }
        });
    }
    std::thread readder([&] {
        while (!start.load(std::memory_order_acquire)) {
            std::this_thread::yield();
        }
        while (!workers_done.load(std::memory_order_acquire)) {
            strategy.ReAddCandidates({a.segment.name});
            std::this_thread::yield();
        }
    });

    start.store(true, std::memory_order_release);
    for (auto& worker : workers) {
        worker.join();
    }
    workers_done.store(true, std::memory_order_release);
    readder.join();

    EXPECT_EQ(allocation_failures.load(), 0);
    EXPECT_EQ(wrong_replicas.load(), 0);
    EXPECT_GT(a.counting->allocate_calls_.load(), 0);
    EXPECT_EQ(b.counting->allocate_calls_.load(),
              kWorkerCount * kIterations);
}

}  // namespace
}  // namespace mooncake
