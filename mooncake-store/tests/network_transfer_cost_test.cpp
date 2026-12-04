#include "network_transfer_cost.h"
#include "network_sample_collector.h"

#include <gtest/gtest.h>

#include <limits>

namespace mooncake {
namespace {

TEST(NetworkTransferWindowTest, ComputesWeightedBandwidthAndEvictsOldest) {
    NetworkTransferWindow window(2);

    ASSERT_TRUE(window.Add(1000, 1100));
    EXPECT_DOUBLE_EQ(window.EffectiveBandwidthBps(100.0), 8000000.0);

    ASSERT_TRUE(window.Add(3000, 1100));
    EXPECT_EQ(window.sample_count(), 2);
    EXPECT_EQ(window.total_bytes(), 4000);
    EXPECT_EQ(window.total_duration_us(), 2200);
    EXPECT_DOUBLE_EQ(window.EffectiveBandwidthBps(100.0), 16000000.0);

    ASSERT_TRUE(window.Add(1000, 3100));
    EXPECT_EQ(window.sample_count(), 2);
    EXPECT_EQ(window.total_bytes(), 4000);
    EXPECT_EQ(window.total_duration_us(), 4200);
    EXPECT_DOUBLE_EQ(window.EffectiveBandwidthBps(100.0), 8000000.0);
}

TEST(NetworkTransferWindowTest, RejectsInvalidInputsAndInvalidRtt) {
    NetworkTransferWindow window(10);

    EXPECT_FALSE(window.Add(0, 1000));
    EXPECT_FALSE(window.Add(1000, 0));
    EXPECT_DOUBLE_EQ(window.EffectiveBandwidthBps(0.0), 0.0);
    EXPECT_DOUBLE_EQ(
        window.EffectiveBandwidthBps(
            std::numeric_limits<double>::infinity()),
        0.0);

    ASSERT_TRUE(window.Add(1000, 100));
    EXPECT_DOUBLE_EQ(window.EffectiveBandwidthBps(100.0), 0.0);
    EXPECT_DOUBLE_EQ(window.EffectiveBandwidthBps(-1.0), 0.0);
    EXPECT_DOUBLE_EQ(
        window.EffectiveBandwidthBps(std::numeric_limits<double>::quiet_NaN()),
        0.0);
}

TEST(NetworkTransferWindowTest, ZeroCapacityStillKeepsLatestSample) {
    NetworkTransferWindow window(0);

    ASSERT_TRUE(window.Add(1000, 1100));
    ASSERT_TRUE(window.Add(2000, 2100));
    EXPECT_EQ(window.sample_count(), 1);
    EXPECT_EQ(window.total_bytes(), 2000);
    EXPECT_EQ(window.total_duration_us(), 2100);
    EXPECT_DOUBLE_EQ(window.EffectiveBandwidthBps(100.0), 8000000.0);
}

TEST(NetworkTransferWindowTest, OverflowDropsOldSamplesInsteadOfWrapping) {
    NetworkTransferWindow window(4);
    constexpr uint64_t kMax = std::numeric_limits<uint64_t>::max();

    ASSERT_TRUE(window.Add(kMax, kMax));
    ASSERT_TRUE(window.Add(1, 1));
    EXPECT_EQ(window.sample_count(), 1);
    EXPECT_EQ(window.total_bytes(), 1);
    EXPECT_EQ(window.total_duration_us(), 1);
}

TEST(NetworkRttWindowTest, AveragesLatestSamplesAndRejectsZero) {
    NetworkRttWindow window(2);

    EXPECT_EQ(window.sample_count(), 0);
    EXPECT_DOUBLE_EQ(window.AverageRttUs(), 0.0);
    EXPECT_FALSE(window.Add(0));
    ASSERT_TRUE(window.Add(100));
    ASSERT_TRUE(window.Add(300));
    EXPECT_DOUBLE_EQ(window.AverageRttUs(), 200.0);
    ASSERT_TRUE(window.Add(500));
    EXPECT_EQ(window.sample_count(), 2);
    EXPECT_DOUBLE_EQ(window.AverageRttUs(), 400.0);
}

TEST(NetworkRttWindowTest, OverflowDropsOldSamplesInsteadOfWrapping) {
    NetworkRttWindow window(4);

    ASSERT_TRUE(window.Add(std::numeric_limits<uint64_t>::max()));
    ASSERT_TRUE(window.Add(1));
    EXPECT_EQ(window.sample_count(), 1);
    EXPECT_DOUBLE_EQ(window.AverageRttUs(), 1.0);
}

TEST(NetworkTransferCostTableTest, EstimatesDirectionalCostInMicroseconds) {
    NetworkTransferCostTable table;
    const UUID src{1, 2};
    const UUID dst{3, 4};

    EXPECT_FALSE(table.EstimateCostUs(src, dst, 1000).has_value());
    ASSERT_TRUE(table.Update(src, dst, 8000000.0, 100.0));
    auto cost = table.EstimateCostUs(src, dst, 1000);
    ASSERT_TRUE(cost.has_value());
    EXPECT_DOUBLE_EQ(*cost, 1100.0);
    EXPECT_FALSE(table.EstimateCostUs(dst, src, 1000).has_value());
    EXPECT_DOUBLE_EQ(*table.EstimateCostUs(src, src, 1000), 0.0);

    ASSERT_TRUE(table.Update(src, dst, 4000000.0, 200.0));
    EXPECT_DOUBLE_EQ(*table.EstimateCostUs(src, dst, 1000), 2200.0);
    EXPECT_EQ(table.size(), 1);
}

TEST(NetworkTransferCostTableTest, SymmetricModeMirrorsAndOverwritesBothEdges) {
    NetworkTransferCostTable table(false);
    const UUID client_a{1, 2};
    const UUID client_b{3, 4};

    ASSERT_TRUE(table.Update(client_a, client_b, 8000000.0, 100.0));
    EXPECT_DOUBLE_EQ(*table.EstimateCostUs(client_a, client_b, 1000), 1100.0);
    EXPECT_DOUBLE_EQ(*table.EstimateCostUs(client_b, client_a, 1000), 1100.0);
    EXPECT_EQ(table.size(), 2);

    ASSERT_TRUE(table.Update(client_b, client_a, 4000000.0, 200.0));
    EXPECT_DOUBLE_EQ(*table.EstimateCostUs(client_a, client_b, 1000), 2200.0);
    EXPECT_DOUBLE_EQ(*table.EstimateCostUs(client_b, client_a, 1000), 2200.0);
    EXPECT_EQ(table.size(), 2);
}

TEST(NetworkTransferCostTableTest, DirectionalModeCanBeChangedBetweenUpdates) {
    NetworkTransferCostTable table(true);
    const UUID client_a{1, 2};
    const UUID client_b{3, 4};

    ASSERT_TRUE(table.Update(client_a, client_b, 8000000.0, 100.0));
    EXPECT_FALSE(table.EstimateCostUs(client_b, client_a, 1000).has_value());

    table.SetDirectionalBandwidth(false);
    ASSERT_TRUE(table.Update(client_b, client_a, 4000000.0, 200.0));
    EXPECT_DOUBLE_EQ(*table.EstimateCostUs(client_a, client_b, 1000), 2200.0);
    EXPECT_DOUBLE_EQ(*table.EstimateCostUs(client_b, client_a, 1000), 2200.0);
}

TEST(NetworkTransferCostTableTest, RejectsInvalidMetrics) {
    NetworkTransferCostTable table;
    const UUID client{1, 2};
    const UUID peer{3, 4};
    constexpr double kInfinity = std::numeric_limits<double>::infinity();
    const double kNaN = std::numeric_limits<double>::quiet_NaN();

    EXPECT_FALSE(table.Update(client, client, 8000000.0, 100.0));
    EXPECT_FALSE(table.Update(client, peer, 0.0, 100.0));
    EXPECT_FALSE(table.Update(client, peer, -1.0, 100.0));
    EXPECT_FALSE(table.Update(client, peer, 8000000.0, 0.0));
    EXPECT_FALSE(table.Update(client, peer, 8000000.0, -1.0));
    EXPECT_FALSE(table.Update(client, peer, kInfinity, 100.0));
    EXPECT_FALSE(table.Update(client, peer, kNaN, 100.0));
    EXPECT_FALSE(table.Update(client, peer, 8000000.0, kInfinity));
    EXPECT_FALSE(table.Update(client, peer, 8000000.0, kNaN));
    EXPECT_EQ(table.size(), 0);
}

TEST(NetworkTransferCostTableTest, SeedDoesNotOverwriteMeasuredEdges) {
    NetworkTransferCostTable table;
    const UUID src{1, 2};
    const UUID dst{3, 4};

    ASSERT_TRUE(table.Seed(src, dst, 8000000.0, 100.0));
    ASSERT_TRUE(table.Update(src, dst, 4000000.0, 200.0));
    ASSERT_TRUE(table.Seed(src, dst, 8000000.0, 100.0));
    EXPECT_DOUBLE_EQ(*table.EstimateCostUs(src, dst, 1000), 2200.0);
}

TEST(NetworkTransferCostTableTest, RemoveClientDeletesInboundAndOutboundEdges) {
    NetworkTransferCostTable table;
    const UUID client{1, 2};
    const UUID peer{3, 4};
    const UUID other{5, 6};

    ASSERT_TRUE(table.Update(client, peer, 8000000.0, 100.0));
    ASSERT_TRUE(table.Update(peer, client, 8000000.0, 100.0));
    ASSERT_TRUE(table.Update(client, other, 8000000.0, 100.0));
    ASSERT_TRUE(table.Update(peer, other, 8000000.0, 100.0));

    table.RemoveClient(client);
    EXPECT_FALSE(table.EstimateCostUs(client, peer, 1000).has_value());
    EXPECT_FALSE(table.EstimateCostUs(peer, client, 1000).has_value());
    EXPECT_FALSE(table.EstimateCostUs(client, other, 1000).has_value());
    EXPECT_TRUE(table.EstimateCostUs(peer, other, 1000).has_value());
    EXPECT_EQ(table.size(), 1);
}

TEST(NetworkSampleCollectorTest, AggregatesAndRestoresDirtyReports) {
    NetworkSampleCollector collector(2);
    NetworkTransferSample sample;
    sample.remote_endpoint = "10.0.0.2:12345";
    sample.protocol = "tcp";
    sample.direction = NetworkTransferDirection::READ;
    sample.transferred_bytes = 1000;
    sample.duration_us = 1100;
    sample.success = true;

    collector.Record(sample);
    EXPECT_EQ(collector.PrepareReport(), nullptr);
    collector.AddRttSample(sample.remote_endpoint, 100);

    auto report = collector.PrepareReport();
    ASSERT_TRUE(report);
    ASSERT_EQ(report->samples.size(), 1);
    EXPECT_EQ(report->sequence, 1);
    EXPECT_EQ(report->samples[0].transferred_bytes, 1000);
    EXPECT_EQ(report->samples[0].duration_us, 1100);
    EXPECT_EQ(report->samples[0].bandwidth_sample_count, 1);
    EXPECT_EQ(report->samples[0].rtt_sample_count, 1);
    EXPECT_DOUBLE_EQ(report->samples[0].effective_bandwidth_bps, 8000000.0);
    EXPECT_EQ(collector.PrepareReport(), nullptr);

    collector.AddRttSample(sample.remote_endpoint, 100);
    EXPECT_EQ(collector.PrepareReport(), nullptr);
    collector.AddRttSample(sample.remote_endpoint, 300);
    auto rtt_update = collector.PrepareReport();
    ASSERT_TRUE(rtt_update);
    EXPECT_EQ(rtt_update->sequence, 2);
    EXPECT_DOUBLE_EQ(rtt_update->samples[0].rtt_us, 200.0);

    // A transfer recorded while the RPC is in flight must survive a later
    // RestoreDirty call for the older report.
    sample.duration_us = 1300;
    collector.Record(sample);
    collector.RestoreDirty(*rtt_update);
    auto retry = collector.PrepareReport();
    ASSERT_TRUE(retry);
    EXPECT_EQ(retry->sequence, 3);
    ASSERT_EQ(retry->samples.size(), 1);
    EXPECT_EQ(retry->samples[0].bandwidth_sample_count, 2);
    EXPECT_EQ(retry->samples[0].transferred_bytes, 2000);
}

}  // namespace
}  // namespace mooncake
