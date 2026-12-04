#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "network_transfer_cost.h"
#include "rpc_types.h"

namespace mooncake {

// Owns all client-side network observation state independently of Client.
// Transfer completion callbacks hold this object through a weak_ptr, so an
// outstanding TransferFuture cannot extend or access a destroyed Client.
class NetworkSampleCollector {
   public:
    explicit NetworkSampleCollector(size_t window_size)
        : window_size_(std::max<size_t>(1, window_size)) {}

    struct ProbeTarget {
        std::string endpoint;
    };

    struct Report {
        uint64_t sequence{0};
        std::vector<NetworkTransferSample> samples;
        std::vector<std::string> reported_keys;
    };

    void Record(const NetworkTransferSample& sample) {
        if (sample.remote_endpoint.empty() || !sample.success ||
            sample.transferred_bytes == 0 || sample.duration_us == 0) {
            return;
        }

        const std::string key = MakeTransferKey(sample);
        std::lock_guard<std::mutex> lock(mutex_);
        auto it = transfer_windows_.find(key);
        if (it == transfer_windows_.end()) {
            if (transfer_windows_.size() >= kMaxTrackedEdges) {
                transfer_windows_.erase(transfer_windows_.begin());
            }
            it = transfer_windows_.try_emplace(key, window_size_).first;
        }

        auto& state = it->second;
        if (!state.window.Add(sample.transferred_bytes, sample.duration_us)) {
            return;
        }
        state.latest_sample = sample;
        state.dirty = true;
    }

    std::vector<ProbeTarget> SnapshotProbeTargets() const {
        std::lock_guard<std::mutex> lock(mutex_);
        std::unordered_set<std::string> seen;
        std::vector<ProbeTarget> targets;
        targets.reserve(transfer_windows_.size());
        for (const auto& [_, state] : transfer_windows_) {
            const auto& endpoint = state.latest_sample.remote_endpoint;
            if (!endpoint.empty() && seen.insert(endpoint).second) {
                targets.push_back({endpoint});
            }
        }
        return targets;
    }

    void AddRttSample(const std::string& endpoint, uint64_t rtt_us) {
        if (endpoint.empty() || rtt_us == 0) {
            return;
        }

        std::lock_guard<std::mutex> lock(mutex_);
        auto it = rtt_windows_.find(endpoint);
        if (it == rtt_windows_.end()) {
            if (rtt_windows_.size() >= kMaxTrackedPeers) {
                rtt_windows_.erase(rtt_windows_.begin());
            }
            it = rtt_windows_.try_emplace(endpoint, window_size_).first;
        }
        it->second.window.Add(rtt_us);
        const double average_rtt_us = it->second.window.AverageRttUs();
        for (auto& [_, transfer] : transfer_windows_) {
            if (transfer.latest_sample.remote_endpoint == endpoint &&
                transfer.last_reported_rtt_us != average_rtt_us) {
                transfer.dirty = true;
            }
        }
    }

    // Marks prepared windows clean. If the RPC fails, call RestoreDirty with
    // the same report. Samples recorded concurrently remain dirty regardless
    // of the RPC result. A retry uses a new sequence and the newly aggregated
    // window; Master updates are replacements rather than accumulations.
    std::shared_ptr<Report> PrepareReport() {
        auto report = std::make_shared<Report>();
        std::lock_guard<std::mutex> lock(mutex_);
        report->samples.reserve(transfer_windows_.size());
        report->reported_keys.reserve(transfer_windows_.size());
        for (auto& [key, state] : transfer_windows_) {
            if (!state.dirty || state.window.sample_count() == 0) {
                continue;
            }

            auto rtt_it = rtt_windows_.find(state.latest_sample.remote_endpoint);
            if (rtt_it == rtt_windows_.end() ||
                rtt_it->second.window.sample_count() == 0) {
                continue;
            }

            const double average_rtt_us = rtt_it->second.window.AverageRttUs();
            const double effective_bandwidth_bps =
                state.window.EffectiveBandwidthBps(average_rtt_us);
            if (!std::isfinite(effective_bandwidth_bps) ||
                effective_bandwidth_bps <= 0.0) {
                continue;
            }

            NetworkTransferSample aggregated = state.latest_sample;
            aggregated.remote_client_id = std::nullopt;
            aggregated.transferred_bytes = state.window.total_bytes();
            aggregated.duration_us = state.window.total_duration_us();
            aggregated.effective_bandwidth_bps = effective_bandwidth_bps;
            aggregated.rtt_us = average_rtt_us;
            aggregated.bandwidth_sample_count =
                static_cast<uint32_t>(state.window.sample_count());
            aggregated.rtt_sample_count =
                static_cast<uint32_t>(rtt_it->second.window.sample_count());
            aggregated.success = true;
            report->samples.push_back(std::move(aggregated));
            report->reported_keys.push_back(key);
            state.dirty = false;
            state.last_reported_rtt_us = average_rtt_us;
        }

        if (report->samples.empty()) {
            return nullptr;
        }
        report->sequence = ++report_sequence_;
        return report;
    }

    void RestoreDirty(const Report& report) {
        std::lock_guard<std::mutex> lock(mutex_);
        for (const auto& key : report.reported_keys) {
            auto it = transfer_windows_.find(key);
            if (it != transfer_windows_.end()) {
                it->second.dirty = true;
            }
        }
    }

   private:
    struct TransferWindowState {
        explicit TransferWindowState(size_t window_size) : window(window_size) {}

        NetworkTransferWindow window;
        NetworkTransferSample latest_sample;
        bool dirty{false};
        double last_reported_rtt_us{0.0};
    };

    struct RttWindowState {
        explicit RttWindowState(size_t window_size) : window(window_size) {}

        NetworkRttWindow window;
    };

    static std::string MakeTransferKey(const NetworkTransferSample& sample) {
        return sample.remote_endpoint + "/" +
               std::to_string(static_cast<uint8_t>(sample.direction));
    }

    static constexpr size_t kMaxTrackedEdges = 256;
    static constexpr size_t kMaxTrackedPeers = 256;

    const size_t window_size_;
    mutable std::mutex mutex_;
    std::unordered_map<std::string, TransferWindowState> transfer_windows_;
    std::unordered_map<std::string, RttWindowState> rtt_windows_;
    uint64_t report_sequence_{0};
};

}  // namespace mooncake
