#pragma once

#include <algorithm>
#include <cmath>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <mutex>
#include <optional>
#include <unordered_map>

#include "types.h"

namespace mooncake {

class NetworkTransferWindow {
   public:
    explicit NetworkTransferWindow(size_t capacity)
        : capacity_(std::max<size_t>(capacity, 1)) {}

    bool Add(uint64_t transferred_bytes, uint64_t duration_us) {
        if (transferred_bytes == 0 || duration_us == 0) {
            return false;
        }
        while (samples_.size() >= capacity_ || WouldOverflow(transferred_bytes,
                                                             duration_us)) {
            RemoveOldest();
        }
        samples_.push_back({transferred_bytes, duration_us});
        total_bytes_ += transferred_bytes;
        total_duration_us_ += duration_us;
        return true;
    }

    size_t sample_count() const { return samples_.size(); }
    uint64_t total_bytes() const { return total_bytes_; }
    uint64_t total_duration_us() const { return total_duration_us_; }

    double EffectiveBandwidthBps(double average_rtt_us) const {
        if (samples_.empty() || !std::isfinite(average_rtt_us) ||
            average_rtt_us <= 0.0) {
            return 0.0;
        }
        const double payload_duration_us =
            static_cast<double>(total_duration_us_) -
            average_rtt_us * static_cast<double>(samples_.size());
        if (payload_duration_us <= 0.0) {
            return 0.0;
        }
        return static_cast<double>(total_bytes_) * 8.0 * 1000000.0 /
               payload_duration_us;
    }

   private:
    struct Sample {
        uint64_t transferred_bytes;
        uint64_t duration_us;
    };

    bool WouldOverflow(uint64_t bytes, uint64_t duration_us) const {
        return bytes > std::numeric_limits<uint64_t>::max() - total_bytes_ ||
               duration_us >
                   std::numeric_limits<uint64_t>::max() - total_duration_us_;
    }

    void RemoveOldest() {
        total_bytes_ -= samples_.front().transferred_bytes;
        total_duration_us_ -= samples_.front().duration_us;
        samples_.pop_front();
    }

    const size_t capacity_;
    std::deque<Sample> samples_;
    uint64_t total_bytes_{0};
    uint64_t total_duration_us_{0};
};

class NetworkRttWindow {
   public:
    explicit NetworkRttWindow(size_t capacity)
        : capacity_(std::max<size_t>(capacity, 1)) {}

    bool Add(uint64_t rtt_us) {
        if (rtt_us == 0) {
            return false;
        }
        while (samples_.size() >= capacity_ ||
               rtt_us > std::numeric_limits<uint64_t>::max() - total_rtt_us_) {
            RemoveOldest();
        }
        samples_.push_back(rtt_us);
        total_rtt_us_ += rtt_us;
        return true;
    }

    size_t sample_count() const { return samples_.size(); }

    double AverageRttUs() const {
        return samples_.empty()
                   ? 0.0
                   : static_cast<double>(total_rtt_us_) / samples_.size();
    }

   private:
    void RemoveOldest() {
        total_rtt_us_ -= samples_.front();
        samples_.pop_front();
    }

    const size_t capacity_;
    std::deque<uint64_t> samples_;
    uint64_t total_rtt_us_{0};
};

// Thread-safe directed link-cost table. Memory is bounded so malformed or
// untrusted reports cannot grow it indefinitely.
class NetworkTransferCostTable {
   public:
    static constexpr size_t kMaxEdges = 65536;

    explicit NetworkTransferCostTable(bool directional_bandwidth = true)
        : directional_bandwidth_(directional_bandwidth) {}

    void SetDirectionalBandwidth(bool enabled) {
        std::lock_guard<std::mutex> lock(mutex_);
        directional_bandwidth_ = enabled;
    }

    bool Update(const UUID& src_client_id, const UUID& dst_client_id,
                double effective_bandwidth_bps, double rtt_us) {
        if (src_client_id == dst_client_id ||
            !std::isfinite(effective_bandwidth_bps) ||
            effective_bandwidth_bps <= 0.0 || !std::isfinite(rtt_us) ||
            rtt_us <= 0.0) {
            return false;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        const EdgeKey forward{src_client_id, dst_client_id};
        const EdgeKey reverse{dst_client_id, src_client_id};
        const size_t new_edges =
            static_cast<size_t>(!records_.contains(forward)) +
            static_cast<size_t>(!directional_bandwidth_ &&
                                !records_.contains(reverse));
        if (records_.size() + new_edges > kMaxEdges) {
            return false;
        }
        UpdateOne(forward, effective_bandwidth_bps, rtt_us);
        if (!directional_bandwidth_) {
            UpdateOne(reverse, effective_bandwidth_bps, rtt_us);
        }
        return true;
    }

    // Seed an initial estimate without overwriting a measured/seeded edge.
    bool Seed(const UUID& src_client_id, const UUID& dst_client_id,
              double effective_bandwidth_bps, double rtt_us) {
        if (src_client_id == dst_client_id ||
            !std::isfinite(effective_bandwidth_bps) ||
            effective_bandwidth_bps <= 0.0 || !std::isfinite(rtt_us) ||
            rtt_us <= 0.0) {
            return false;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        const EdgeKey forward{src_client_id, dst_client_id};
        const EdgeKey reverse{dst_client_id, src_client_id};
        if (records_.contains(forward) &&
            (directional_bandwidth_ || records_.contains(reverse))) {
            return true;
        }
        const size_t new_edges =
            static_cast<size_t>(!records_.contains(forward)) +
            static_cast<size_t>(!directional_bandwidth_ &&
                                !records_.contains(reverse));
        if (records_.size() + new_edges > kMaxEdges) {
            return false;
        }
        if (!records_.contains(forward)) {
            UpdateOne(forward, effective_bandwidth_bps, rtt_us);
        }
        if (!directional_bandwidth_ && !records_.contains(reverse)) {
            UpdateOne(reverse, effective_bandwidth_bps, rtt_us);
        }
        return true;
    }

    std::optional<double> EstimateCostUs(const UUID& src_client_id,
                                         const UUID& dst_client_id,
                                         uint64_t data_size_bytes) const {
        if (src_client_id == dst_client_id) {
            return 0.0;
        }
        std::lock_guard<std::mutex> lock(mutex_);
        const auto it = records_.find({src_client_id, dst_client_id});
        if (it == records_.end()) {
            return std::nullopt;
        }
        const double cost_us =
            it->second.rtt_us + static_cast<double>(data_size_bytes) *
                                    it->second.transfer_us_per_byte;
        return std::isfinite(cost_us) ? std::optional<double>(cost_us)
                                      : std::nullopt;
    }

    void RemoveClient(const UUID& client_id) {
        std::lock_guard<std::mutex> lock(mutex_);
        for (auto it = records_.begin(); it != records_.end();) {
            if (it->first.src_client_id == client_id ||
                it->first.dst_client_id == client_id) {
                it = records_.erase(it);
            } else {
                ++it;
            }
        }
    }

    size_t size() const {
        std::lock_guard<std::mutex> lock(mutex_);
        return records_.size();
    }

   private:
    struct EdgeKey {
        UUID src_client_id;
        UUID dst_client_id;
        bool operator==(const EdgeKey&) const = default;
    };

    struct EdgeKeyHash {
        size_t operator()(const EdgeKey& key) const {
            size_t seed = 0;
            Combine(seed, key.src_client_id.first);
            Combine(seed, key.src_client_id.second);
            Combine(seed, key.dst_client_id.first);
            Combine(seed, key.dst_client_id.second);
            return seed;
        }

        static void Combine(size_t& seed, uint64_t value) {
            seed ^= std::hash<uint64_t>{}(value) +
                    static_cast<size_t>(0x9e3779b9) + (seed << 6) + (seed >> 2);
        }
    };

    struct Record {
        double transfer_us_per_byte;
        double rtt_us;
    };

    bool UpdateOne(const UUID& src, const UUID& dst, double bandwidth_bps,
                   double rtt_us) {
        const EdgeKey key{src, dst};
        if (records_.size() >= kMaxEdges && !records_.contains(key)) {
            return false;
        }
        records_[key] = Record{8.0 * 1000000.0 / bandwidth_bps, rtt_us};
        return true;
    }

    bool directional_bandwidth_;
    mutable std::mutex mutex_;
    std::unordered_map<EdgeKey, Record, EdgeKeyHash> records_;
};

}  // namespace mooncake
