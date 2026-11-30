#pragma once

#include <algorithm>
#include <cassert>
#include <cstddef>
#include <iterator>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

namespace chunkdb::detail {

// The caller serializes mutations with its cache lock. Slots can move on
// insertion or erase. Owners copied under the lock keep chunk addresses stable.
template <typename Key, typename Chunk, typename Hash>
class FlatChunkRegistry {
  public:
    using key_type = Key;
    using mapped_type = std::shared_ptr<Chunk>;
    using value_type = std::pair<Key, mapped_type>;
    static constexpr float kMaxLoadFactor = 0.5F;
    static constexpr std::size_t kMaxProbes = 16U;

  private:
    struct Slot {
        std::size_t hash = 0U;
        value_type entry{};
    };
    using Slots = std::vector<Slot>;

  public:
    class const_iterator {
      public:
        using iterator_category = std::forward_iterator_tag;
        using difference_type = std::ptrdiff_t;
        using value_type = typename FlatChunkRegistry::value_type;
        using pointer = const value_type*;
        using reference = const value_type&;

        const_iterator() = default;
        reference operator*() const noexcept { return slot_->entry; }
        pointer operator->() const noexcept { return &**this; }
        const_iterator& operator++() noexcept {
            slot_ = registry_->NextOccupied(slot_ + 1);
            return *this;
        }
        const_iterator operator++(int) noexcept {
            auto previous = *this;
            ++*this;
            return previous;
        }
        bool operator==(const const_iterator&) const noexcept = default;

      private:
        friend class FlatChunkRegistry;
        const_iterator(const FlatChunkRegistry* registry, const Slot* slot) noexcept
            : registry_(registry), slot_(slot) {}
        const FlatChunkRegistry* registry_ = nullptr;
        const Slot* slot_ = nullptr;
    };

    explicit FlatChunkRegistry(const Hash& hash = Hash{}) : hash_(hash) {}
    FlatChunkRegistry(const FlatChunkRegistry&) = delete;
    FlatChunkRegistry& operator=(const FlatChunkRegistry&) = delete;

    [[nodiscard]] bool empty() const noexcept { return size_ == 0U; }
    [[nodiscard]] std::size_t size() const noexcept { return size_; }
    [[nodiscard]] std::size_t bucket_count() const noexcept { return buckets_; }
    [[nodiscard]] std::size_t bucket(const Key& key) const noexcept { return hash_(key) & (buckets_ - 1U); }
    [[nodiscard]] std::size_t allocation_bytes() const noexcept { return slots_.capacity() * sizeof(Slot); }

    [[nodiscard]] const_iterator begin() const noexcept { return {this, NextOccupied(slots_.data())}; }
    [[nodiscard]] const_iterator end() const noexcept { return {this, nullptr}; }
    [[nodiscard]] const_iterator find(const Key& key) const noexcept { return {this, FindSlot(key, hash_(key))}; }

    // A missing key or a key in the sorted tail has no linear-probe distance.
    [[nodiscard]] std::optional<std::size_t> probe_distance(const Key& key) const noexcept {
        const auto hash = hash_(key);
        const auto* slot = FindSlot(key, hash);
        if (slot == nullptr) return std::nullopt;
        const auto index = IndexOf(slot);
        if (index >= PrimarySize(buckets_)) return std::nullopt;
        return index - (hash & (buckets_ - 1U));
    }

    std::pair<const_iterator, bool> emplace(const Key& key, mapped_type owner) {
        assert(owner);
        const auto hash = hash_(key);
        if (const auto* found = FindSlot(key, hash)) return {{this, found}, false};

        Slot entry{hash, {key, std::move(owner)}};
        std::size_t index;
        if (size_ < buckets_ / 2U) {
            index = InsertUnique(slots_, buckets_, std::move(entry));
        } else {
            if (buckets_ > slots_.max_size() / 2U) throw std::length_error("chunk registry is too large");
            const auto buckets = buckets_ == 0U ? 2U : buckets_ * 2U;
            // Build the complete replacement before publishing it. The old
            // owners and probe paths survive an allocation failure, even in the tail.
            Slots replacement(PrimarySize(buckets));
            for (const auto& slot : slots_) {
                if (slot.entry.second) InsertUnique(replacement, buckets, slot);
            }
            index = InsertUnique(replacement, buckets, std::move(entry));
            slots_.swap(replacement);
            buckets_ = buckets;
        }
        ++size_;
        return {{this, &slots_[index]}, true};
    }

    std::size_t erase(const Key& key) noexcept {
        const auto* slot = FindSlot(key, hash_(key));
        if (slot == nullptr) return 0U;
        EraseAt(IndexOf(slot));
        return 1U;
    }

    const_iterator erase(const_iterator position) noexcept {
        assert(position.registry_ == this && position != end());
        const auto index = IndexOf(position.slot_);
        EraseAt(index);
        return {this, NextOccupied(slots_.data() + index)};
    }

  private:
    static std::size_t ProbeCount(std::size_t buckets) noexcept {
        return std::min(kMaxProbes, buckets / 2U);
    }

    static std::size_t PrimarySize(std::size_t buckets) noexcept {
        // A short guard region keeps probes from wrapping so erase can return
        // the next unvisited slot in a forward scan.
        return buckets == 0U ? 0U : buckets + ProbeCount(buckets) - 1U;
    }

    static auto TailPosition(auto& slots, std::size_t primary, std::size_t hash, const Key& key) noexcept {
        return std::lower_bound(slots.begin() + static_cast<std::ptrdiff_t>(primary), slots.end(), hash,
            [&key](const Slot& slot, std::size_t target) {
                return slot.hash < target || (slot.hash == target && slot.entry.first < key);
            });
    }

    [[nodiscard]] const Slot* FindSlot(const Key& key, std::size_t hash) const noexcept {
        if (buckets_ == 0U) return nullptr;
        const auto home = hash & (buckets_ - 1U);
        auto index = home;
        do {
            const auto& slot = slots_[index];
            if (!slot.entry.second) break;
            if (slot.hash == hash && slot.entry.first == key) return &slot;
        } while (++index - home < ProbeCount(buckets_));
        // A fixed probe budget is safe even for distinct keys with identical
        // full hashes. Excess entries share the same array, sorted by hash
        // and coordinate, so overflow finds use a binary search.
        const auto primary = PrimarySize(buckets_);
        if (slots_.size() == primary) return nullptr;
        const auto tail = TailPosition(slots_, primary, hash, key);
        if (tail == slots_.end() || tail->hash != hash || !(tail->entry.first == key)) return nullptr;
        return &*tail;
    }

    static std::size_t InsertUnique(Slots& slots, std::size_t buckets, Slot entry) {
        const auto home = entry.hash & (buckets - 1U);
        const auto limit = home + ProbeCount(buckets);
        for (auto index = home; index < limit; ++index) {
            if (!slots[index].entry.second) {
                slots[index] = std::move(entry);
                return index;
            }
        }
        const auto primary = PrimarySize(buckets);
        const auto position = TailPosition(slots, primary, entry.hash, entry.entry.first) - slots.begin();
        if (slots.size() == slots.capacity()) {
            // Grow the rare tail without doubling the whole primary region.
            const auto extra = std::max<std::size_t>(4U, (slots.size() - primary) / 2U);
            slots.reserve(slots.size() + std::min(extra, slots.max_size() - slots.size()));
        }
        slots.insert(slots.begin() + position, std::move(entry));
        return static_cast<std::size_t>(position);
    }

    void EraseAt(std::size_t index) noexcept {
        const auto primary = PrimarySize(buckets_);
        if (index >= primary) {
            slots_.erase(slots_.begin() + static_cast<std::ptrdiff_t>(index));
        } else {
            const auto probes = ProbeCount(buckets_);
            auto hole = index;
            // A slot farther from the hole cannot have probed through it.
            for (auto next = index + 1U; next < primary && next - hole < probes && slots_[next].entry.second; ++next) {
                if ((slots_[next].hash & (buckets_ - 1U)) <= hole) {
                    slots_[hole] = std::move(slots_[next]);
                    hole = next;
                }
            }
            slots_[hole] = Slot{};
        }
        --size_;
    }

    [[nodiscard]] std::size_t IndexOf(const Slot* slot) const noexcept {
        return static_cast<std::size_t>(slot - slots_.data());
    }

    [[nodiscard]] const Slot* NextOccupied(const Slot* slot) const noexcept {
        const auto* end = slots_.data() + slots_.size();
        while (slot != end && !slot->entry.second) ++slot;
        return slot == end ? nullptr : slot;
    }

    Hash hash_;
    Slots slots_{};
    std::size_t buckets_ = 0U;
    std::size_t size_ = 0U;
};

}  // namespace chunkdb::detail
