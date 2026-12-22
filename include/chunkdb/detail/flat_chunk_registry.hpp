#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cassert>
#include <cstddef>
#include <cstdint>
#include <iterator>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

namespace chunkdb::detail {

// The caller serializes mutations with its cache lock. Owners copied under
// the lock keep chunk addresses stable across changes to the slot array.
template <typename Key, typename Chunk, typename Hash>
class FlatChunkRegistry {
  public:
    using key_type = Key;
    using mapped_type = std::shared_ptr<Chunk>;
    using value_type = std::pair<Key, mapped_type>;
    static constexpr float kMaxLoadFactor = 0.5F;
    static constexpr std::size_t kMaxProbes = 16U;

  private:
    static constexpr auto kNone = std::numeric_limits<std::size_t>::max();
    static constexpr std::size_t kPrevious = 0U, kNext = 1U;
    static constexpr std::size_t kLeft = 0U, kRight = 1U;
    static_assert(kMaxProbes <= static_cast<std::size_t>(std::numeric_limits<std::uint16_t>::digits));

    struct Slot {
        std::size_t hash = 0U;
        value_type entry{};
        // Primary slots link live entries. Overflow slots use the same
        // fields as AVL children, with links stored as array indices.
        std::array<std::size_t, 2> links{kNone, kNone};
        std::uint16_t displaced = 0U; // Entries displaced from this home, even if the slot is empty.
        int height = 1; // Overflow tree only.
    };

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
            slot_ = registry_->SlotAt(registry_->NextIndex(slot_));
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
    [[nodiscard]] std::size_t bucket(const Key& key) const noexcept { return Home(hash_(key)); }
    [[nodiscard]] std::size_t allocation_bytes() const noexcept { return slots_.capacity() * sizeof(Slot); }

    [[nodiscard]] const_iterator begin() const noexcept {
        return {this, SlotAt(primary_head_ != kNone ? primary_head_ : FirstTail(tail_root_))};
    }
    [[nodiscard]] const_iterator end() const noexcept { return {this, nullptr}; }
    [[nodiscard]] const_iterator find(const Key& key) const noexcept { return {this, FindSlot(key, hash_(key))}; }

    // A missing key or a key in the overflow tree has no primary probe distance.
    [[nodiscard]] std::optional<std::size_t> probe_distance(const Key& key) const noexcept {
        const auto hash = hash_(key);
        const auto* slot = FindSlot(key, hash);
        if (slot == nullptr || !IsPrimary(slot)) return std::nullopt;
        return IndexOf(slot) - Home(hash);
    }

    std::pair<const_iterator, bool> emplace(const Key& key, mapped_type owner) {
        assert(owner);
        const auto hash = hash_(key);
        if (const auto* found = FindSlot(key, hash)) return {{this, found}, false};

        Slot entry{.hash = hash, .entry = {key, std::move(owner)}};
        const auto index = size_ < buckets_ / 2U ? InsertUnique(std::move(entry)) : Grow(std::move(entry));
        ++size_;
        return {{this, &slots_[index]}, true};
    }

    std::size_t erase(const Key& key) noexcept {
        const auto* slot = FindSlot(key, hash_(key));
        if (slot == nullptr) return 0U;
        EraseAt(IndexOf(slot), IsPrimary(slot));
        return 1U;
    }

    // Point erase for callers that already hold a result of find or emplace.
    void erase_at(const_iterator position) noexcept {
        assert(position.registry_ == this && position != end());
        EraseAt(IndexOf(position.slot_), IsPrimary(position.slot_));
    }

    const_iterator erase(const_iterator position) noexcept {
        assert(position.registry_ == this && position != end());
        auto successor = NextIndex(position.slot_);
        const auto index = IndexOf(position.slot_);
        const bool primary = IsPrimary(position.slot_);
        if (!primary && successor == slots_.size() - 1U) successor = index;
        EraseAt(index, primary);
        return {this, SlotAt(successor)};
    }

  private:
    static std::size_t ProbeCount(std::size_t buckets) noexcept {
        return std::min(kMaxProbes, buckets / 2U);
    }

    std::size_t Home(std::size_t hash) const noexcept { return hash & (buckets_ - 1U); }
    static std::uint16_t OffsetBit(std::size_t offset) noexcept {
        return static_cast<std::uint16_t>(1U << offset);
    }

    bool IsPrimary(const Slot* slot) const noexcept { return slot < slots_.data() + primary_size_; }
    std::size_t IndexOf(const Slot* slot) const noexcept {
        return static_cast<std::size_t>(slot - slots_.data());
    }
    const Slot* SlotAt(std::size_t index) const noexcept { return index == kNone ? nullptr : &slots_[index]; }

    static bool Less(std::size_t hash, const Key& key, const Slot& other) noexcept {
        return hash < other.hash || (hash == other.hash && key < other.entry.first);
    }

    [[nodiscard]] const Slot* FindSlot(const Key& key, std::size_t hash) const noexcept {
        if (buckets_ == 0U) return nullptr;
        const auto home = Home(hash);
        const auto& first = slots_[home];
        if (first.hash == hash && first.entry.second && first.entry.first == key) return &first;
        auto displaced = static_cast<unsigned>(first.displaced);
        while (displaced != 0U) {
            const auto offset = static_cast<std::size_t>(std::countr_zero(displaced));
            const auto& slot = slots_[home + offset];
            if (slot.hash == hash && slot.entry.first == key) return &slot;
            displaced &= displaced - 1U;
        }
        auto index = tail_root_;
        while (index != kNone) {
            const auto& slot = slots_[index];
            if (slot.hash == hash && slot.entry.first == key) return &slot;
            index = slot.links[Less(hash, key, slot) ? kLeft : kRight];
        }
        return nullptr;
    }

    std::size_t Grow(Slot entry) {
        if (buckets_ > slots_.max_size() / 2U) throw std::length_error("chunk registry is too large");
        FlatChunkRegistry replacement(hash_);
        replacement.buckets_ = buckets_ == 0U ? 2U : buckets_ * 2U;
        // Guard slots let probes extend past the final home without wrapping.
        replacement.primary_size_ = replacement.buckets_ + ProbeCount(replacement.buckets_) - 1U;
        replacement.slots_.resize(replacement.primary_size_);
        for (const auto& slot : slots_) {
            if (slot.entry.second) replacement.InsertUnique(slot);
        }
        const auto index = replacement.InsertUnique(std::move(entry));
        // Publish only after every potentially throwing allocation succeeds.
        slots_.swap(replacement.slots_);
        buckets_ = replacement.buckets_;
        primary_size_ = replacement.primary_size_;
        primary_head_ = replacement.primary_head_;
        tail_root_ = replacement.tail_root_;
        return index;
    }

    std::size_t InsertUnique(Slot entry) {
        const auto home = Home(entry.hash);
        const auto limit = home + ProbeCount(buckets_);
        for (auto index = home; index < limit; ++index) {
            auto& slot = slots_[index];
            if (slot.entry.second) continue;
            slot.hash = entry.hash;
            slot.entry = std::move(entry.entry);
            if (index != home) slots_[home].displaced |= OffsetBit(index - home);
            slot.links = {kNone, primary_head_};
            if (primary_head_ != kNone) slots_[primary_head_].links[kPrevious] = index;
            primary_head_ = index;
            return index;
        }

        if (slots_.size() == slots_.capacity()) {
            // Amortize relocation of the entire array, including the primary region.
            const auto extra = std::max<std::size_t>(4U, slots_.capacity() / 8U);
            slots_.reserve(slots_.size() + std::min(extra, slots_.max_size() - slots_.size()));
        }
        const auto index = slots_.size();
        entry.links = {kNone, kNone};
        entry.height = 1;
        slots_.push_back(std::move(entry));
        tail_root_ = InsertTail(tail_root_, index);
        return index;
    }

    void EraseAt(std::size_t index, bool primary) noexcept {
        if (primary) {
            auto& slot = slots_[index];
            const auto home = Home(slot.hash);
            if (index != home) slots_[home].displaced &= static_cast<std::uint16_t>(~OffsetBit(index - home));
            const auto [previous, next] = slot.links;
            if (previous == kNone) primary_head_ = next;
            else slots_[previous].links[kNext] = next;
            if (next != kNone) slots_[next].links[kPrevious] = previous;
            slot.entry.second.reset();
        } else {
            tail_root_ = EraseTail(tail_root_, index);
            const auto last = slots_.size() - 1U;
            if (index != last) {
                // Keep overflow slots packed. Only the moved node's incoming
                // tree link needs updating, even when the node is the root.
                auto* link = &tail_root_;
                const auto& moved = slots_[last];
                while (*link != last) {
                    auto& parent = slots_[*link];
                    link = &parent.links[Less(moved.hash, moved.entry.first, parent) ? kLeft : kRight];
                }
                *link = index;
                slots_[index] = std::move(slots_.back());
            }
            slots_.pop_back();
        }
        --size_;
    }

    std::size_t NextIndex(const Slot* slot) const noexcept {
        if (IsPrimary(slot)) {
            const auto next = slot->links[kNext];
            return next == kNone ? FirstTail(tail_root_) : next;
        }
        if (slot->links[kRight] != kNone) return FirstTail(slot->links[kRight]);
        auto successor = kNone;
        for (auto index = tail_root_; &slots_[index] != slot;) {
            const auto& ancestor = slots_[index];
            if (Less(slot->hash, slot->entry.first, ancestor)) {
                successor = index;
                index = ancestor.links[kLeft];
            } else {
                index = ancestor.links[kRight];
            }
        }
        return successor;
    }

    // Overflow uses an AVL tree ordered by (hash, coordinate). Even identical
    // full hashes need logarithmic lookup and erase work, with no allocation
    // or tombstones during erase.
    std::size_t FirstTail(std::size_t index) const noexcept {
        if (index == kNone) return kNone;
        while (slots_[index].links[kLeft] != kNone) index = slots_[index].links[kLeft];
        return index;
    }

    int Height(std::size_t index) const noexcept { return index == kNone ? 0 : slots_[index].height; }

    void UpdateHeight(std::size_t index) noexcept {
        auto& slot = slots_[index];
        slot.height = 1 + std::max(Height(slot.links[kLeft]), Height(slot.links[kRight]));
    }

    std::size_t Rotate(std::size_t root, std::size_t toward, std::size_t away) noexcept {
        const auto pivot = slots_[root].links[away];
        slots_[root].links[away] = slots_[pivot].links[toward];
        slots_[pivot].links[toward] = root;
        UpdateHeight(root);
        UpdateHeight(pivot);
        return pivot;
    }

    std::size_t Balance(std::size_t root) noexcept {
        UpdateHeight(root);
        auto& [left, right] = slots_[root].links;
        if (Height(left) > Height(right) + 1) {
            if (Height(slots_[left].links[kRight]) > Height(slots_[left].links[kLeft]))
                left = Rotate(left, kLeft, kRight);
            return Rotate(root, kRight, kLeft);
        }
        if (Height(right) > Height(left) + 1) {
            if (Height(slots_[right].links[kLeft]) > Height(slots_[right].links[kRight]))
                right = Rotate(right, kRight, kLeft);
            return Rotate(root, kLeft, kRight);
        }
        return root;
    }

    std::size_t InsertTail(std::size_t root, std::size_t index) noexcept {
        if (root == kNone) return index;
        const auto& entry = slots_[index];
        auto& child = slots_[root].links[Less(entry.hash, entry.entry.first, slots_[root]) ? kLeft : kRight];
        child = InsertTail(child, index);
        return Balance(root);
    }

    std::size_t EraseTail(std::size_t root, std::size_t index) noexcept {
        if (root == index) {
            const auto [left, right] = slots_[root].links;
            if (left == kNone) return right;
            if (right == kNone) return left;
            const auto successor = FirstTail(right);
            const auto rest = EraseTail(right, successor);
            slots_[successor].links = {left, rest};
            return Balance(successor);
        }
        const auto& entry = slots_[index];
        auto& child = slots_[root].links[Less(entry.hash, entry.entry.first, slots_[root]) ? kLeft : kRight];
        child = EraseTail(child, index);
        return Balance(root);
    }

    Hash hash_;
    std::vector<Slot> slots_{};
    std::size_t buckets_ = 0U;
    std::size_t primary_size_ = 0U;
    std::size_t primary_head_ = kNone;
    std::size_t tail_root_ = kNone;
    std::size_t size_ = 0U;
};

}  // namespace chunkdb::detail
