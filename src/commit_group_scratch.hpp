#pragma once

#include <algorithm>
#include <array>
#include <bit>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <limits>
#include <optional>
#include <span>
#include <stdexcept>

#include "chunkdb/crc32.hpp"

namespace chunkdb {

// Private random-access bytes for a single observation. Zero is reserved as
// an absent address, and no private address is written to serving artifacts.
struct CommitGroupScratchIo {
    std::function<void(std::uint64_t, std::span<std::uint8_t>)> read{};
    std::function<void(std::uint64_t, std::span<const std::uint8_t>)> write{};
};

namespace group_scratch {

template <typename UInt> UInt Load(std::span<const std::uint8_t> bytes, std::size_t at) {
    UInt value = 0U;
    for (std::size_t i = 0U; i < sizeof(UInt); ++i)
        value = static_cast<UInt>(value | (static_cast<UInt>(bytes[at + i]) << (8U * i)));
    return value;
}

template <typename UInt> void Store(std::span<std::uint8_t> bytes, std::size_t at, UInt value) {
    for (std::size_t i = 0U; i < sizeof(UInt); ++i) bytes[at + i] = static_cast<std::uint8_t>(value >> (8U * i));
}

class Records {
  public:
    explicit Records(const CommitGroupScratchIo& io) : io_(io) {}
    Records(const Records&) = delete;
    Records& operator=(const Records&) = delete;

    template <std::size_t Bytes> static constexpr std::size_t Extent = Bytes + sizeof(std::uint32_t);

    template <std::size_t Bytes> std::uint64_t Append(const std::array<std::uint8_t, Bytes>& value) {
        if (end_ > static_cast<std::uint64_t>(std::numeric_limits<std::int64_t>::max()) - Extent<Bytes>)
            throw std::runtime_error("commit group recovery scratch exceeds file position limit");
        const auto address = end_;
        Write(address, value);
        end_ += Extent<Bytes>;
        return address;
    }

    template <std::size_t Bytes> [[nodiscard]] std::array<std::uint8_t, Bytes> Read(std::uint64_t address) const {
        CheckExtent(address, Extent<Bytes>);
        std::array<std::uint8_t, Extent<Bytes>> raw{};
        io_.read(address - 1U, raw);
        if (Load<std::uint32_t>(raw, Bytes) != Crc32(raw.data(), Bytes))
            throw std::runtime_error("invalid recovery scratch index node or record checksum");
        std::array<std::uint8_t, Bytes> value{};
        std::copy_n(raw.begin(), Bytes, value.begin());
        return value;
    }

    template <std::size_t Bytes> void Replace(std::uint64_t address, const std::array<std::uint8_t, Bytes>& value) {
        CheckExtent(address, Extent<Bytes>);
        Write(address, value);
    }

  private:
    void CheckExtent(std::uint64_t address, std::size_t bytes) const {
        if (address == 0U || address >= end_ || bytes > end_ - address)
            throw std::runtime_error("invalid commit group recovery scratch reference");
    }

    template <std::size_t Bytes> void Write(std::uint64_t address, const std::array<std::uint8_t, Bytes>& value) {
        std::array<std::uint8_t, Extent<Bytes>> raw{};
        std::copy(value.begin(), value.end(), raw.begin());
        Store(raw, Bytes, Crc32(raw.data(), Bytes));
        io_.write(address - 1U, raw);
    }

    const CommitGroupScratchIo& io_;
    std::uint64_t end_ = 1U;
};

// A compressed radix index. Each key adds a leaf and at most one branch.
// Branch bits increase along each path, bounding lookups and traversal depth.
template <std::size_t KeyBytes, std::size_t ValueBytes> class Index {
  public:
    using Key = std::array<std::uint8_t, KeyBytes>;
    using Value = std::array<std::uint8_t, ValueBytes>;

    explicit Index(Records& records) : records_(records) {}

    [[nodiscard]] std::optional<Value> Find(const Key& key) const {
        if (root_ == 0U) return {};
        const auto link = Locate(key, kLeaf);
        if (!std::equal(key.begin(), key.end(), link.node.begin() + kPrefix)) return {};
        return LeafValue(link.node);
    }

    void Put(const Key& key, const Value& value) {
        const auto leaf = Leaf(key, value);
        if (root_ == 0U) {
            root_ = records_.Append(leaf);
            return;
        }
        const auto existing = Locate(key, kLeaf);
        const auto different = std::mismatch(key.begin(), key.end(), existing.node.begin() + kPrefix);
        if (different.first == key.end()) {
            records_.Replace(existing.address, leaf);
            return;
        }

        const auto byte = static_cast<std::size_t>(different.first - key.begin());
        const auto difference = static_cast<std::uint8_t>(*different.first ^ *different.second);
        const auto bit = static_cast<std::uint16_t>(8U * byte + static_cast<unsigned>(std::countl_zero(difference)));
        const auto link = Locate(key, bit);
        const auto side = Side(key, bit);
        const auto address = records_.Append(leaf);
        Node branch{};
        Store(branch, 0U, bit);
        Store(branch, ChildAt(side), address);
        Store(branch, ChildAt(1U - side), link.address);
        const auto split = records_.Append(branch);
        if (link.parent == 0U) {
            root_ = split;
        } else {
            auto parent = Read(link.parent, 0U);
            Store(parent, ChildAt(Side(key, Bit(parent))), split);
            records_.Replace(link.parent, parent);
        }
    }

    template <typename Visit> void VisitLeaves(const Visit& visit) const {
        if (root_ != 0U) Walk(root_, 0U, visit);
    }

  private:
    static_assert(KeyBytes != 0U && KeyBytes <= std::numeric_limits<std::uint16_t>::max() / 8U);
    static constexpr auto kLeaf = static_cast<std::uint16_t>(KeyBytes * 8U);
    static constexpr std::size_t kPrefix = sizeof(std::uint16_t);
    static constexpr std::size_t kNodeBytes = kPrefix + std::max(2U * sizeof(std::uint64_t), KeyBytes + ValueBytes);
    using Node = std::array<std::uint8_t, kNodeBytes>;
    struct Link {
        std::uint64_t address = 0U;
        std::uint64_t parent = 0U;
        Node node{};
    };

    static Node Leaf(const Key& key, const Value& value) {
        Node node{};
        Store(node, 0U, kLeaf);
        std::copy(key.begin(), key.end(), node.begin() + kPrefix);
        std::copy(value.begin(), value.end(), node.begin() + kPrefix + KeyBytes);
        return node;
    }
    static Value LeafValue(const Node& node) {
        Value value{};
        std::copy_n(node.begin() + kPrefix + KeyBytes, ValueBytes, value.begin());
        return value;
    }
    static std::uint16_t Bit(const Node& node) { return Load<std::uint16_t>(node, 0U); }
    static std::size_t Side(const Key& key, std::uint16_t bit) { return (key[bit / 8U] >> (7U - bit % 8U)) & 1U; }
    static std::size_t ChildAt(std::size_t side) { return kPrefix + side * sizeof(std::uint64_t); }

    Node Read(std::uint64_t address, unsigned minimum) const {
        const auto node = records_.Read<kNodeBytes>(address);
        if (Bit(node) < minimum || Bit(node) > kLeaf)
            throw std::runtime_error("invalid commit group recovery scratch index order");
        return node;
    }

    Link Locate(const Key& key, std::uint16_t before) const {
        auto address = root_;
        std::uint64_t parent = 0U;
        unsigned minimum = 0U;
        for (;;) {
            const auto node = Read(address, minimum);
            const auto bit = Bit(node);
            if (bit >= before) return {address, parent, node};
            parent = address;
            address = Load<std::uint64_t>(node, ChildAt(Side(key, bit)));
            minimum = static_cast<unsigned>(bit) + 1U;
        }
    }

    template <typename Visit> void Walk(std::uint64_t address, unsigned minimum, const Visit& visit) const {
        const auto node = Read(address, minimum);
        const auto bit = Bit(node);
        if (bit == kLeaf) {
            Key key{};
            std::copy_n(node.begin() + kPrefix, KeyBytes, key.begin());
            visit(key, LeafValue(node));
            return;
        }
        const auto next = static_cast<unsigned>(bit) + 1U;
        Walk(Load<std::uint64_t>(node, ChildAt(0U)), next, visit);
        Walk(Load<std::uint64_t>(node, ChildAt(1U)), next, visit);
    }

    Records& records_;
    std::uint64_t root_ = 0U;
};

}  // namespace group_scratch
}  // namespace chunkdb
