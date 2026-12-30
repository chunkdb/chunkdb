#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <span>
#include <vector>

#include "crypto.hpp"
#include "feed_slot_records.hpp"
#include "store_manifest.hpp"

namespace chunkdb {

// What all parts of a sharded table have in common, in every group of the cluster:
// the chunk size, the columns with their history, the options, the indexes, and the
// slots without positions (docs/storage-format/ranges.md, Definition). Copies share
// the content, which never changes.
class SharedDefinition {
  public:
    // A part adds its own fields to the manifest, and to the slots the owners that they
    // get later. They have to fit in any case, because nothing can refuse the definition
    // once the log has it.
    static constexpr std::size_t kPartManifestBytes = 1024U;
    static constexpr std::size_t kPartSlotBytes = 96U;

    // No definition.
    SharedDefinition() = default;
    // Takes from the manifest and the slots what a definition has, and leaves out
    // what belongs to one table directory. Throws std::invalid_argument for a
    // definition that no table can have.
    SharedDefinition(const StoreId& table, StoreManifest manifest, FeedSlotRecords slots);
    // Throws std::runtime_error for bytes that the encoder does not write.
    [[nodiscard]] static SharedDefinition Decode(const StoreId& table, std::span<const std::uint8_t> manifest,
        std::span<const std::uint8_t> slots);

    [[nodiscard]] explicit operator bool() const noexcept { return content_ != nullptr; }
    // Its store ID is the ID of the table.
    [[nodiscard]] const StoreManifest& manifest() const noexcept { return content_->manifest; }
    // In ascending name order.
    [[nodiscard]] const FeedSlotRecords& slots() const noexcept { return content_->slots; }
    [[nodiscard]] const std::vector<std::uint8_t>& manifest_bytes() const noexcept { return content_->manifest_bytes; }
    // Empty without a slot.
    [[nodiscard]] const std::vector<std::uint8_t>& slot_bytes() const noexcept { return content_->slot_bytes; }
    // Of both images with their lengths, as the record has them.
    [[nodiscard]] const crypto::Sha256Digest& digest() const noexcept { return content_->digest; }
    // Whether a table directory with this manifest has the chunk size, columns,
    // options and indexes of the definition.
    [[nodiscard]] bool Fits(const StoreManifest& part) const;

    friend bool operator==(const SharedDefinition& first, const SharedDefinition& second) noexcept {
        return first.content_ == second.content_ ||
            (first.content_ && second.content_ && first.digest() == second.digest());
    }

  private:
    struct Content {
        StoreManifest manifest{};
        FeedSlotRecords slots{};
        std::vector<std::uint8_t> manifest_bytes{};
        std::vector<std::uint8_t> slot_bytes{};
        crypto::Sha256Digest digest{};
    };
    std::shared_ptr<const Content> content_{};
};

}  // namespace chunkdb
