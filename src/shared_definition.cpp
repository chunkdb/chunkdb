#include "shared_definition.hpp"

#include <algorithm>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

#include "chunk_store_internal.hpp"
#include "chunkdb/geometry.hpp"
#include "feature_flags.hpp"

namespace chunkdb {
namespace {

using Bytes = std::vector<std::uint8_t>;

[[noreturn]] void Damaged(const std::string& detail) {
    throw std::runtime_error("the definition of a sharded table: " + detail);
}

// The manifest as every group would write it. The features of a directory and what
// one table directory remembers are no part of the definition.
StoreManifest Common(StoreManifest manifest, const StoreId& table) {
    if (manifest.schema.pending) throw std::invalid_argument("a sharded table has no unfinished column change");
    StoreManifest common;
    common.store_id = table;
    common.features.incompat = kFeatureChunkModel | (manifest.indexes.empty() ? 0U : kFeatureSecondaryIndexes);
    common.geometry = manifest.geometry;
    common.options = EncodeTableOptions(DecodeTableOptions(manifest.options));
    if (!manifest.chunk_schema) manifest.chunk_schema = Geometry(manifest.geometry, manifest.schema).chunk_schema();
    common.schema = std::move(manifest.schema);
    common.chunk_schema = std::move(manifest.chunk_schema);
    common.indexes = std::move(manifest.indexes);
    return common;
}

FeedSlotRecords Common(FeedSlotRecords slots, const StoreId& table, std::uint8_t dims) {
    FeedSlotRecords common;
    common.epoch = table;
    common.dims = dims;
    for (auto& slot : slots.slots) {
        FeedSlotRecord record;
        record.name = std::move(slot.name);
        record.filters = std::move(slot.filters);
        record.owner = std::move(slot.owner);
        record.partitions.assign(slot.partitions.size(), FeedSlotPartition{0U, false});
        common.slots.push_back(std::move(record));
    }
    std::ranges::sort(common.slots, {}, &FeedSlotRecord::name);
    return common;
}

}  // namespace

SharedDefinition::SharedDefinition(const StoreId& table, StoreManifest manifest, FeedSlotRecords slots) {
    auto content = std::make_shared<Content>();
    content->manifest_bytes = SerializeStoreManifest(Common(std::move(manifest), table));
    if (content->manifest_bytes.size() > kStoreManifestMaxSize - kPartManifestBytes)
        throw std::invalid_argument("the columns, options and indexes of a sharded table take at most " +
            std::to_string(kStoreManifestMaxSize - kPartManifestBytes) + " bytes with the history of the columns");
    content->manifest = ParseStoreManifest(content->manifest_bytes);
    if (const auto reason = UnsupportedSchemaReason(content->manifest.schema); !reason.empty()) throw std::invalid_argument(reason);
    content->slots = Common(std::move(slots), table, content->manifest.geometry.dims);
    if (!content->slots.slots.empty()) content->slot_bytes = SerializeFeedSlotRecords(content->slots);
    if (content->slot_bytes.size() + kPartSlotBytes * content->slots.slots.size() > kMaxFeedSlotRecordsBytes)
        throw std::invalid_argument("the slots of a sharded table take at most " + std::to_string(kMaxFeedSlotRecordsBytes) +
            " bytes, with " + std::to_string(kPartSlotBytes) + " more for each");
    Bytes image;
    WriteLe32(image, static_cast<std::uint32_t>(content->manifest_bytes.size()));
    image.insert(image.end(), content->manifest_bytes.begin(), content->manifest_bytes.end());
    WriteLe32(image, static_cast<std::uint32_t>(content->slot_bytes.size()));
    image.insert(image.end(), content->slot_bytes.begin(), content->slot_bytes.end());
    content->digest = crypto::Sha256Of(image);
    content_ = std::move(content);
}

SharedDefinition SharedDefinition::Decode(const StoreId& table, std::span<const std::uint8_t> manifest,
    std::span<const std::uint8_t> slots) {
    std::optional<SharedDefinition> definition;
    try {
        definition.emplace(table, ParseStoreManifest(Bytes(manifest.begin(), manifest.end())),
            slots.empty() ? FeedSlotRecords{} : ParseFeedSlotRecords(Bytes(slots.begin(), slots.end()), table));
    } catch (const std::invalid_argument& error) {
        Damaged(error.what());
    }
    // One definition has one encoding, or its digest would not say that two are equal.
    if (!std::ranges::equal(definition->manifest_bytes(), manifest) || !std::ranges::equal(definition->slot_bytes(), slots))
        Damaged("it is not in its canonical form");
    return *std::move(definition);
}

bool SharedDefinition::Fits(const StoreManifest& part) const {
    if (part.schema.pending) return false;
    return SerializeStoreManifest(Common(part, content_->manifest.store_id)) == content_->manifest_bytes;
}

}  // namespace chunkdb
