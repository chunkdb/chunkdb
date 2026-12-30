#pragma once

#include <array>
#include <cstdint>
#include <filesystem>
#include <optional>
#include <stop_token>
#include <string>
#include <string_view>

#include "chunkdb/chunk_store.hpp"
#include "crypto.hpp"

namespace chunkdb {

inline constexpr std::string_view kTableSwapPendingFileName = "chunkdb.swap.pending";
inline constexpr char kFenceSwapPending[] = "a swap could not finish; RECOVER TABLE or a restart finishes it";

[[nodiscard]] bool TableSwapPending(const std::filesystem::path& root);
void RequireNoPendingTableSwap(const std::filesystem::path& root);
// Read before checking for a guard and again after admitting all tables.
[[nodiscard]] std::optional<StoreId> ReadTablePublicationGeneration(const std::filesystem::path& root);

struct PromotionInventorySeal {
    std::uint64_t size = 0;
    crypto::Sha256Digest digest{};
    std::uint64_t manifest_size = 0;
    crypto::Sha256Digest manifest_digest{};
};

struct PendingPromotion {
    std::filesystem::path successor{};
    std::filesystem::path inventory{};
    PromotionInventorySeal seal{};

    void VerifyInventory() const;
};

// Promotion uses a private successor under .chunkdb.staging and the same
// directory guard as SWAP. The staging leaf is derived from staging_id.
[[nodiscard]] std::string PromotionStageName(std::string_view name, const StoreId& staging_id);
[[nodiscard]] PromotionInventorySeal WritePromotionInventory(const std::filesystem::path& successor,
    const std::filesystem::path& inventory, std::stop_token cancelled);
void PublishTablePromotion(const std::filesystem::path& root, const std::string& name,
    const StoreId& old_epoch, const StoreId& new_epoch, const StoreId& staging_id,
    const PromotionInventorySeal& seal, bool& recovery_required);

// Exchanges two tables without an atomic exchange: on Windows, and on a member
// of a replication group whose file system has none.
// The caller holds the exclusive writer lock and catalog table operations.
// If this throws with recovery_required set, neither name may be reopened
// until recovery finishes the decision or makes its removal durable.
void SwapTableDirectoriesGuarded(const std::filesystem::path& root,
    const std::array<std::string, 2U>& names, const std::array<StoreId, 2U>& ids, bool& recovery_required);

// Startup runs under the exclusive writer lock. RECOVER TABLE runs under
// catalog table operations, and finishes only a swap that names its table.
void RecoverPendingTableSwap(const std::filesystem::path& root);
void RecoverFencedTableSwap(const std::filesystem::path& root, std::string_view name);
// Fills parked_table with the checked parked swap entry's leaf name, when
// present. For promotion, exposes the successor and its guard-bound inventory.
[[nodiscard]] bool ValidatePendingTableSwap(const std::filesystem::path& root, std::string* parked_table = nullptr,
    PendingPromotion* promotion = nullptr);

}  // namespace chunkdb
