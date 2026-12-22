#include "fuzz_common.hpp"
#include "backup.hpp"
#include "catalog_revision.hpp"
#include "feature_activation_records.hpp"
#include "feed_slot_records.hpp"
#include "migrations_records.hpp"
#include "secondary_index.hpp"
#include "store_manifest.hpp"
#include "txn_intent_format.hpp"
#include "users.hpp"

#include <sstream>
#include <string>

namespace {
void Parse(const chunkdb::fuzz::Bytes& bytes) {
#if CHUNKDB_FUZZ_METADATA == 1
    chunkdb::fuzz::Rejectable([&] { (void)chunkdb::ParseStoreManifest(bytes); });
    chunkdb::fuzz::Rejectable([&] { (void)chunkdb::ParseDataDirManifest(bytes); });
    chunkdb::fuzz::Rejectable([&] { (void)chunkdb::DecodeCatalogRevision(bytes); });
#elif CHUNKDB_FUZZ_METADATA == 2
    chunkdb::fuzz::Rejectable([&] { (void)chunkdb::ParseFeedSlotRecords(bytes, chunkdb::fuzz::kId); });
#elif CHUNKDB_FUZZ_METADATA == 3
    chunkdb::fuzz::Rejectable([&] { (void)chunkdb::DecodeMigrationRecords(bytes, chunkdb::fuzz::kId); });
    chunkdb::fuzz::Rejectable([&] { (void)chunkdb::DecodeMigrationJournal(bytes); });
    chunkdb::fuzz::Rejectable([&] { (void)chunkdb::DecodeFeatureActivationJournal(bytes); });
#elif CHUNKDB_FUZZ_METADATA == 4
    chunkdb::fuzz::Rejectable([&] { (void)chunkdb::ParseBackupRecord(bytes); });
#elif CHUNKDB_FUZZ_METADATA == 5
    // Startup validates the image without building the registry; a login decodes it.
    chunkdb::fuzz::Rejectable([&] { chunkdb::ValidateUsersImage(bytes); });
    chunkdb::fuzz::Rejectable([&] { (void)chunkdb::DecodeUsers(bytes); });
#elif CHUNKDB_FUZZ_METADATA == 6
    chunkdb::fuzz::Rejectable([&] { (void)chunkdb::ParseIndexManifest(bytes); });
#elif CHUNKDB_FUZZ_METADATA == 7
    // Recovery parses the record; the rollback preflight checks it from a stream.
    const std::string text(bytes.begin(), bytes.end());
    for (const std::uint8_t dims : {std::uint8_t{2}, std::uint8_t{3}}) {
        chunkdb::fuzz::Rejectable([&] { (void)chunkdb::ParseCheckedTxnIntent(bytes, dims, chunkdb::fuzz::kId); });
        chunkdb::fuzz::Rejectable([&] {
            std::istringstream input(text, std::ios::binary);
            chunkdb::ValidateCheckedTxnIntentStream(input, text.size(), dims, chunkdb::fuzz::kId);
        });
    }
#endif
}
}
extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size > chunkdb::fuzz::kMaxInput) return 0;
    chunkdb::fuzz::Bytes bytes(data, data + size);
    Parse(bytes); // Corrupt checksum paths matter too.
    chunkdb::fuzz::RepairTrailingCrc(bytes);
    Parse(bytes); // Reach structures beyond the format's checksum barrier.
    return 0;
}
