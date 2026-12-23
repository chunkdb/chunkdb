#include "fuzz_common.hpp"
#include "replication_members.hpp"
#include "replication_push.hpp"

#include <limits>
#include <span>

namespace {
// Not one of the exceptions that Rejectable accepts, so libFuzzer reports it.
void Require(bool condition, const char* detail) {
    if (!condition) throw std::logic_error(detail);
}

void MembersInput(std::span<const std::uint8_t> input) {
    using namespace chunkdb;
    std::optional<MemberRecord> member;
    fuzz::Rejectable([&] { member = DecodeMemberRecord(input); });
    if (member) Require(DecodeMemberRecord(EncodeMemberRecord(*member)) == *member, "a member changed in a round trip");

    DirectoryLogEntry entry{{1U, 1U}, fuzz::Bytes(input.begin(), input.end())};
    // The configuration index is the first field of the member section.
    constexpr std::size_t kIndexOffset = 88U;
    if (input.size() >= kIndexOffset + 8U) entry.position.index = fuzz::Le64(entry.payload, kIndexOffset);
    std::optional<MembersEntry> record;
    fuzz::Rejectable([&] { record = DecodeMembersEntry(entry); });
    if (!record) return;
    Require(DecodeMembersEntry({entry.position, EncodeMembersEntry(*record)}) == *record,
        "an election record changed in a round trip");
    if (record->kind != MembersEntry::Kind::kJoint || entry.position.index == std::numeric_limits<std::uint64_t>::max())
        return;
    // Every joint change that a member accepts can also be finished.
    const DirectoryLogPosition next{1U, entry.position.index + 1U};
    const MembersEntry last{MembersEntry::Kind::kFinal, record->users, record->catalog,
        record->members.Final(next.index)};
    const auto decoded = DecodeMembersEntry({next, EncodeMembersEntry(last)});
    CheckMembersTransition(decoded, next, record->members, entry.position);
}
}  // namespace

extern "C" int LLVMFuzzerTestOneInput(const std::uint8_t* data, std::size_t size) {
    if (size > chunkdb::fuzz::kMaxInput) return 0;
    const auto text = chunkdb::fuzz::Text(data, size);
    chunkdb::fuzz::Rejectable([&] {
        // APPLY decodes the frame, reads its epoch, then the whole push for the table.
        const auto value = chunkdb::DecodeReplicationValue(text);
        (void)chunkdb::ReadReplicationPushHeader(value);
        for (const std::uint8_t dims : {std::uint8_t{2}, std::uint8_t{3}})
            chunkdb::fuzz::Rejectable([&] { (void)chunkdb::ReadReplicationPush(value, dims, "default"); });
    });
    MembersInput({data, size});
    return 0;
}
