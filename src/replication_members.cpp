#include "replication_members.hpp"

#include <algorithm>
#include <array>
#include <map>
#include <set>
#include <stdexcept>
#include <string_view>
#include <utility>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#else
#include <arpa/inet.h>
#endif

#include "chunk_store_internal.hpp"
#include "chunkdb/table_catalog.hpp"
#include "chunkdb/uri.hpp"

namespace chunkdb {
namespace {

using Bytes = std::vector<std::uint8_t>;
using Kind = MembersEntry::Kind;
using Endpoint = std::pair<std::string, std::uint16_t>;

constexpr std::array<std::uint8_t, 4> kMagic{'C', 'K', 'M', 'E'};
constexpr std::uint16_t kVersion = 2U;
constexpr std::uint16_t kRequired = 1U;
constexpr std::size_t kMaxTextBytes = 255U;
constexpr std::size_t kMaxLength16 = 65535U;
constexpr std::uint8_t kVoter = 1U;
constexpr std::uint8_t kIncoming = 2U;
constexpr std::uint8_t kWantsVote = 4U;

enum class Section : std::uint16_t { kDigests = 1U, kMembers = 2U };

[[noreturn]] void Refuse(const char* detail) {
    throw std::invalid_argument(std::string("group members: ") + detail);
}

[[noreturn]] void Damaged(const char* detail) {
    throw std::runtime_error(std::string("group members record: ") + detail);
}

// The address in the form in which two endpoints are compared.
Endpoint CheckEndpoint(const std::string& endpoint) {
    if (endpoint.size() > kMaxTextBytes ||
            !std::ranges::all_of(endpoint, [](char c) { return c > ' ' && c <= '~'; }))
        Refuse("invalid endpoint");
    // Check before parsing so a rejected URI cannot expose credentials.
    if (endpoint.find('@') != std::string::npos) Refuse("endpoints must omit credentials");
    const auto uri = ParseConnectionUri(endpoint);
    if (!uri.secure || uri.path != "/") Refuse("endpoints must be chunks:// server URIs");
    auto host = uri.host;
    in_addr ipv4{};
    in6_addr ipv6{};
    if (inet_pton(AF_INET, host.c_str(), &ipv4) == 1) {
        host.assign(reinterpret_cast<const char*>(&ipv4), sizeof(ipv4));
        host.insert(host.begin(), '4');
    } else if (inet_pton(AF_INET6, host.c_str(), &ipv6) == 1) {
        const auto* bytes = reinterpret_cast<const char*>(&ipv6);
        // An IPv4-mapped address reaches the same server as the IPv4 one.
        const bool mapped = IN6_IS_ADDR_V4MAPPED(&ipv6);
        host.assign(mapped ? bytes + 12U : bytes, mapped ? sizeof(ipv4) : sizeof(ipv6));
        host.insert(host.begin(), mapped ? '4' : '6');
    } else {
        if (host.find(':') != std::string::npos) Refuse("invalid numeric IPv6 endpoint");
        for (auto& c : host) if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
        if (host.ends_with('.')) host.pop_back();
        if (host.empty()) Refuse("invalid endpoint");
        host.insert(host.begin(), 'd');
    }
    return {std::move(host), uri.port};
}

// What a record must satisfy by itself.
Endpoint CheckMember(const MemberRecord& member) {
    if (member.identity == MemberIdentity{}) Refuse("zero member identity");
    if (member.voter && member.wants_vote) Refuse("a voter asks for a vote");
    if (member.replaces != MemberIdentity{} && (!member.wants_vote || member.replaces == member.identity))
        Refuse("a replacement does not ask for the vote of another member");
    if (!IsValidTableName(member.name)) Refuse("invalid member name");
    for (std::size_t i = 0U; i < member.extensions.size(); ++i) {
        const auto& extension = member.extensions[i];
        if (i != 0U && member.extensions[i - 1U].type >= extension.type) Refuse("extensions are out of order");
        if (extension.bytes.size() > kMaxLength16) Refuse("an extension is too large");
    }
    return CheckEndpoint(member.endpoint);
}

bool Replaces(const MemberRecord& first, const MemberRecord& second) {
    return first.replaces == second.identity || second.replaces == first.identity;
}

void Check(const GroupMembers& group) {
    const auto& members = group.members;
    if (members.empty() || members.size() > kMaxGroupMembers) Refuse("expected 1 to 64 members");
    if (std::ranges::none_of(members, &MemberRecord::voter)) Refuse("the group has no voter");
    std::map<std::string_view, const MemberRecord*> names;
    std::map<Endpoint, const MemberRecord*> endpoints;
    std::set<MemberIdentity> replaced;
    for (std::size_t i = 0U; i < members.size(); ++i) {
        const auto& member = members[i];
        const auto endpoint = CheckMember(member);
        if (i != 0U && !(members[i - 1U].identity < member.identity)) Refuse("members are out of order");
        if (member.admitted == 0U || member.admitted > group.index) Refuse("admitted index is out of range");
        if (member.replaces != MemberIdentity{}) {
            const auto* target = group.Find(member.replaces);
            if (target == nullptr || !target->voter || target->name != member.name)
                Refuse("a replacement needs a voter of its name");
            if (!replaced.insert(member.replaces).second) Refuse("a voter has two replacements");
            if (member.incoming && target->incoming) Refuse("a voter stays beside its replacement");
        }
        const auto name = names.emplace(member.name, &member);
        if (!name.second && !Replaces(*name.first->second, member)) Refuse("duplicate member name");
        const auto address = endpoints.emplace(endpoint, &member);
        if (!address.second && !Replaces(*address.first->second, member)) Refuse("duplicate endpoint");
    }
}

void Check(const MembersEntry& entry) {
    Check(entry.members);
    switch (entry.kind) {
        case Kind::kTermStart:
            return;
        case Kind::kJoint:
            if (!entry.members.joint()) Refuse("a joint record has no incoming voter");
            return;
        case Kind::kFinal:
        case Kind::kLearners:
            if (entry.members.joint()) Refuse("only a joint change has incoming voters");
            return;
    }
    Refuse("unknown kind");
}

void CheckIndex(const MembersEntry& entry, std::uint64_t at) {
    // A term start repeats the members, every other kind changes them.
    if (entry.kind == Kind::kTermStart ? entry.members.index > at : entry.members.index != at)
        Damaged("configuration index does not match the log");
}

void PutLength(Bytes& out, std::size_t at, std::size_t width, std::size_t length) {
    for (std::size_t i = 0U; i < width; ++i) out[at + i] = static_cast<std::uint8_t>(length >> (8U * i));
}

void PutText(Bytes& out, std::string_view text) {
    out.push_back(static_cast<std::uint8_t>(text.size()));
    out.insert(out.end(), text.begin(), text.end());
}

// The caller has checked the member.
void PutMember(Bytes& out, const MemberRecord& member) {
    const auto at = out.size();
    WriteLe16(out, 0U);
    out.insert(out.end(), member.identity.begin(), member.identity.end());
    out.push_back(static_cast<std::uint8_t>((member.voter ? kVoter : 0U) | (member.incoming ? kIncoming : 0U) |
        (member.wants_vote ? kWantsVote : 0U)));
    out.push_back(0U);
    WriteLe64(out, member.admitted);
    out.insert(out.end(), member.replaces.begin(), member.replaces.end());
    PutText(out, member.name);
    PutText(out, member.endpoint);
    for (const auto& extension : member.extensions) {
        WriteLe16(out, extension.type);
        WriteLe16(out, 0U);
        WriteLe16(out, static_cast<std::uint16_t>(extension.bytes.size()));
        out.insert(out.end(), extension.bytes.begin(), extension.bytes.end());
    }
    const auto length = out.size() - at - 2U;
    if (length > kMaxLength16) Refuse("a member record is too large");
    PutLength(out, at, 2U, length);
}

template <class Fill>
void AddSection(Bytes& out, Section type, const Fill& fill) {
    WriteLe16(out, static_cast<std::uint16_t>(type));
    WriteLe16(out, kRequired);
    const auto at = out.size();
    WriteLe32(out, 0U);
    fill();
    const auto length = out.size() - at - 4U;
    if (length > kMaxMembersEntryBytes) Refuse("entry is too large");
    PutLength(out, at, 4U, length);
}

class Reader {
  public:
    explicit Reader(std::span<const std::uint8_t> bytes) : bytes_(bytes) {}
    [[nodiscard]] std::size_t left() const noexcept { return bytes_.size(); }
    [[nodiscard]] std::span<const std::uint8_t> Take(std::size_t count) {
        if (count > bytes_.size()) Damaged("truncated");
        const auto result = bytes_.first(count);
        bytes_ = bytes_.subspan(count);
        return result;
    }
    [[nodiscard]] std::uint64_t Integer(std::size_t width) {
        const auto raw = Take(width);
        std::uint64_t value = 0U;
        for (std::size_t i = 0U; i < width; ++i) value |= static_cast<std::uint64_t>(raw[i]) << (8U * i);
        return value;
    }
    [[nodiscard]] std::uint8_t U8() { return Take(1U).front(); }
    [[nodiscard]] std::uint16_t U16() { return static_cast<std::uint16_t>(Integer(2U)); }
    [[nodiscard]] std::size_t U32() { return static_cast<std::size_t>(Integer(4U)); }
    [[nodiscard]] std::uint64_t U64() { return Integer(8U); }
    [[nodiscard]] std::string Text() {
        const auto raw = Take(U8());
        return {raw.begin(), raw.end()};
    }
    template <std::size_t Size>
    void Copy(std::array<std::uint8_t, Size>& value) {
        std::ranges::copy(Take(Size), value.begin());
    }
    void End() const {
        if (!bytes_.empty()) Damaged("trailing bytes");
    }

  private:
    std::span<const std::uint8_t> bytes_;
};

// The caller still has to check the member.
MemberRecord TakeMember(Reader& input) {
    Reader body(input.Take(input.U16()));
    MemberRecord member;
    body.Copy(member.identity);
    const auto state = body.U8();
    if ((state & ~(kVoter | kIncoming | kWantsVote)) != 0 || body.U8() != 0U) Damaged("unknown member state");
    member.voter = (state & kVoter) != 0U;
    member.incoming = (state & kIncoming) != 0U;
    member.wants_vote = (state & kWantsVote) != 0U;
    member.admitted = body.U64();
    body.Copy(member.replaces);
    member.name = body.Text();
    member.endpoint = body.Text();
    while (body.left() != 0U) {
        MemberExtension extension;
        extension.type = body.U16();
        const auto flags = body.U16();
        if (flags > kRequired) Damaged("unknown extension flag");
        if (flags == kRequired) Damaged("unknown required extension");
        const auto bytes = body.Take(body.U16());
        extension.bytes.assign(bytes.begin(), bytes.end());
        member.extensions.push_back(std::move(extension));
    }
    return member;
}

}  // namespace

const MemberRecord* GroupMembers::Find(const MemberIdentity& identity) const noexcept {
    for (const auto& member : members)
        if (member.identity == identity) return &member;
    return nullptr;
}

bool GroupMembers::joint() const noexcept {
    return std::ranges::any_of(members, &MemberRecord::incoming);
}

GroupMembers GroupMembers::Final(std::uint64_t at) const {
    if (!joint()) Refuse("no joint change to finish");
    GroupMembers result{.index = at, .members = members};
    std::erase_if(result.members, [](const MemberRecord& member) { return member.voter && !member.incoming; });
    for (auto& member : result.members) {
        if (member.incoming) {
            member.voter = true;
            member.incoming = member.wants_vote = false;
            member.replaces = {};
        }
    }
    // A learner may have waited for the vote of a member that is gone now.
    for (auto& member : result.members)
        if (result.Find(member.replaces) == nullptr) member.replaces = {};
    return result;
}

std::string EndpointKey(const std::string& endpoint) {
    const auto [host, port] = CheckEndpoint(endpoint);
    return host + ':' + std::to_string(port);
}

void CheckGroupMembers(const GroupMembers& group) { Check(group); }

Bytes EncodeMemberRecord(const MemberRecord& member) {
    (void)CheckMember(member);
    Bytes out;
    PutMember(out, member);
    return out;
}

MemberRecord DecodeMemberRecord(std::span<const std::uint8_t> bytes) {
    Reader input(bytes);
    auto member = TakeMember(input);
    input.End();
    try {
        (void)CheckMember(member);
    } catch (const std::invalid_argument& error) {
        Damaged(error.what());
    }
    return member;
}

Bytes EncodeMembersEntry(const MembersEntry& entry) {
    Check(entry);
    Bytes out(kMagic.begin(), kMagic.end());
    WriteLe16(out, kVersion);
    WriteLe16(out, static_cast<std::uint16_t>(entry.kind));
    AddSection(out, Section::kDigests, [&] {
        out.insert(out.end(), entry.users.begin(), entry.users.end());
        out.insert(out.end(), entry.catalog.begin(), entry.catalog.end());
    });
    AddSection(out, Section::kMembers, [&] {
        WriteLe64(out, entry.members.index);
        WriteLe16(out, static_cast<std::uint16_t>(entry.members.members.size()));
        for (const auto& member : entry.members.members) PutMember(out, member);
    });
    if (out.size() > kMaxMembersEntryBytes) Refuse("entry is too large");
    return out;
}

MembersEntry DecodeMembersEntry(const DirectoryLogEntry& entry) {
    if (entry.payload.size() > kMaxMembersEntryBytes) Damaged("entry is too large");
    Reader input(entry.payload);
    if (!std::ranges::equal(input.Take(kMagic.size()), kMagic) || input.U16() != kVersion) Damaged("invalid header");
    MembersEntry result;
    result.kind = static_cast<Kind>(input.U16());
    bool digests = false;
    bool members = false;
    while (input.left() != 0U) {
        const auto type = input.U16();
        const auto flags = input.U16();
        Reader body(input.Take(input.U32()));
        if (flags > kRequired) Damaged("unknown section flag");
        switch (static_cast<Section>(type)) {
            case Section::kDigests:
                if (std::exchange(digests, true)) Damaged("repeated digests");
                body.Copy(result.users);
                body.Copy(result.catalog);
                body.End();
                break;
            case Section::kMembers: {
                if (std::exchange(members, true)) Damaged("repeated members");
                result.members.index = body.U64();
                const auto count = body.U16();
                if (count > kMaxGroupMembers) Damaged("too many members");
                result.members.members.reserve(count);
                for (std::size_t i = 0U; i < count; ++i) result.members.members.push_back(TakeMember(body));
                body.End();
                break;
            }
            default:
                // A newer writer marks what an older member may ignore.
                if (flags == kRequired) Damaged("unknown required section");
                break;
        }
    }
    if (!digests || !members) Damaged("missing section");
    try {
        Check(result);
    } catch (const std::invalid_argument& error) {
        Damaged(error.what());
    }
    CheckIndex(result, entry.position.index);
    return result;
}

void CheckMembersTransition(const MembersEntry& entry, DirectoryLogPosition position, const GroupMembers& previous,
    DirectoryLogPosition preceding) {
    const auto& next = entry.members;
    CheckIndex(entry, position.index);
    if (entry.kind == Kind::kTermStart) {
        if (position.term <= preceding.term) Damaged("a term start repeats a term");
        if (next != previous) Damaged("a term start changes the members");
        return;
    }
    if (position.term != preceding.term) Damaged("a change of members begins a term");
    if (entry.kind == Kind::kFinal) {
        if (!previous.joint() || next != previous.Final(position.index))
            Damaged("a final record does not finish the joint change");
        return;
    }
    if (previous.joint()) Damaged("another change of voters is in progress");
    if (entry.kind == Kind::kJoint) {
        auto before = next;
        before.index = previous.index;
        for (auto& member : before.members) member.incoming = false;
        if (before != previous) Damaged("a joint record changes more than the incoming voters");
        if (std::ranges::all_of(next.members, [](const auto& member) { return member.voter == member.incoming; }))
            Damaged("a joint record keeps the voters");
        return;
    }
    // Learners have no part in any majority, so one record may add, remove and
    // mark several of them. What identifies a member never changes.
    if (next.members == previous.members) Damaged("a learner record changes nothing");
    for (const auto& member : previous.members)
        if (member.voter && next.Find(member.identity) == nullptr) Damaged("a learner record removes a voter");
    for (const auto& member : next.members) {
        const auto* before = previous.Find(member.identity);
        if (before == nullptr) {
            if (member.voter || member.admitted != position.index) Damaged("a new member is no learner of this entry");
        } else if (before->voter != member.voter || before->admitted != member.admitted ||
                before->name != member.name || before->endpoint != member.endpoint) {
            Damaged("a learner record changes a voter or the identity of a member");
        }
    }
}

}  // namespace chunkdb
