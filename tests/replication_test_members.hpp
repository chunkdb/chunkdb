#pragma once

// The members of the groups that tests create from a bootstrap file.

#include <cassert>
#include <cstdint>
#include <string_view>

#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_members.hpp"

namespace chunkdb::replication_test {

inline constexpr std::string_view kTestGroup = "a0123456789abcdef0123456789abcde";
inline constexpr StoreId kTestGroupId{0xa0U, 0x12U, 0x34U, 0x56U, 0x78U, 0x9aU, 0xbcU, 0xdeU,
    0xf0U, 0x12U, 0x34U, 0x56U, 0x78U, 0x9aU, 0xbcU, 0xdeU};

inline MemberIdentity Id(std::string_view name) { return BootstrapIdentity(kTestGroupId, name); }

// Members as a mask: 1 for "a", 2 for "b", 4 for "c" and so on.
template <class Selects>
std::uint64_t MaskOf(const GroupMembers& group, const Selects& selects) {
    std::uint64_t mask = 0U;
    for (const auto& member : group.members) {
        assert(member.name.size() == 1U && member.name.front() >= 'a' && member.name.front() <= 'z');
        if (selects(member)) mask |= std::uint64_t{1U} << static_cast<unsigned>(member.name.front() - 'a');
    }
    return mask;
}
inline std::uint64_t Voters(const GroupMembers& group) {
    return MaskOf(group, [](const MemberRecord& member) { return member.voter; });
}
inline std::uint64_t Incoming(const GroupMembers& group) {
    return MaskOf(group, [](const MemberRecord& member) { return member.incoming; });
}
inline std::uint64_t Everyone(const GroupMembers& group) {
    return MaskOf(group, [](const MemberRecord&) { return true; });
}

}  // namespace chunkdb::replication_test
