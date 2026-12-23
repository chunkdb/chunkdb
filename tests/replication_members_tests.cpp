#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <set>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "replication_members.hpp"

namespace {
using namespace chunkdb;
using Bytes = std::vector<std::uint8_t>;
using Kind = MembersEntry::Kind;

// The reason is part of the check, so that a case cannot pass by an accident
// elsewhere in the record.
template <class Error>
void Refused(std::string_view reason, const std::function<void()>& operation) {
    try {
        operation();
    } catch (const Error& error) {
        if (std::string_view(error.what()).find(reason) != std::string_view::npos) return;
        std::cerr << "expected '" << reason << "', got '" << error.what() << "'\n";
        std::abort();
    }
    std::cerr << "accepted, but expected '" << reason << "'\n";
    std::abort();
}

MemberIdentity Id(std::uint8_t number) {
    MemberIdentity identity{};
    identity.front() = number;
    return identity;
}

MemberRecord Voter(std::uint8_t number, std::string name) {
    MemberRecord member;
    member.identity = Id(number);
    member.voter = true;
    member.admitted = 1U;
    member.endpoint = "chunks://" + name + ".example:4242";
    member.name = std::move(name);
    return member;
}

MemberRecord Learner(std::uint8_t number, std::string name, std::uint64_t admitted) {
    auto member = Voter(number, std::move(name));
    member.voter = false;
    member.admitted = admitted;
    return member;
}

MembersEntry Entry(Kind kind, std::uint64_t index, std::vector<MemberRecord> members) {
    MembersEntry entry;
    entry.kind = kind;
    entry.users.fill(0xa1U);
    entry.catalog.fill(0xb2U);
    entry.members.index = index;
    entry.members.members = std::move(members);
    return entry;
}

GroupMembers Group(std::uint64_t index, std::vector<MemberRecord> members) {
    GroupMembers group;
    group.index = index;
    group.members = std::move(members);
    return group;
}

void Put(Bytes& out, std::uint64_t value, std::size_t width) {
    for (std::size_t i = 0U; i < width; ++i) out.push_back(i < 8U ? static_cast<std::uint8_t>(value >> (8U * i)) : std::uint8_t{0U});
}

void Put(Bytes& out, std::string_view text) { out.insert(out.end(), text.begin(), text.end()); }

// The bytes are the format, so this test builds them without the encoder.
Bytes LearnerBytes() {
    Bytes body;
    body.push_back(3U);
    Put(body, 0U, 15U);
    body.push_back(4U);
    body.push_back(0U);
    Put(body, 7U, 8U);
    body.push_back(2U);
    Put(body, 0U, 15U);
    body.push_back(1U);
    Put(body, "b");
    body.push_back(11U);
    Put(body, "chunks://b2");
    Put(body, 9U, 2U);
    Put(body, 0U, 2U);
    Put(body, 3U, 2U);
    Put(body, "eu1");
    Bytes out;
    Put(out, body.size(), 2U);
    out.insert(out.end(), body.begin(), body.end());
    return out;
}

MemberRecord LearnerRecord() {
    auto member = Learner(3U, "b", 7U);
    member.wants_vote = true;
    member.replaces = Id(2U);
    member.endpoint = "chunks://b2";
    member.extensions.push_back({9U, {'e', 'u', '1'}});
    return member;
}

void MemberBytes() {
    const auto bytes = LearnerBytes();
    const auto member = LearnerRecord();
    assert(EncodeMemberRecord(member) == bytes);
    assert(DecodeMemberRecord(bytes) == member);
    for (std::size_t size = 0U; size < bytes.size(); ++size)
        Refused<std::runtime_error>("", [&] { (void)DecodeMemberRecord(std::span(bytes).first(size)); });
    auto longer = bytes;
    longer.push_back(0U);
    Refused<std::runtime_error>("trailing bytes", [&] { (void)DecodeMemberRecord(longer); });

    // A request to join has no admission yet, whether it asks for a vote or not.
    auto joining = Learner(5U, "chunkdb-0", 0U);
    assert(DecodeMemberRecord(EncodeMemberRecord(joining)) == joining);
    joining.wants_vote = true;
    assert(DecodeMemberRecord(EncodeMemberRecord(joining)) == joining);

    const auto changed = [&](std::size_t at, std::uint8_t value) {
        auto copy = bytes;
        copy[at] = value;
        return copy;
    };
    constexpr std::size_t kState = 18U;
    const auto flags = bytes.size() - 7U;
    Refused<std::runtime_error>("unknown member state", [&] { (void)DecodeMemberRecord(changed(kState, 12U)); });
    Refused<std::runtime_error>("unknown member state", [&] { (void)DecodeMemberRecord(changed(kState + 1U, 1U)); });
    Refused<std::runtime_error>("a voter asks", [&] { (void)DecodeMemberRecord(changed(kState, 5U)); });
    Refused<std::runtime_error>("does not ask for the vote", [&] { (void)DecodeMemberRecord(changed(kState, 0U)); });
    Refused<std::runtime_error>("unknown required extension", [&] { (void)DecodeMemberRecord(changed(flags, 1U)); });
    Refused<std::runtime_error>("unknown extension flag", [&] { (void)DecodeMemberRecord(changed(flags, 2U)); });
}

void MemberFields() {
    const auto refuse = [](std::string_view reason, const std::function<void(MemberRecord&)>& change) {
        auto member = LearnerRecord();
        change(member);
        Refused<std::invalid_argument>(reason, [&] { (void)EncodeMemberRecord(member); });
    };
    refuse("zero member identity", [](auto& member) { member.identity = {}; });
    refuse("vote of another member", [](auto& member) { member.replaces = member.identity; });
    for (const auto* name : {"", "B", "a.b", "con", "-a"})
        refuse("invalid member name", [&](auto& member) { member.name = name; });
    refuse("invalid member name", [](auto& member) { member.name.assign(65U, 'a'); });
    refuse("extensions are out of order", [](auto& member) { member.extensions.push_back(member.extensions.front()); });
    refuse("an extension is too large", [](auto& member) { member.extensions.front().bytes.resize(65536U); });
    refuse("a member record is too large", [](auto& member) { member.extensions.front().bytes.resize(65535U); });
    refuse("must omit credentials", [](auto& member) { member.endpoint = "chunks://user:secret@b"; });
    refuse("chunks:// server URIs", [](auto& member) { member.endpoint = "chunk://b"; });
    refuse("chunks:// server URIs", [](auto& member) { member.endpoint = "chunks://b/table"; });
    refuse("invalid endpoint", [](auto& member) { member.endpoint = "chunks://b c"; });
    refuse("invalid endpoint", [](auto& member) { member.endpoint = std::string("chunks://") + std::string(247U, 'b'); });
    refuse("invalid endpoint", [](auto& member) { member.endpoint = "chunks://."; });
    refuse("numeric IPv6", [](auto& member) { member.endpoint = "chunks://[b:x]"; });
    for (const auto* endpoint : {"", "b:4242", "chunks://b:0", "chunks://b:70000"})
        refuse("", [&](auto& member) { member.endpoint = endpoint; });
}

DirectoryLogEntry At(std::uint64_t index, Bytes payload) { return {{1U, index}, std::move(payload)}; }

void RoundTrip(const MembersEntry& entry) {
    assert(DecodeMembersEntry(At(entry.members.index, EncodeMembersEntry(entry))) == entry);
}

void EntryBytes() {
    auto entry = Entry(Kind::kLearners, 7U, {Voter(1U, "a"), Voter(2U, "b"), LearnerRecord()});
    entry.members.members[1].endpoint = "chunks://B2.:4242";
    Bytes expected;
    Put(expected, "CKME");
    Put(expected, 2U, 2U);
    Put(expected, 4U, 2U);
    Put(expected, 1U, 2U);
    Put(expected, 1U, 2U);
    Put(expected, 64U, 4U);
    expected.insert(expected.end(), 32U, 0xa1U);
    expected.insert(expected.end(), 32U, 0xb2U);
    Bytes members;
    Put(members, 7U, 8U);
    Put(members, 3U, 2U);
    for (const auto& member : entry.members.members) {
        const auto bytes = EncodeMemberRecord(member);
        members.insert(members.end(), bytes.begin(), bytes.end());
    }
    Put(expected, 2U, 2U);
    Put(expected, 1U, 2U);
    Put(expected, members.size(), 4U);
    expected.insert(expected.end(), members.begin(), members.end());
    const auto bytes = EncodeMembersEntry(entry);
    assert(bytes == expected);
    RoundTrip(entry);

    const auto decode = [](Bytes payload) {
        return [payload = std::move(payload)] { (void)DecodeMembersEntry(At(7U, payload)); };
    };
    for (std::size_t size = 0U; size < bytes.size(); ++size)
        Refused<std::runtime_error>("", decode(Bytes(bytes.begin(), bytes.begin() + static_cast<std::ptrdiff_t>(size))));
    const auto changed = [&](std::size_t at, std::uint8_t value) {
        auto copy = bytes;
        copy[at] = value;
        return copy;
    };
    Refused<std::runtime_error>("invalid header", decode(changed(3U, 'C')));
    Refused<std::runtime_error>("invalid header", decode(changed(4U, 1U)));
    Refused<std::runtime_error>("unknown kind", decode(changed(6U, 5U)));
    Refused<std::runtime_error>("unknown kind", decode(changed(6U, 0U)));
    Refused<std::runtime_error>("too many members", decode(changed(96U, 65U)));

    // Sections of a later version.
    const auto with = [&](std::uint16_t type, std::uint16_t flags) {
        auto copy = bytes;
        Put(copy, type, 2U);
        Put(copy, flags, 2U);
        Put(copy, 3U, 4U);
        Put(copy, "new");
        return copy;
    };
    assert(DecodeMembersEntry(At(7U, with(9U, 0U))) == entry);
    Refused<std::runtime_error>("unknown required section", decode(with(9U, 1U)));
    Refused<std::runtime_error>("unknown section flag", decode(with(9U, 2U)));
    Refused<std::runtime_error>("repeated digests", decode(with(1U, 1U)));
    Refused<std::runtime_error>("repeated members", decode(with(2U, 1U)));
    Refused<std::runtime_error>("missing section", decode(Bytes(bytes.begin(), bytes.begin() + 80)));
    Refused<std::runtime_error>("missing section", decode(Bytes(bytes.begin(), bytes.begin() + 8)));
    auto large = with(9U, 0U);
    large.resize(kMaxMembersEntryBytes + 1U);
    Refused<std::runtime_error>("entry is too large", decode(large));

    // A change names its own position, a term start an earlier one.
    for (const auto index : {std::uint64_t{6U}, std::uint64_t{8U}})
        Refused<std::runtime_error>("configuration index", [&] { (void)DecodeMembersEntry(At(index, bytes)); });
    entry.kind = Kind::kTermStart;
    const auto start = EncodeMembersEntry(entry);
    assert(DecodeMembersEntry(At(900U, start)) == entry);
    Refused<std::runtime_error>("configuration index", [&] { (void)DecodeMembersEntry(At(6U, start)); });
}

void ListRules() {
    const auto refuse = [](std::string_view reason, Kind kind, std::vector<MemberRecord> members) {
        Refused<std::invalid_argument>(reason, [&] { (void)EncodeMembersEntry(Entry(kind, 7U, members)); });
    };
    // All 64 members with the longest names and endpoints fit.
    std::vector<MemberRecord> many;
    for (std::uint8_t number = 1U; number <= 64U; ++number) {
        const auto text = std::string(number < 10U ? "0" : "") + std::to_string(number);
        const auto name = std::string(62U, 'm') + text;
        auto member = number % 2U != 0U ? Voter(number, name) : Learner(number, name, 5U);
        member.endpoint = std::string("chunks://") + std::string(239U, 'h') + text + ":4242";
        assert(member.name.size() == 64U && member.endpoint.size() == 255U);
        many.push_back(std::move(member));
    }
    RoundTrip(Entry(Kind::kFinal, 7U, many));
    auto wide = many;
    for (auto& member : wide) member.extensions.push_back({1U, Bytes(700U)});
    refuse("entry is too large", Kind::kFinal, wide);
    many.push_back(Learner(65U, "one-more", 7U));
    refuse("1 to 64 members", Kind::kLearners, many);
    refuse("1 to 64 members", Kind::kFinal, {});

    const auto a = Voter(1U, "a");
    const auto b = Voter(2U, "b");
    const auto learner = Learner(3U, "c", 7U);
    refuse("no voter", Kind::kFinal, {learner});
    refuse("out of order", Kind::kFinal, {b, a});
    refuse("out of order", Kind::kFinal, {a, a});
    refuse("unknown kind", static_cast<Kind>(5U), {a});
    for (const auto admitted : {std::uint64_t{0U}, std::uint64_t{8U}})
        refuse("admitted index", Kind::kLearners, {a, Learner(3U, "c", admitted)});

    // Two names or addresses of one server.
    refuse("duplicate member name", Kind::kLearners, {a, b, [] {
        auto member = Learner(3U, "b", 7U);
        member.endpoint = "chunks://other";
        return member;
    }()});
    const auto same_address = [&](const char* first, const char* second) {
        auto one = a;
        auto two = b;
        one.endpoint = first;
        two.endpoint = second;
        refuse("duplicate endpoint", Kind::kFinal, {one, two});
    };
    same_address("chunks://host", "chunks://HOST.:4242");
    same_address("chunks://192.0.2.1", "chunks://[::ffff:192.0.2.1]:4242");
    same_address("chunks://[2001:db8::1]", "chunks://[2001:0db8:0:0:0:0:0:1]:4242");
    auto other_port = b;
    other_port.endpoint = "chunks://a.example:4243";
    RoundTrip(Entry(Kind::kFinal, 7U, {a, other_port}));

    // A replacement shares name and address with the voter whose vote it takes.
    auto next = Learner(3U, "b", 7U);
    next.wants_vote = true;
    refuse("duplicate member name", Kind::kLearners, {a, b, next});
    next.replaces = b.identity;
    RoundTrip(Entry(Kind::kLearners, 7U, {a, b, next}));
    auto moved = next;
    moved.endpoint = "chunks://elsewhere";
    RoundTrip(Entry(Kind::kLearners, 7U, {a, b, moved}));
    moved.endpoint = a.endpoint;
    refuse("duplicate endpoint", Kind::kLearners, {a, b, moved});
    auto second = next;
    second.identity = Id(4U);
    refuse("two replacements", Kind::kLearners, {a, b, next, second});
    second.replaces = next.identity;
    refuse("needs a voter of its name", Kind::kLearners, {a, b, next, second});
    next.replaces = a.identity;
    refuse("needs a voter of its name", Kind::kLearners, {a, b, next});
    next.replaces = Id(9U);
    refuse("needs a voter of its name", Kind::kLearners, {a, b, next});

    // Only a joint change has incoming voters.
    refuse("no incoming voter", Kind::kJoint, {a, b});
    auto incoming = a;
    incoming.incoming = true;
    refuse("only a joint change", Kind::kFinal, {incoming, b});
    refuse("only a joint change", Kind::kLearners, {incoming, b});
    RoundTrip(Entry(Kind::kTermStart, 7U, {incoming, b}));
    next.replaces = b.identity;
    next.incoming = true;
    auto stays = b;
    stays.incoming = true;
    refuse("stays beside its replacement", Kind::kJoint, {incoming, stays, next});
}

struct Step {
    MembersEntry entry;
    DirectoryLogPosition position;
};

// Accepts the step and returns the members after it, through the codec.
GroupMembers Accept(const Step& step, const GroupMembers& previous, DirectoryLogPosition preceding) {
    const auto decoded = DecodeMembersEntry({step.position, EncodeMembersEntry(step.entry)});
    CheckMembersTransition(decoded, step.position, previous, preceding);
    return decoded.members;
}

void RefuseStep(std::string_view reason, const Step& step, const GroupMembers& previous,
    DirectoryLogPosition preceding) {
    // Each of these records is valid by itself.
    (void)DecodeMembersEntry({step.position, EncodeMembersEntry(step.entry)});
    Refused<std::runtime_error>(reason, [&] {
        CheckMembersTransition(step.entry, step.position, previous, preceding);
    });
}

void TermStarts() {
    const auto founder = Group(1U, {Voter(1U, "a")});
    const Step first{Entry(Kind::kTermStart, 1U, founder.members), {1U, 1U}};
    assert(Accept(first, founder, {}) == founder);
    const Step later{first.entry, {4U, 20U}};
    assert(Accept(later, founder, {3U, 19U}) == founder);
    RefuseStep("repeats a term", later, founder, {4U, 19U});
    RefuseStep("repeats a term", later, founder, {5U, 19U});
    RefuseStep("changes the members", {Entry(Kind::kTermStart, 2U, founder.members), {4U, 20U}}, founder, {3U, 19U});
    RefuseStep("changes the members", {Entry(Kind::kTermStart, 1U, {Voter(1U, "a"), Voter(2U, "b")}), {4U, 20U}},
        founder, {3U, 19U});
    // A new leader inherits an open joint change.
    auto open = Group(5U, {Voter(1U, "a"), Learner(2U, "b", 4U)});
    for (auto& member : open.members) member.incoming = true;
    assert(Accept({Entry(Kind::kTermStart, 5U, open.members), {4U, 6U}}, open, {3U, 5U}) == open);
    const auto final_members = open.Final(7U);
    assert(Accept({Entry(Kind::kFinal, 7U, final_members.members), {4U, 7U}}, open, {4U, 6U}) == final_members);
}

void Learners() {
    const auto a = Voter(1U, "a");
    const auto b = Voter(2U, "b");
    const auto c = Learner(3U, "c", 4U);
    const auto group = Group(4U, {a, b, c});
    const DirectoryLogPosition preceding{2U, 8U};
    const auto step = [](std::vector<MemberRecord> members) {
        return Step{Entry(Kind::kLearners, 9U, std::move(members)), {2U, 9U}};
    };
    const auto accept = [&](std::vector<MemberRecord> members) {
        const auto expected = members;
        const auto result = Accept(step(std::move(members)), group, preceding);
        assert(result.index == 9U && result.members == expected);
    };
    const auto refuse = [&](std::string_view reason, std::vector<MemberRecord> members) {
        RefuseStep(reason, step(std::move(members)), group, preceding);
    };
    accept({a, b, c, Learner(4U, "d", 9U)});
    accept({a, b});
    // The disk of a learner was lost, so a new identity takes its name.
    accept({a, b, Learner(4U, "c", 9U)});
    auto wants = c;
    wants.wants_vote = true;
    accept({a, b, wants});
    auto replacement = Learner(4U, "b", 9U);
    replacement.wants_vote = true;
    replacement.replaces = b.identity;
    accept({a, b, c, replacement});
    // An older member accepts an optional field that it does not know.
    auto labelled = a;
    labelled.extensions.push_back({7U, {1U}});
    accept({labelled, b, c});

    refuse("changes nothing", {a, b, c});
    refuse("removes a voter", {a, c});
    refuse("no learner of this entry", {a, b, c, Voter(4U, "d")});
    refuse("no learner of this entry", {a, b, c, Learner(4U, "d", 8U)});
    auto promoted = c;
    promoted.voter = true;
    refuse("changes a voter", {a, b, promoted});
    auto demoted = b;
    demoted.voter = false;
    refuse("changes a voter", {a, demoted, c});
    for (const auto& change : std::vector<std::function<void(MemberRecord&)>>{
             [](auto& member) { member.name = "e"; }, [](auto& member) { member.endpoint = "chunks://e"; },
             [](auto& member) { member.admitted = 3U; }}) {
        auto changed = c;
        change(changed);
        refuse("identity of a member", {a, b, changed});
        changed = b;
        change(changed);
        refuse("identity of a member", {a, changed, c});
    }
    RefuseStep("begins a term", {step({a, b}).entry, {3U, 9U}}, group, preceding);
    // The position of the record, for a caller that did not decode it there.
    Refused<std::runtime_error>("configuration index", [&] {
        CheckMembersTransition(step({a, b}).entry, {2U, 10U}, group, {2U, 9U});
    });
}

void JointChanges() {
    // A group of one gives two votes in one step.
    const auto a = Voter(1U, "a");
    auto b = Learner(2U, "b", 3U);
    auto c = Learner(3U, "c", 4U);
    b.wants_vote = c.wants_vote = true;
    const auto d = Learner(4U, "d", 5U);
    const auto group = Group(5U, {a, b, c, d});
    const DirectoryLogPosition preceding{2U, 8U};
    const auto with_incoming = [](std::vector<MemberRecord> members, const std::set<std::size_t>& chosen) {
        for (const auto i : chosen) members[i].incoming = true;
        return members;
    };
    const auto joint = [](std::vector<MemberRecord> members) {
        return Step{Entry(Kind::kJoint, 9U, std::move(members)), {2U, 9U}};
    };
    const auto open = Accept(joint(with_incoming(group.members, {0U, 1U, 2U})), group, preceding);
    assert(open.joint() && !group.joint());

    auto finished = open.Final(10U);
    const auto expected = Group(10U, {a, [&] { auto m = b; m.voter = true; m.wants_vote = false; return m; }(),
        [&] { auto m = c; m.voter = true; m.wants_vote = false; return m; }(), d});
    assert(finished == expected);
    const Step last{Entry(Kind::kFinal, 10U, finished.members), {2U, 10U}};
    assert(Accept(last, open, {2U, 9U}) == expected);

    RefuseStep("keeps the voters", joint(with_incoming(group.members, {0U})), group, preceding);
    auto more = with_incoming(group.members, {0U, 1U});
    more[3].wants_vote = true;
    RefuseStep("changes more than", joint(more), group, preceding);
    more = with_incoming(group.members, {0U, 1U});
    more.pop_back();
    RefuseStep("changes more than", joint(more), group, preceding);
    more = with_incoming(group.members, {0U, 1U});
    more[1].voter = true;
    more[1].wants_vote = false;
    RefuseStep("changes more than", joint(more), group, preceding);
    RefuseStep("begins a term", {joint(with_incoming(group.members, {0U, 1U})).entry, {3U, 9U}}, group, preceding);

    // One change at a time.
    const Step again{Entry(Kind::kJoint, 10U, with_incoming(group.members, {0U, 1U})), {2U, 10U}};
    RefuseStep("in progress", again, open, {2U, 9U});
    RefuseStep("in progress", {Entry(Kind::kLearners, 10U, {a, b, c}), {2U, 10U}}, open, {2U, 9U});
    RefuseStep("does not finish", {Entry(Kind::kFinal, 10U, group.members), {2U, 10U}}, open, {2U, 9U});
    RefuseStep("does not finish", {Entry(Kind::kFinal, 9U, group.members), {2U, 9U}}, group, preceding);
    RefuseStep("begins a term", {last.entry, {3U, 10U}}, open, {2U, 9U});
    Refused<std::invalid_argument>("no joint change", [&] { (void)group.Final(9U); });

    // Any set of voters may follow, even one without a common member.
    const auto swapped = Accept(joint(with_incoming(group.members, {1U, 2U})), group, preceding).Final(10U);
    assert(swapped.Find(a.identity) == nullptr && swapped.members.size() == 3U && swapped.Find(d.identity) != nullptr);
}

void Replacement() {
    // A group of three stays at two of three until the new member has the vote.
    const auto a = Voter(1U, "a");
    const auto b = Voter(2U, "b");
    const auto c = Voter(3U, "c");
    auto next = Learner(4U, "c", 9U);
    next.wants_vote = true;
    next.replaces = c.identity;
    const auto group = Group(1U, {a, b, c});
    const auto waiting = Accept({Entry(Kind::kLearners, 9U, {a, b, c, next}), {2U, 9U}}, group, {2U, 8U});
    auto members = waiting.members;
    members[0].incoming = members[1].incoming = members[3].incoming = true;
    const auto open = Accept({Entry(Kind::kJoint, 10U, members), {2U, 10U}}, waiting, {2U, 9U});
    const auto holds = [](std::set<std::uint8_t> present) {
        return [present = std::move(present)](const MemberIdentity& identity) { return present.contains(identity.front()); };
    };
    assert(waiting.Quorum(holds({1U, 2U})) && !waiting.Quorum(holds({1U, 4U})));
    assert(open.Quorum(holds({1U, 2U})) && !open.Quorum(holds({1U, 4U})) && !open.Quorum(holds({1U, 3U})));
    assert(open.Quorum(holds({1U, 3U, 4U})));
    const auto done = Accept({Entry(Kind::kFinal, 11U, open.Final(11U).members), {2U, 11U}}, open, {2U, 10U});
    next.voter = true;
    next.wants_vote = false;
    next.replaces = {};
    assert(done == Group(11U, {a, b, next}));
    assert(done.Quorum(holds({2U, 4U})) && !done.Quorum(holds({2U, 3U})));

    // The voter leaves without its replacement, which stays as a learner.
    members = waiting.members;
    members[0].incoming = members[1].incoming = true;
    const auto left = Accept({Entry(Kind::kJoint, 10U, members), {2U, 10U}}, waiting, {2U, 9U}).Final(11U);
    assert(left.members.size() == 3U && left.members[2].replaces == MemberIdentity{} && left.members[2].wants_vote);
    RoundTrip(Entry(Kind::kFinal, 11U, left.members));
}

void Majorities() {
    const auto all = [](const MemberIdentity&) { return true; };
    assert(!GroupMembers{}.Quorum(all));
    assert(!Group(1U, {Learner(1U, "a", 1U)}).Quorum(all));
    const auto pair = Group(1U, {Voter(1U, "a"), Voter(2U, "b"), Learner(3U, "c", 1U)});
    assert(pair.Quorum(all));
    assert(!pair.Quorum([](const MemberIdentity& identity) { return identity != Id(2U); }));
    assert(Group(1U, {Voter(1U, "a")}).Quorum([](const MemberIdentity& identity) { return identity == Id(1U); }));
}
}  // namespace

int main() {
    MemberBytes();
    MemberFields();
    EntryBytes();
    ListRules();
    TermStarts();
    Learners();
    JointChanges();
    Replacement();
    Majorities();
    std::cout << "replication members tests passed\n";
    return 0;
}
