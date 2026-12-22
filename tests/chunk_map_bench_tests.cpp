// Unit checks for chunkdb_chunk_map_bench; these do not run timed windows.
#include <algorithm>
#include <cassert>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <stdexcept>
#include <string>
#include <vector>

#include "bench_data_dir.hpp"
#include "bench_statistics.hpp"
#include "chunk_map_bench_args.hpp"
#include "chunk_map_bench_query.hpp"

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <aclapi.h>
#else
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

namespace chunkdb::bench {
struct DataDirTestAccess {
    static void Open(const std::filesystem::path& path, int (*open_created)(int, const char*)) {
        const OwnedDataDir dir(path, false, DataDirCleanup::kTree, open_created);
    }
};
}  // namespace chunkdb::bench
#endif

namespace {

namespace cmb = chunkdb::chunk_map_bench;

namespace bench = chunkdb::bench;

void WriteFile(const std::filesystem::path& path) {
    std::ofstream out(path);
    out << "kept\n";
    assert(out.good());
}

cmb::Args Parse(std::vector<std::string> words) {
    words.insert(words.begin(), "chunkdb_chunk_map_bench");
    std::vector<const char*> argv;
    for (const auto& word : words) {
        argv.push_back(word.c_str());
    }
    return cmb::ParseArgs(static_cast<int>(argv.size()), argv.data());
}

bool Rejected(const std::vector<std::string>& words) {
    try {
        (void)Parse(words);
    } catch (const std::invalid_argument&) {
        return true;
    }
    return false;
}

void TestWorkspacesKeepParentFilesAndEachOthersData() {
    const bench::OwnedDataDir parent(bench::WorkspacePath({}, "chunkdb-bench-test"));
    WriteFile(parent.path() / "other.txt");
    const bench::OwnedDataDir first(bench::WorkspacePath(parent.path(), "chunkdb-bench"));
    WriteFile(first.path() / "chunk.wal");
    std::filesystem::path removed;
    {
        const bench::OwnedDataDir second(bench::WorkspacePath(parent.path(), "chunkdb-bench"));
        assert(second.path() != first.path());
        assert(second.path().parent_path() == parent.path());
        removed = second.path();
        WriteFile(second.path() / "chunk.wal");
    }
    assert(!std::filesystem::exists(removed));
    assert(std::filesystem::exists(first.path() / "chunk.wal"));
    assert(std::filesystem::exists(parent.path() / "other.txt"));
}

void TestAnExistingRunDirectoryIsRefused() {
    const bench::OwnedDataDir workspace(bench::WorkspacePath({}, "chunkdb-bench-test"));
    const bench::OwnedDataDir first(workspace.path() / "run-0");
    // Ownership is established in the constructor, before a store opens.
    assert(std::filesystem::is_directory(first.path()));
    for (const bool nonempty : {false, true}) {
        if (nonempty) WriteFile(first.path() / "other.txt");
        bool refused = false;
        try {
            const bench::OwnedDataDir collision(first.path());
        } catch (const std::runtime_error&) {
            refused = true;
        }
        assert(refused);
        assert(std::filesystem::is_directory(first.path()));
    }
    assert(std::filesystem::exists(first.path() / "other.txt"));
}

void TestReplacementDirectoryIsPreserved() {
    const bench::OwnedDataDir fixture(bench::WorkspacePath({}, "chunkdb-bench-test"));
    const auto parent = fixture.path() / "workspace";
    const auto replaced = parent / "run-0";
    const auto original = parent / "moved-run";
    const auto unrelated = fixture.path() / "unrelated-store";
    std::filesystem::create_directory(unrelated);
    WriteFile(unrelated / "user-data.txt");
    {
        const bench::OwnedDataDir workspace(parent, false, bench::DataDirCleanup::kEmpty);
        {
            const bench::OwnedDataDir run(replaced);
            WriteFile(run.path() / "original.txt");
            std::filesystem::rename(run.path(), original);
            std::filesystem::rename(unrelated, replaced);
        }
    }
    assert(std::filesystem::exists(replaced / "user-data.txt"));
    assert(std::filesystem::exists(original / "original.txt"));
}

#ifndef _WIN32
void TestSubstitutionBeforeOpenIsRefused() {
    const bench::OwnedDataDir parent(bench::WorkspacePath({}, "chunkdb-bench-test"));
    const bench::OwnedDataDir foreign(parent.path() / "foreign", true);
    WriteFile(foreign.path() / "user-data.txt");
    const auto path = parent.path() / "workspace";
    bool refused = false;
    try {
        bench::DataDirTestAccess::Open(path, [](int parent_fd, const char* name) {
            assert(::renameat(parent_fd, name, parent_fd, "moved") == 0);
            assert(::renameat(parent_fd, "foreign", parent_fd, name) == 0);
            return ::openat(parent_fd, name, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
        });
    } catch (const std::runtime_error& error) {
        refused = std::string_view(error.what()).find("changed ownership") != std::string_view::npos;
    }
    assert(refused);
    assert(std::filesystem::exists(path / "user-data.txt"));
    assert(std::filesystem::is_directory(parent.path() / "moved"));
}

void TestUnprotectedParentIsRefusedBeforeCreation() {
    const bench::OwnedDataDir parent(bench::WorkspacePath({}, "chunkdb-bench-test"));
    assert(::chmod(parent.path().c_str(), 0777) == 0);
    const auto path = parent.path() / "workspace";
    bool refused = false;
    try {
        const bench::OwnedDataDir workspace(path);
    } catch (const std::runtime_error& error) {
        refused = std::string_view(error.what()).find("cannot protect directory creation") != std::string_view::npos;
    }
    assert(refused && !std::filesystem::exists(path));
}
#else
void TestWindowsWorkspaceRejectsInheritedWorldGrant() {
    const bench::OwnedDataDir parent(bench::WorkspacePath({}, "chunkdb-bench-test"));
    alignas(DWORD) unsigned char everyone[SECURITY_MAX_SID_SIZE]{};
    DWORD sid_size = sizeof(everyone);
    assert(CreateWellKnownSid(WinWorldSid, nullptr, everyone, &sid_size));
    EXPLICIT_ACCESSW grant{};
    grant.grfAccessPermissions = FILE_GENERIC_WRITE | DELETE;
    grant.grfAccessMode = GRANT_ACCESS;
    grant.grfInheritance = SUB_CONTAINERS_AND_OBJECTS_INHERIT;
    grant.Trustee.TrusteeForm = TRUSTEE_IS_SID;
    grant.Trustee.TrusteeType = TRUSTEE_IS_WELL_KNOWN_GROUP;
    grant.Trustee.ptstrName = reinterpret_cast<LPWSTR>(everyone);

    PACL inherited = nullptr;
    PSECURITY_DESCRIPTOR descriptor = nullptr;
    auto path = parent.path().wstring();
    assert(GetNamedSecurityInfoW(path.data(), SE_FILE_OBJECT, DACL_SECURITY_INFORMATION,
        nullptr, nullptr, &inherited, nullptr, &descriptor) == ERROR_SUCCESS);
    PACL permissive = nullptr;
    assert(SetEntriesInAclW(1, &grant, inherited, &permissive) == ERROR_SUCCESS);
    assert(SetNamedSecurityInfoW(path.data(), SE_FILE_OBJECT, DACL_SECURITY_INFORMATION | PROTECTED_DACL_SECURITY_INFORMATION,
        nullptr, nullptr, permissive, nullptr) == ERROR_SUCCESS);
    LocalFree(permissive);
    LocalFree(descriptor);

    const auto control = parent.path() / "ordinary-child";
    assert(std::filesystem::create_directory(control));
    const bench::OwnedDataDir workspace(parent.path() / "private-child");
    const auto check_acl = [&](const std::filesystem::path& child, bool private_child) {
        PACL acl = nullptr;
        PSID owner = nullptr;
        PSECURITY_DESCRIPTOR info = nullptr;
        auto name = child.wstring();
        assert(GetNamedSecurityInfoW(name.data(), SE_FILE_OBJECT, OWNER_SECURITY_INFORMATION | DACL_SECURITY_INFORMATION,
            &owner, nullptr, &acl, nullptr, &info) == ERROR_SUCCESS);
        assert(acl != nullptr);
        bool world_grant = false;
        for (DWORD i = 0; i < acl->AceCount; ++i) {
            void* raw_ace = nullptr;
            assert(GetAce(acl, i, &raw_ace));
            const auto* ace = static_cast<const ACCESS_ALLOWED_ACE*>(raw_ace);
            if (ace->Header.AceType != ACCESS_ALLOWED_ACE_TYPE) continue;
            world_grant |= EqualSid(everyone, const_cast<DWORD*>(&ace->SidStart)) != 0;
            if (private_child) assert(EqualSid(owner, const_cast<DWORD*>(&ace->SidStart)));
        }
        if (private_child) {
            SECURITY_DESCRIPTOR_CONTROL control_flags = 0;
            DWORD revision = 0;
            assert(GetSecurityDescriptorControl(info, &control_flags, &revision));
            assert(acl->AceCount == 1 && (control_flags & SE_DACL_PROTECTED) != 0 && !world_grant);
        } else {
            assert(world_grant);
        }
        LocalFree(info);
    };
    check_acl(control, false);
    check_acl(workspace.path(), true);
}
#endif

void TestFailureRemovesOwnedDataAndKeepDataPreservesIt() {
    const bench::OwnedDataDir parent(bench::WorkspacePath({}, "chunkdb-bench-test"));
    const auto created_parent = parent.path() / "nested";
    const auto failed = bench::WorkspacePath(created_parent, "chunkdb-bench");
    try {
        const bench::OwnedDataDir workspace(failed);
        WriteFile(workspace.path() / "chunk.wal");
        throw std::runtime_error("run failed");
    } catch (const std::runtime_error&) {
    }
    assert(!std::filesystem::exists(failed));
    assert(std::filesystem::is_directory(created_parent));

    const auto kept = bench::WorkspacePath(created_parent, "chunkdb-bench");
    {
        const bench::OwnedDataDir workspace(kept, true);
        WriteFile(workspace.path() / "chunk.wal");
    }
    assert(std::filesystem::exists(kept / "chunk.wal"));
}

void TestDefaultDataDirUsesTempParent() {
    const auto args = Parse({});
    assert(args.data_dir.empty());
    const auto workspace = bench::WorkspacePath(args.data_dir, "chunkdb-bench-test");
    assert(std::filesystem::equivalent(workspace.parent_path(), std::filesystem::temp_directory_path()));
    assert(!args.help && args.runs == 15 && args.ops == 204800 && args.chunks == 16384);
}

void TestLatencyPercentilesInterpolateSmallSamples() {
    const std::vector<double> sorted{0.0, 50.0, 100.0};
    assert(bench::PercentileFromSorted(sorted, 0.0) == 0.0);
    assert(std::abs(bench::PercentileFromSorted(sorted, 99.0) - 99.0) < 1e-12);
    assert(bench::PercentileFromSorted(sorted, 100.0) == 100.0);
    assert(bench::PercentileFromSorted({}, 99.0) == 0.0);
    const std::vector<double> even{10.0, 30.0};
    assert(bench::PercentileFromSorted(even, 50.0) == 20.0);
}

void TestSizesMustBePositiveDigits() {
    const auto args = Parse({"--chunks", "256", "--ops", "2048", "--runs", "2", "--data-dir", "x", "--keep-data"});
    assert(args.chunks == 256 && args.ops == 2048 && args.runs == 2);
    assert(args.data_dir == std::filesystem::path("x") && args.keep_data);
    for (const std::string flag : {"--chunks", "--ops", "--runs"}) {
        for (const std::string value : {"-1", "-1024", "+1024", " 1024", "", "0", "1024x", "99999999999999999999999"}) {
            assert(Rejected({flag, value}));
        }
    }
    assert(Rejected({"--ops", "1000"}));
    assert(Rejected({"--chunks", "1"}));
    assert(Rejected({"--data-dir", ""}));
    assert(Rejected({"--runs"}));
    assert(Rejected({"--unknown"}));
    assert(Parse({"--help"}).help);
}

void TestLookupBreakdownIsOptIn() {
    assert(!Parse({}).lookup_breakdown);
    assert(Parse({"--lookup-breakdown", "--runs", "2"}).lookup_breakdown);
    assert(Rejected({"--lookup-breakdown", "1"}));
}

void TestQueryHashRequiresBreakdown() {
    assert(!Parse({"--lookup-breakdown"}).lookup_query_hash);
    assert(Parse({"--lookup-query-hash", "--lookup-breakdown"}).lookup_query_hash);
    assert(Rejected({"--lookup-query-hash"}));
    assert(Rejected({"--lookup-breakdown", "--lookup-query-hash", "1"}));
}

void TestQueryHasherUsesSuppliedCode() {
    struct CountingHasher {
        std::size_t* calls = nullptr;

        std::size_t operator()(int key) const noexcept {
            ++*calls;
            return static_cast<std::size_t>(key);
        }
    };

    std::size_t calls = 0;
    const cmb::QueryHasher<CountingHasher> hasher{CountingHasher{&calls}};
    const int key = 7;
    const volatile std::size_t supplied_code = 99;
    assert(hasher(cmb::HashQuery<int, false>{key, &supplied_code}) == 7U);
    assert(calls == 1U);
    assert(hasher(cmb::HashQuery<int, true>{key, &supplied_code}) == 99U);
    assert(calls == 1U);
}

void TestQueryGapSavingsArePaired() {
    cmb::QueryTimingSamples samples;
    samples.RecordGap(20.0, 0.0);
    samples.RecordGap(30.0, 29.0);
    samples.RecordGap(50.0, 31.0);
    const auto median = [](std::vector<double> values) {
        std::sort(values.begin(), values.end());
        return bench::PercentileFromSorted(values, 50.0);
    };
    assert(median(samples.live) - median(samples.precomputed) == 1.0);
    assert(median(samples.paired_savings) == 19.0);
    assert(*std::min_element(samples.paired_savings.begin(), samples.paired_savings.end()) == 1.0);
    assert(*std::max_element(samples.paired_savings.begin(), samples.paired_savings.end()) == 20.0);
}

void TestReplicaHashSeedRequiresBreakdown() {
    assert(!Parse({"--lookup-breakdown"}).replica_hash_seed.has_value());
    assert(Parse({"--replica-hash-seed", "0", "--lookup-breakdown"}).replica_hash_seed == 0U);
    assert(Parse({"--lookup-breakdown", "--replica-hash-seed", "18446744073709551615"}).replica_hash_seed == UINT64_MAX);
    assert(Rejected({"--replica-hash-seed", "0"}));
    for (const std::string seed : {"-1", "1x", "18446744073709551616"}) {
        assert(Rejected({"--lookup-breakdown", "--replica-hash-seed", seed}));
    }
    assert(Rejected({"--lookup-breakdown", "--replica-hash-seed"}));
}

void TestLookupSeedSweep() {
    assert(Parse({}).lookup_seeds.empty());
    const auto parsed = Parse({"--lookup-seed", "18446744073709551615", "--lookup-seed", "0"});
    assert((parsed.lookup_seeds == std::vector<std::uint64_t>{UINT64_MAX, 0}));
    assert(Rejected({"--lookup-seed"}));
    assert(Rejected({"--lookup-seed", "-1"}));
    assert(Rejected({"--lookup-seed", "18446744073709551616"}));
    assert(Rejected({"--lookup-seed", "1", "--lookup-seed", "1"}));
    assert(Rejected({"--lookup-seed", "1", "--lookup-breakdown"}));
}

void TestMixed3DIsOptIn() {
    assert(!Parse({}).mixed_3d);
    assert(Parse({"--mixed-3d"}).mixed_3d);
    assert(Rejected({"--mixed-3d", "--lookup-breakdown"}));
    assert(Rejected({"--lookup-seed", "0", "--mixed-3d"}));
}

}  // namespace

int main() {
    TestWorkspacesKeepParentFilesAndEachOthersData();
    TestAnExistingRunDirectoryIsRefused();
    TestReplacementDirectoryIsPreserved();
#ifdef _WIN32
    TestWindowsWorkspaceRejectsInheritedWorldGrant();
#else
    TestSubstitutionBeforeOpenIsRefused();
    TestUnprotectedParentIsRefusedBeforeCreation();
#endif
    TestFailureRemovesOwnedDataAndKeepDataPreservesIt();
    TestDefaultDataDirUsesTempParent();
    TestLatencyPercentilesInterpolateSmallSamples();
    TestSizesMustBePositiveDigits();
    TestLookupBreakdownIsOptIn();
    TestQueryHashRequiresBreakdown();
    TestQueryHasherUsesSuppliedCode();
    TestQueryGapSavingsArePaired();
    TestReplicaHashSeedRequiresBreakdown();
    TestLookupSeedSweep();
    TestMixed3DIsOptIn();
    return 0;
}
