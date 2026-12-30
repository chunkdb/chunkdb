// What `chunkdb-healthcheck started` reads: the phase file of a server, when a member
// of a group has caught up, and that a refused directory gets no phase.

#include <algorithm>
#include <cassert>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#ifdef __linux__
#include <unistd.h>
#endif

#include "checkpoint.hpp"
#include "chunk_store_internal.hpp"
#include "chunkdb/logging.hpp"
#include "chunkdb/table_catalog.hpp"
#include "process_lock.hpp"
#include "replication_cluster.hpp"
#include "replication_election.hpp"
#include "replication_group.hpp"
#include "replication_startup.hpp"
#include "replication_writes.hpp"
#include "scram.hpp"
#include "server_phase.hpp"
#include "store_manifest.hpp"
#include "test_utils.hpp"

namespace {
using namespace chunkdb;
using namespace chunkdb::replication_test;
using namespace std::chrono_literals;

std::string Text(const std::filesystem::path& path) {
    const auto bytes = LoadFile(path);
    return {bytes.begin(), bytes.end()};
}

void TheFileNamesPhaseAndProcess() {
    const test::ScopedTempDir temp{"chunkdb-phase"};
    const auto lock = temp.path() / kProcessLockDirName;
    std::filesystem::create_directory(lock);
    const auto path = lock / kServerPhaseFileName;
    // An earlier process left its file, and half of another one.
    std::ofstream(path, std::ios::binary) << "version=1\nphase=serving\nstarted=1\npid=1\n";
    const auto half = path.string() + ".tmp.1.2.3.4";
    std::ofstream(half) << "version";

    ServerPhaseFile file(temp.path());
    ExpectPart(Text(path), "started=1\n");
    assert(file.Set(ServerPhase::kWaiting));
    assert(Text(path).starts_with("version=1\nphase=waiting\nstarted=0\n"));
    assert(!std::filesystem::exists(half));
#ifdef __linux__
    std::string boot;
    std::ifstream("/proc/sys/kernel/random/boot_id") >> boot;
    ExpectPart(Text(path), "\npid=" + std::to_string(::getpid()) + "\nstart_ticks=");
    ExpectPart(Text(path), "\nboot_id=" + boot + "\n");
#endif
    assert(file.Set(ServerPhase::kServing) && Text(path).starts_with("version=1\nphase=serving\nstarted=0\n"));
    assert(file.Set(ServerPhase::kServing, true) && Text(path).starts_with("version=1\nphase=serving\nstarted=1\n"));
    // Nothing new, so nothing is written. Only what this process wrote is removed.
    std::filesystem::remove(path);
    assert(file.Set(ServerPhase::kServing, true) && !std::filesystem::exists(path));
    std::ofstream(path, std::ios::binary) << "version=1\n";
    ServerPhaseFile next(temp.path());
    next.Discard();
    assert(std::filesystem::exists(path) && next.Set(ServerPhase::kWaiting));
    next.Discard();
    assert(!std::filesystem::exists(path) && next.Set(ServerPhase::kWaiting) && std::filesystem::exists(path));
}

void AFailedWriteIsTriedAgain() {
    const test::ScopedTempDir temp{"chunkdb-phase"};
    const auto path = temp.path() / kProcessLockDirName / kServerPhaseFileName;
    // No file can take the place of a directory with something in it.
    std::filesystem::create_directories(path / "x");
    std::size_t errors = 0U;
    SetLogSinkForTests([&](const std::string& line) {
        if (line.find("phase file cannot be written") != std::string::npos) ++errors;
    });
    ServerPhaseFile file(temp.path());
    for (unsigned int i = 0U; i < 3U; ++i) {
        assert(!file.Set(ServerPhase::kServing, true));
        // Until then a call only repeats the answer. After it each one tries.
        std::this_thread::sleep_until(std::chrono::steady_clock::now() + 1s);
    }
    assert(errors == 1U);
    std::filesystem::remove_all(path);
    while (!file.Set(ServerPhase::kServing, true)) std::this_thread::yield();
    ExpectPart(Text(path), "phase=serving\nstarted=1\n");
    ResetLogSinkForTests();
    assert(errors == 1U);
}

// The phase of a conversion begins under the writer lock, and only where nothing can
// refuse the directory any more.
void AConversionStartsWithAnAcceptedDirectory() {
    const test::ScopedTempDir temp{"chunkdb-phase"};
    const auto root = temp.path() / "data";
    CatalogConfig config;
    config.data_dir = root;
    { Session session(std::make_shared<TableCatalog>(config)); Expect(session.Run("CREATE TABLE t (n u16) CHUNK 4 x 4"), "+OK\r\n"); }
    std::size_t calls = 0U;
    const auto converting = [&] {
        ++calls;
        assert(Throws([&] { const ProcessLock other(root); }));
    };
    ReplicationStartupRequest request;
    request.member = "a";
    request.endpoint = "chunks://a.example:4242/";
    request.create = true;
    const FirstAdministrator administrator{"admin",
        scram::MakeVerifier("secret", crypto::RandomBytes(16U), scram::kMinIterations)};
    // A table of a newer program.
    const auto path = StoreManifestPath(root / "tables" / "t");
    const auto good = LoadFile(path);
    auto manifest = ParseStoreManifest(good);
    manifest.features.incompat |= 1U << 30U;
    AtomicWrite(path, SerializeStoreManifest(manifest), false, false);
    assert(Throws([&] { CreateReplicationGroup(config, administrator, request, converting); }) && calls == 0U);
    AtomicWrite(path, good, false, false);
    CreateReplicationGroup(config, administrator, request, converting);
    assert(calls == 1U);
    // A member has nothing to convert.
    CreateReplicationGroup(config, administrator, request, converting);
    assert(calls == 1U);
}

void AMemberCatchesUpWithItsLeader() {
    Cluster group;
    const auto phase = [&](std::size_t i) { return GroupPhase(group.Group(i)); };
    for (std::size_t i = 0U; i < 3U; ++i) assert(phase(i) == ServerPhase::kServing);
    group.Elect(0U, 1U);
    assert(phase(0U) == ServerPhase::kCaughtUp && phase(2U) == ServerPhase::kServing);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    assert(phase(1U) == ServerPhase::kCaughtUp && phase(2U) == ServerPhase::kCaughtUp);

    // A member that was away knows how far it has to come before its tables are there.
    group.catalogs[2U].reset();
    {
        Session leader(group.catalogs[0U]);
        (void)Revision(group.Write(0U, 1U, leader, "SET BLOCK 0 0 IN t n = 2"));
    }
    group.Open(2U);
    assert(phase(2U) == ServerPhase::kServing);
    for (unsigned int i = 0U; i < 32U && !group[2U].CatchUpTarget(); ++i) (void)group.Deliver(0U, 2U);
    const auto target = group[2U].CatchUpTarget().value();
    assert(target == group[0U].Status().committed.index && group.Writes(2U).Applied() < target);
    assert(phase(2U) == ServerPhase::kServing);
    group.Drain(2U);
    assert(phase(2U) == ServerPhase::kCaughtUp);
    // Once is enough. What comes later moves nothing back.
    {
        Session leader(group.catalogs[0U]);
        (void)Revision(group.Write(0U, 1U, leader, "SET BLOCK 0 0 IN t n = 3"));
    }
    (void)group.Deliver(0U, 2U);
    assert(group[2U].CatchUpTarget() == target && phase(2U) == ServerPhase::kCaughtUp);
}

// A new leader can know less about the commits than the group has acknowledged, until
// it commits an entry of its own term.
void ANewLeaderHasToCommitFirst() {
    Cluster group;
    group.Elect(0U, 1U);
    group.CatchUp(0U, 1U);
    group.CatchUp(0U, 2U);
    for (std::size_t i = 0U; i < 3U; ++i) group.Open(i);
    for (std::size_t i = 0U; i < 3U; ++i) assert(GroupPhase(group.Group(i)) == ServerPhase::kServing);
    for (unsigned int i = 0U; i < 4U && group[1U].Status().role != "candidate"; ++i) {
        group.now = std::max(group.now, group[1U].Status().deadline);
        group[1U].Tick();
    }
    assert(group.Deliver(1U, 2U) && group[1U].Status().role == "leader");
    // The start of the term reaches the other voter before the leader has it on disk.
    assert(group.Deliver(1U, 2U));
    assert(group[2U].Status().last == group[1U].Status().last && group[2U].Status().leader == "b");
    assert(!group[1U].CatchUpTarget() && !group[2U].CatchUpTarget());
    while (group[1U].SyncLog()) {}
    assert(group[1U].CatchUpTarget() == group[1U].Status().last.index);
    group.Drain(1U);
    assert(GroupPhase(group.Group(1U)) == ServerPhase::kCaughtUp);
    assert(GroupPhase(group.Group(2U)) == ServerPhase::kServing);
    group.CatchUp(1U, 2U);
    assert(GroupPhase(group.Group(2U)) == ServerPhase::kCaughtUp);
    // The third one has no leader, as a survivor of a lost majority.
    assert(GroupPhase(group.Group(0U)) == ServerPhase::kServing);
}

}  // namespace

int main() {
    TheFileNamesPhaseAndProcess();
    AFailedWriteIsTriedAgain();
    AConversionStartsWithAnAcceptedDirectory();
    AMemberCatchesUpWithItsLeader();
    ANewLeaderHasToCommitFirst();
    std::puts("server phase tests passed");
    return 0;
}
