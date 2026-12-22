// Each transaction moves money between two shared counters and mirrors
// the transfer on a pair private to the worker. After abrupt termination
// the private versions identify which final transfers reached the store.
#include <algorithm>
#include <array>
#include <barrier>
#include <cassert>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <latch>
#include <random>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "child_process.hpp"
#include "txn_test_utils.hpp"

namespace {

using namespace chunkdb;
using namespace chunkdb::txn_test;

constexpr std::size_t kShared = 16U;
constexpr std::size_t kThreads = 4U;
constexpr std::uint32_t kStart = 1000U;

ChunkCoord Coord(std::size_t index) {
    return {static_cast<std::int64_t>(index / 4U), static_cast<std::int64_t>(index % 4U)};
}

struct Balance {
    std::uint32_t value;
    std::uint64_t version;
    bool operator==(const Balance&) const = default;
};
using Balances = std::array<Balance, kShared + 2U * kThreads>;

Balances Read(ChunkStore& store) {
    Balances balances{};
    for (std::size_t i = 0; i < balances.size(); ++i) {
        const auto coord = Coord(i);
        const auto state = store.ReadChunkState(coord.x, coord.y);
        balances[i] = {CounterOf(state), state.version};
    }
    return balances;
}

struct Move {
    std::array<std::size_t, 4> accounts;
    std::uint32_t amount;
};

// Repeatable even for the unacknowledged round. At most 65 rounds of
// 1+2+3+4 units each, so no debit can exhaust the starting balance.
Move NextMove(std::size_t worker, std::mt19937& random) {
    const auto from = random() % kShared;
    const auto to = (from + 1U + random() % (kShared - 1U)) % kShared;
    const auto own = kShared + 2U * worker;
    return {{from, to, own, own + 1U}, static_cast<std::uint32_t>(worker + 1U)};
}

std::uint64_t Commit(ChunkStore& store, const Move& move) {
    for (;;) {
        auto snapshot = store.BeginTxnSnapshot(kTxnDuration);
        std::vector<ChunkCoord> reads;
        std::vector<TxnChunkWrite> writes;
        for (std::size_t i = 0; i < move.accounts.size(); ++i) {
            const auto coord = Coord(move.accounts[i]);
            auto state = store.ReadChunkStateAt(*snapshot, coord.x, coord.y);
            const auto value = CounterOf(state);
            assert(value >= move.amount);
            SetCounter(&state, i % 2U == 0U ? value - move.amount : value + move.amount);
            reads.push_back(coord);
            writes.push_back({.coord = coord, .state = std::move(state)});
        }
        try {
            return store.CommitTransaction(*snapshot, reads, std::move(writes));
        } catch (const TransactionConflictError&) {
            // Another worker changed a shared counter. Retry this same move.
        }
    }
}

std::filesystem::path Log(const std::filesystem::path& dir, std::size_t worker) {
    return dir.parent_path() / ("ack-" + std::to_string(worker));
}

void Child(const std::filesystem::path& dir, DurabilityMode mode, unsigned rounds) {
    ChunkStore store(Config(dir, mode));
    std::barrier acknowledged(kThreads, []() noexcept {
        std::puts("transfers acknowledged");
        std::fflush(stdout);
    });
    std::vector<std::thread> threads;
    for (std::size_t worker = 0; worker < kThreads; ++worker) {
        threads.emplace_back([&, worker] {
            std::mt19937 random(static_cast<unsigned>(1234U + worker));
            std::ofstream log(Log(dir, worker));
            for (unsigned i = 0; i < rounds; ++i) {
                const auto move = NextMove(worker, random);
                const auto version = Commit(store, move);
                assert(version != 0U);
                log << version << ' ' << move.amount << '\n';
            }
            log.close();
            assert(log);
            acknowledged.arrive_and_wait();
            // At most one unacknowledged transaction per worker.
            assert(Commit(store, NextMove(worker, random)) != 0U);
        });
    }
    for (auto& thread : threads) thread.join();
    std::latch killed(1);
    killed.wait();
}

bool Matches(const Balances& expected, const Balances& recovered) {
    return expected == recovered;
}

void Validate(const std::filesystem::path& dir, unsigned rounds, Balances expected, const Balances& recovered) {
    std::set<std::uint64_t> versions;
    for (std::size_t worker = 0; worker < kThreads; ++worker) {
        std::mt19937 random(static_cast<unsigned>(1234U + worker));
        std::ifstream log(Log(dir, worker));
        for (unsigned i = 0; i <= rounds; ++i) {
            const auto move = NextMove(worker, random);
            const auto own = move.accounts[2];
            std::uint64_t version = 0;
            if (i < rounds) {
                std::uint32_t amount = 0;
                assert(log >> version >> amount);
                assert(amount == move.amount);
            } else {
                assert((log >> std::ws).eof());
                version = recovered[own].version;
                if (version == expected[own].version) break;
            }
            assert(version > expected[own].version && versions.insert(version).second);
            // Debits commute. The greatest touching version wins on each
            // shared counter regardless of the order we read the logs.
            for (std::size_t j = 0; j < move.accounts.size(); ++j) {
                auto& account = expected[move.accounts[j]];
                account.value = j % 2U == 0U ? account.value - move.amount : account.value + move.amount;
                account.version = std::max(account.version, version);
            }
        }
    }
    assert(Matches(expected, recovered));
    auto lost = recovered;
    ++lost[kShared].value;
    --lost[kShared + 1U].value;
    assert(!Matches(expected, lost));  // Same total and versions, missing one transfer.
}

void RunKill(const char* executable, DurabilityMode mode, unsigned rounds) {
    test::ScopedTempDir dir("chunkdb-txn-kill");
    const auto data = dir.path() / "data";
    Balances initial;
    {
        ChunkStore store(Config(data, mode));
        for (std::size_t i = 0; i < initial.size(); ++i) WriteCounter(store, Coord(i), kStart);
        store.WalBarrier();
        initial = Read(store);
    }
    test::ChildProcess child(executable, {"--child", data.string(), DurabilityModeName(mode), std::to_string(rounds)});
    child.WaitForLine("transfers acknowledged");
    child.Kill();
    Balances recovered;
    for (unsigned open = 0; open < 2U; ++open) {
        ChunkStore store(Config(data, mode));
        assert(!HasTxnIntent(data));
        const auto current = Read(store);
        Validate(data, rounds, initial, current);
        if (open == 0U) recovered = current;
        else {
            assert(current == recovered);
            assert(Transfer(store, Coord(0), Coord(1), 5U) != 0U);
        }
    }
}

}  // namespace

int main(int argc, char** argv) {
    if (argc == 5 && std::string(argv[1]) == "--child") {
        Child(argv[2], ParseDurabilityMode(argv[3]), static_cast<unsigned>(std::stoul(argv[4])));
        return 1;
    }
    for (const auto mode : {DurabilityMode::kRelaxed, DurabilityMode::kFsyncWal}) {
        for (const auto rounds : {8U, 64U}) RunKill(argv[0], mode, rounds);
    }
    RunKill(argv[0], DurabilityMode::kFsyncCheckpoint, 24U);
    return 0;
}
