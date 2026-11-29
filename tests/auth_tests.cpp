#include <cassert>
#include <charconv>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <vector>

#include "chunkdb/chunk_store.hpp"
#include "chunkdb/table_catalog.hpp"
#include "catalog_test_utils.hpp"
#include "chunkdb/engine.hpp"
#include "login_helpers.hpp"
#include "test_utils.hpp"
#include "../src/sectioned_chunk_form.hpp"
#include "../src/typed_chunk_form.hpp"

namespace {

using Parameters = std::vector<std::optional<std::string>>;

class AuthClock {
  public:
    AuthClock() { chunkdb::SetAuthClockForTests(&now_); }
    ~AuthClock() { chunkdb::SetAuthClockForTests(nullptr); }
    AuthClock(const AuthClock&) = delete;
    AuthClock& operator=(const AuthClock&) = delete;
    void Advance(std::chrono::milliseconds elapsed) { now_ += elapsed; }

  private:
    std::chrono::steady_clock::time_point now_{std::chrono::seconds(1)};
};

std::filesystem::path TempDataDir() {
    const auto base = std::filesystem::temp_directory_path();
    const auto wall_tick = static_cast<long long>(
        std::filesystem::file_time_type::clock::now().time_since_epoch().count());
    const auto mono_tick = static_cast<unsigned long long>(
        std::chrono::steady_clock::now().time_since_epoch().count());
    const auto tid = static_cast<unsigned long long>(
        std::hash<std::thread::id>{}(std::this_thread::get_id()));
    return base / (
        "chunkdb-auth-test-" + std::to_string(wall_tick) + "-" +
        std::to_string(mono_tick) + "-" + std::to_string(tid));
}

void RemoveAllWithRetry(const std::filesystem::path& dir) {
    for (int attempt = 0; attempt < 25; ++attempt) {
        std::error_code ec;
        std::filesystem::remove_all(dir, ec);
        if (!std::filesystem::exists(dir)) {
            return;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }

    std::error_code ec;
    std::filesystem::remove_all(dir, ec);
    if (std::filesystem::exists(dir)) {
        throw std::runtime_error("failed to remove auth test data dir: " + dir.string());
    }
}

std::shared_ptr<chunkdb::TableCatalog> BuildCatalog(const std::filesystem::path& dir) {
    chunkdb::StoreConfig config{
        .geometry = {
            .large_chunk_width_chunks = 2,
            .large_chunk_height_chunks = 2,
            .chunk_width_blocks = 4,
            .chunk_height_blocks = 4,
            .block_bits = 4,
        },
        .data_dir = dir,
    };
    auto catalog = std::make_shared<chunkdb::TableCatalog>(chunkdb::CatalogConfigFromStoreConfig(config));
    (void)chunkdb::test::CreateBitsTable(*catalog, config.geometry, true);
    return catalog;
}

void TestPersistedAdministratorName() {
    chunkdb::test::ScopedTempDir dir("chunkdb-auth-persisted-admin");
    const auto catalog = BuildCatalog(dir.path());
    (void)chunkdb::test::MakeUsers(dir.path(), "ops", "secret");
    const auto users = chunkdb::test::MakeUsers(dir.path(), "admin", "secret");
    chunkdb::CommandEngine engine(chunkdb::EngineConfig{.users = users}, catalog);

    chunkdb::SessionState wrong_name;
    assert(chunkdb::test::LoginOnEngine(engine, wrong_name, "admin", "secret").starts_with("-ERR AUTH_FAILED "));
    chunkdb::SessionState existing_admin;
    assert(chunkdb::test::LoginOnEngine(engine, existing_admin, "ops", "secret").starts_with("%"));
    assert(engine.Execute(existing_admin, "PING\r\n") == "+PONG\r\n");
}

}  // namespace

int main() {
    TestPersistedAdministratorName();
    const auto data_dir = TempDataDir();

    {
        auto catalog = BuildCatalog(data_dir);
        const auto users = chunkdb::test::MakeUsers(data_dir, "admin", "secret");
        using chunkdb::test::FailedLoginOnEngine;
        using chunkdb::test::LoginOnEngine;

        chunkdb::CommandEngine engine(
            chunkdb::EngineConfig{
                .require_auth = true,
                .users = users,
                .max_auth_failures = 5,
            },
            catalog);

        {
            chunkdb::CommandEngine plain(chunkdb::EngineConfig{.require_auth = false}, catalog);
            chunkdb::SessionState options;
            options.idle_timeout_ms = 1234U;
            options.max_watches = 7U;
            const auto reply = plain.Execute(options,
                "HELLO 3 WITH CLIENT_NAME='unit client',statement_timeout_ms=0,default_tag=x'00ff',future=17");
            assert(options.greeted && options.connection_id != 0U);
            assert(options.hello_options.client_name == "unit client");
            assert(options.hello_options.statement_timeout_ms == 0U);
            assert(options.hello_options.default_tag == std::string("\0\xff", 2));
            assert(reply.find("$11\r\ndefault_tag\r\n$2\r\n" + std::string("\0\xff", 2U) + "\r\n$11\r\nnot_applied\r\n%1\r\n") != std::string::npos);
            assert(reply.find("$15\r\nidle_timeout_ms\r\n:1234\r\n") != std::string::npos);
            assert(reply.find("$11\r\nmax_watches\r\n:7\r\n") != std::string::npos);
            chunkdb::SessionState second;
            assert(plain.Execute(second, "HELLO 3").starts_with("%15\r\n"));
            assert(second.connection_id != options.connection_id);
            for (const auto value : {0ULL, 86400000ULL, 86400001ULL, 18446744073709551615ULL}) {
                for (const bool parameter : {false, true}) {
                    chunkdb::SessionState timeout;
                    std::string frame(8U, '\0');
                    for (std::size_t i = 0; i < 8U; ++i) frame[i] = static_cast<char>(value >> (8U * i));
                    const auto response = plain.Execute(timeout, "HELLO 3 WITH statement_timeout_ms=" +
                        (parameter ? std::string("$1") : std::to_string(value)), parameter ? Parameters{frame} : Parameters{});
                    if (value <= chunkdb::kMaxStatementTimeoutMs) {
                        assert(timeout.greeted && timeout.hello_options.statement_timeout_ms == value);
                    } else {
                        assert(response.starts_with("-ERR INVALID_ARGUMENT reason=option_value"));
                        assert(!timeout.greeted && timeout.failed_auth_attempts == 0U);
                    }
                }
            }
            for (const auto line : {"HELLO 3 WITH x=1,X=2", "HELLO 3 WITH x=$1,X=$1", "HELLO 3 WITH statement_timeout_ms=-1", "HELLO 3 WITH client_name=7", "HELLO 3 WITH default_tag=NULL"}) {
                chunkdb::SessionState invalid;
                assert(plain.Execute(invalid, line).starts_with("-ERR INVALID_ARGUMENT reason="));
                assert(!invalid.greeted && invalid.failed_auth_attempts == 0U);
            }
            const auto login = chunkdb::scram::StartClientLogin("admin", chunkdb::scram::NewNonce());
            chunkdb::SessionState pending;
            assert(engine.Execute(pending, "HELLO 3 USER admin $1 WITH client_name='pending',default_tag='tag'",
                Parameters{login.first}).starts_with("+SCRAM "));
            assert(!pending.greeted && !pending.hello_options.client_name && !pending.hello_options.default_tag);
            const auto challenge = engine.Execute(pending, "HELLO 3 USER admin $1 WITH client_name='applied'", Parameters{login.first});
            const auto final = chunkdb::scram::FinishClientLogin(login, "secret", challenge.substr(7, challenge.size() - 9U));
            assert(engine.Execute(pending, "AUTH $1", Parameters{final.message}).starts_with("%15\r\n"));
            assert(pending.hello_options.client_name == "applied");
        }

        chunkdb::SessionState session;

        // Nothing but HELLO before HELLO; without a user it is refused.
        {
            chunkdb::SessionState early;
            assert(engine.Execute(early, "GET BLOCK 0 0 FROM default\r\n") ==
                   "-ERR PROTOCOL reason=hello_required expected HELLO 3\r\n");
            assert(early.close_after_reply);
        }
        const auto auth_required = engine.Execute(session, "HELLO 3\r\n");
        assert(auth_required.rfind("-ERR AUTH_REQUIRED reason=auth_required log in with a user name and password", 0) == 0);
        assert(auth_required.find("use HELLO 3 USER <name> $1 with a SCRAM-SHA-256 client-first message") != std::string::npos);
        assert(auth_required.find("log in with a user name and password: name the user in the URI, such as chunk://admin@host:4242/, and give the client the password") != std::string::npos);
        // The token option is gone.
        assert(engine.Execute(session, "HELLO 3 AUTH secret\r\n").starts_with("-ERR SYNTAX"));
        // A wrong password and an unknown user fail alike.
        assert(LoginOnEngine(engine, session, "admin", "bad") == "-ERR AUTH_FAILED reason=auth_failed invalid user or password; check the user name and password your client sends, or reset the password with chunkdb_admin reset-password\r\n");
        assert(LoginOnEngine(engine, session, "nobody", "secret") == "-ERR AUTH_FAILED reason=auth_failed invalid user or password; check the user name and password your client sends, or reset the password with chunkdb_admin reset-password\r\n");
        assert(!session.authenticated && !session.greeted);
        assert(!session.close_after_reply);

        const std::string auth_ok = LoginOnEngine(engine, session, "admin", "secret");
        assert(auth_ok.rfind("%15\r\n$8\r\nprotocol\r\n:3\r\n", 0) == 0);
        assert(auth_ok.find("$14\r\nserver_version\r\n") != std::string::npos);
        assert(auth_ok.find("$14\r\nmax_line_bytes\r\n:") != std::string::npos);
        assert(auth_ok.find("$14\r\nmax_parameters\r\n:") != std::string::npos);
        assert(auth_ok.find("$15\r\nmax_area_chunks\r\n:") != std::string::npos);
        assert(auth_ok.find("$18\r\nmax_response_bytes\r\n:") != std::string::npos);
        assert(auth_ok.find("$14\r\nmax_scan_limit\r\n:") != std::string::npos);
        assert(auth_ok.find("$16\r\nserver_signature\r\n$") != std::string::npos);
        assert(auth_ok.find("capabilities") == std::string::npos);
        assert(session.authenticated && session.greeted);
        assert(session.user == "admin");

        // The default table: one bits(4) column, read back as one byte,
        // lowest bit first.
        const std::string set_ok = engine.Execute(session, "SET BLOCK 0 0 IN default bits = b'1111'\r\n");
        assert(set_ok.rfind(":", 0) == 0);
        assert(engine.Execute(session, "GET BLOCK 0 0 FROM default\r\n") == "*1\r\n$1\r\n\x0f\r\n");
        // Commands of protocol 2 are not statements.
        assert(engine.Execute(session, "XGET 0 0\r\n").rfind("-ERR UNKNOWN_COMMAND", 0) == 0);

        const std::string unset_ok = engine.Execute(session, "DELETE BLOCK 0 0 FROM default\r\n");
        assert(unset_ok.rfind(":", 0) == 0);
        assert(engine.Execute(session, "GET BLOCK 0 0 FROM default\r\n") == "_\r\n");

        const auto lease = catalog->Find("default")->Acquire();
        const auto& geometry = lease->store().geometry();
        const auto form_of = [&](const std::string& reply) {
            const auto header_end = reply.find("\r\n");
            assert(reply.starts_with('$') && header_end != std::string::npos);
            const auto length = std::stoull(reply.substr(1U, header_end - 1U));
            assert(reply.size() == header_end + 2U + length + 2U && reply.ends_with("\r\n"));
            return std::span(reinterpret_cast<const std::uint8_t*>(reply.data() + header_end + 2U), length);
        };
        // Checked forms preserve the 4x4 blocks, opaque fixed bits and identity.
        const auto chunk_of = [&](const std::string& reply) {
            const auto state = chunkdb::DecodeSectionedChunkState(geometry, form_of(reply), chunkdb::kVarMaxChunkBytesLimit);
            assert(state.presence_bitmap.size() == 2U && state.payload.size() == 8U);
            return std::string(state.presence_bitmap.begin(), state.presence_bitmap.end()) +
                std::string(state.payload.begin(), state.payload.end());
        };
        const auto header_of = [&](const std::string& reply) {
            const auto bytes = form_of(reply);
            return chunkdb::ParseChunkFormSections(bytes, bytes.size(), chunkdb::ChunkFormReadMode::kRead).header;
        };
        const auto encode = [&](const std::string& presence, const std::string& payload) {
            chunkdb::ChunkState state;
            state.presence_bitmap.assign(presence.begin(), presence.end());
            state.payload.assign(payload.begin(), payload.end());
            const auto bytes = chunkdb::EncodeSectionedChunkState(geometry, state, chunkdb::kVarMaxChunkBytesLimit);
            return std::string(bytes.begin(), bytes.end());
        };
        const std::string zero_payload(8, '\0');
        const std::string no_blocks(2, '\0');
        assert(chunk_of(engine.Execute(session, "GET CHUNK 0 0 FROM default\r\n")) == no_blocks + zero_payload);
        const std::string all_blocks("\xff\xff", 2);
        const std::string put_ok = engine.Execute(
            session, "SET CHUNK 0 0 IN default $1\r\n", Parameters{encode(all_blocks, zero_payload)});
        assert(put_ok.rfind(":", 0) == 0);
        const std::string chunk_ok = engine.Execute(session, "GET CHUNK 0 0 FROM default\r\n");
        assert(chunk_of(chunk_ok) == all_blocks + zero_payload);
        const auto identity = header_of(chunk_ok);
        assert(put_ok == ":" + std::to_string(identity.chunk_version) + "\r\n");
        assert(identity.schema_version == 1U && identity.commit_time_ms > 0U && identity.flags == 0U);
        assert(engine.Execute(session, "GET BLOCK 0 0 FROM default\r\n") == std::string("*1\r\n$1\r\n\0\r\n", 11));

        // Blocks 0 and 15 present: presence bit i is byte i/8, 1 << (i % 8).
        const std::string sparse_presence("\x01\x80", 2);
        const std::string sparse_payload = std::string("\x0f", 1) + std::string(7, '\0');
        assert(engine.Execute(
                   session, "SET CHUNK 1 0 IN default $1\r\n", Parameters{encode(sparse_presence, sparse_payload)})
                   .rfind(":", 0) == 0);
        assert(chunk_of(engine.Execute(session, "GET CHUNK 1 0 FROM default\r\n")) == sparse_presence + sparse_payload);
        assert(engine.Execute(session, "GET BLOCK 4 0 FROM default\r\n") == "*1\r\n$1\r\n\x0f\r\n");
        assert(engine.Execute(session, "GET BLOCK 5 0 FROM default\r\n") == "_\r\n");

        // AUTH without a pending HELLO 3 USER closes the connection.
        {
            chunkdb::SessionState stray;
            assert(engine.Execute(stray, "AUTH $1\r\n", Parameters{std::string("c=biws,r=x,p=x")}) ==
                   "-ERR PROTOCOL reason=auth_without_hello AUTH follows HELLO 3 USER <name> $1\r\n");
            assert(stray.close_after_reply);
        }

        chunkdb::SessionState brute;
        for (int i = 0; i < 4; ++i) {
            assert(FailedLoginOnEngine(engine, brute, "admin").rfind("-ERR AUTH_FAILED", 0) == 0);
            assert(!brute.close_after_reply);
        }
        assert(FailedLoginOnEngine(engine, brute, "admin").rfind("-ERR AUTH_FAILED", 0) == 0);
        assert(brute.close_after_reply);

        {
            AuthClock clock;
            constexpr std::size_t kBanDurationMs = 10U;
            chunkdb::CommandEngine throttled_engine(
                chunkdb::EngineConfig{
                    .require_auth = true,
                    .users = users,
                    .max_auth_failures = 10,
                    .max_auth_failures_per_ip = 2,
                    .auth_failure_delay_ms = 0,
                    .auth_failure_ban_ms = kBanDurationMs,
                },
                catalog);

            chunkdb::SessionState first_client;
            first_client.remote_address = "203.0.113.10";
            assert(LoginOnEngine(throttled_engine, first_client, "admin", "no1").rfind("-ERR AUTH_FAILED", 0) == 0);
            assert(LoginOnEngine(throttled_engine, first_client, "admin", "no2").rfind("-ERR AUTH_FAILED", 0) == 0);
            assert(!first_client.close_after_reply);

            // The right password from a banned source is refused at HELLO.
            chunkdb::SessionState blocked_client;
            blocked_client.remote_address = "203.0.113.10";
            const auto ban_reply = LoginOnEngine(throttled_engine, blocked_client, "admin", "secret");
            constexpr std::string_view ban_prefix = "-ERR RATE_LIMITED reason=auth_ban retry_after_ms=";
            assert(ban_reply.starts_with(ban_prefix));
            std::uint64_t retry_ms = 0;
            const auto parsed_retry = std::from_chars(ban_reply.data() + ban_prefix.size(),
                ban_reply.data() + ban_reply.size(), retry_ms);
            assert(parsed_retry.ec == std::errc{} && parsed_retry.ptr != ban_reply.data() + ban_reply.size() &&
                *parsed_retry.ptr == ' ' && retry_ms == kBanDurationMs);
            assert(blocked_client.close_after_reply);
            assert(!blocked_client.authenticated);

            clock.Advance(std::chrono::milliseconds(kBanDurationMs + 1U));
            chunkdb::SessionState later_client;
            later_client.remote_address = "203.0.113.10";
            assert(LoginOnEngine(throttled_engine, later_client, "admin", "secret").rfind("%15\r\n", 0) == 0);
            assert(later_client.authenticated);
        }

        // A login whose HELLO came before its source was banned does not
        // finish after it. The ban outlasts the test, so load cannot lift it.
        {
            chunkdb::CommandEngine banning_engine(
                chunkdb::EngineConfig{
                    .require_auth = true,
                    .users = users,
                    .max_auth_failures = 10,
                    .max_auth_failures_per_ip = 2,
                    .auth_failure_delay_ms = 0,
                    .auth_failure_ban_ms = 600000,
                },
                catalog);
            using FrameList = std::vector<std::optional<std::string>>;
            chunkdb::SessionState pending_client;
            pending_client.remote_address = "203.0.113.20";
            const auto pending_login = chunkdb::scram::StartClientLogin("admin", chunkdb::scram::NewNonce());
            const std::string pending_first = banning_engine.Execute(
                pending_client, chunkdb::test::HelloUserLine("admin") + "\r\n", FrameList{pending_login.first});
            assert(pending_first.rfind("+SCRAM ", 0) == 0);
            for (int i = 0; i < 2; ++i) {
                chunkdb::SessionState failing;
                failing.remote_address = "203.0.113.20";
                assert(FailedLoginOnEngine(banning_engine, failing, "admin").rfind("-ERR AUTH_FAILED", 0) == 0);
            }
            const auto pending_final =
                chunkdb::scram::FinishClientLogin(pending_login, "secret", chunkdb::test::ServerFirstOf(pending_first));
            assert(banning_engine.Execute(pending_client, "AUTH $1\r\n", FrameList{pending_final.message}).starts_with(
                   "-ERR RATE_LIMITED reason=auth_ban retry_after_ms="));
            assert(!pending_client.greeted);
        }

        // The failure-tracking table is hard-bounded: an address spray far
        // beyond the bound must not grow it past the documented cap (4096).
        chunkdb::CommandEngine spray_engine(
            chunkdb::EngineConfig{
                .require_auth = true,
                .users = users,
                .max_auth_failures = 1'000'000,
                .max_auth_failures_per_ip = 1'000'000,
                .auth_failure_delay_ms = 0,
                .auth_failure_ban_ms = 0,
            },
            catalog);
        for (int i = 0; i < 5000; ++i) {
            chunkdb::SessionState spray;
            spray.remote_address =
                "203.0." + std::to_string(i / 250) + "." + std::to_string(i % 250);
            assert(FailedLoginOnEngine(spray_engine, spray, "admin").rfind("-ERR AUTH_FAILED", 0) == 0);
        }
        assert(spray_engine.AuthFailureTrackedSourcesForTests() <= 4096U);

        // IPv6 sources are bucketed per /64 prefix: varying interface
        // identifiers within one prefix share a single tracked entry.
        chunkdb::CommandEngine v6_engine(
            chunkdb::EngineConfig{
                .require_auth = true,
                .users = users,
                .max_auth_failures = 1'000'000,
                .max_auth_failures_per_ip = 1'000'000,
                .auth_failure_delay_ms = 0,
                .auth_failure_ban_ms = 0,
            },
            catalog);
        for (int i = 0; i < 64; ++i) {
            chunkdb::SessionState spray;
            spray.remote_address = "2001:db8:0:1::" + std::to_string(i + 1);
            assert(FailedLoginOnEngine(v6_engine, spray, "admin").rfind("-ERR AUTH_FAILED", 0) == 0);
        }
        assert(v6_engine.AuthFailureTrackedSourcesForTests() == 1U);

        // IPv4-mapped IPv6 peers (as a dual-stack listener reports them) must
        // be tracked by their embedded IPv4 address, NOT collapsed into one
        // ::/64 bucket — otherwise one attacker would ban every IPv4 client.
        chunkdb::CommandEngine mapped_engine(
            chunkdb::EngineConfig{
                .require_auth = true,
                .users = users,
                .max_auth_failures = 1'000'000,
                .max_auth_failures_per_ip = 1'000'000,
                .auth_failure_delay_ms = 0,
                .auth_failure_ban_ms = 0,
            },
            catalog);
        for (int i = 0; i < 10; ++i) {
            chunkdb::SessionState spray;
            spray.remote_address = "::ffff:198.51.100." + std::to_string(i + 1);
            assert(FailedLoginOnEngine(mapped_engine, spray, "admin").rfind("-ERR AUTH_FAILED", 0) == 0);
        }
        assert(mapped_engine.AuthFailureTrackedSourcesForTests() == 10U);

        // An active ban must not be evictable by an address spray: after a
        // source is banned, filling the (small-capacity) table with fresh
        // sources must keep the banned source banned.
        chunkdb::CommandEngine ban_engine(
            chunkdb::EngineConfig{
                .require_auth = true,
                .users = users,
                .max_auth_failures = 1'000'000,
                .max_auth_failures_per_ip = 3,
                .auth_failure_delay_ms = 0,
                .auth_failure_ban_ms = 60'000,
            },
            catalog);
        {
            // Three failures from one source trip the per-ip threshold and ban
            // it; spray sources below (one failure each) stay unbanned and are
            // the eligible eviction victims.
            chunkdb::SessionState victim;
            victim.remote_address = "198.51.100.200";
            for (int i = 0; i < 3; ++i) {
                assert(FailedLoginOnEngine(ban_engine, victim, "admin").rfind("-ERR AUTH_FAILED", 0) == 0);
            }
        }
        // Spray far more distinct (single-failure, unbanned) sources than the
        // table can hold, so eviction runs repeatedly.
        for (int i = 0; i < 6000; ++i) {
            chunkdb::SessionState spray;
            spray.remote_address =
                "203.0." + std::to_string(i / 250) + "." + std::to_string(i % 250);
            (void)FailedLoginOnEngine(ban_engine, spray, "admin");
        }
        // The banned source must still be banned (its entry survived the spray).
        {
            chunkdb::SessionState victim;
            victim.remote_address = "198.51.100.200";
            const auto reply = LoginOnEngine(ban_engine, victim, "admin", "secret");
            assert(reply.starts_with("-ERR RATE_LIMITED reason=auth_ban retry_after_ms="));
            assert(victim.close_after_reply);
        }

        // A login clears only the failures of its own name from its source:
        // logins under one account between wrong passwords for another name,
        // existing or not, leave those failures counted toward the ban.
        users->Create("guest", chunkdb::scram::MakeVerifier("guest-pw", chunkdb::crypto::RandomBytes(16),
                                                            chunkdb::scram::kMinIterations), false);
        for (const std::string target : {"admin", "nobody"}) {
            chunkdb::CommandEngine shared_engine(
                chunkdb::EngineConfig{
                    .require_auth = true,
                    .users = users,
                    .max_auth_failures = 10,
                    .max_auth_failures_per_ip = 3,
                    .auth_failure_delay_ms = 0,
                    .auth_failure_ban_ms = 600'000,
                },
                catalog);
            for (int i = 0; i < 3; ++i) {
                chunkdb::SessionState guessing;
                guessing.remote_address = "198.51.100.50";
                assert(FailedLoginOnEngine(shared_engine, guessing, target).rfind("-ERR AUTH_FAILED", 0) == 0);
                if (i == 2) break;
                chunkdb::SessionState own;
                own.remote_address = "198.51.100.50";
                assert(LoginOnEngine(shared_engine, own, "guest", "guest-pw").rfind("%15\r\n", 0) == 0);
            }
            chunkdb::SessionState after;
            after.remote_address = "198.51.100.50";
            assert(LoginOnEngine(shared_engine, after, "guest", "guest-pw").starts_with(
                "-ERR RATE_LIMITED reason=auth_ban retry_after_ms="));
        }
        {
            // A login still clears its own name's failures.
            chunkdb::CommandEngine own_engine(
                chunkdb::EngineConfig{
                    .require_auth = true,
                    .users = users,
                    .max_auth_failures = 10,
                    .max_auth_failures_per_ip = 3,
                    .auth_failure_delay_ms = 0,
                    .auth_failure_ban_ms = 600'000,
                },
                catalog);
            const auto attempt = [&](const std::optional<std::string>& password) {
                chunkdb::SessionState session;
                session.remote_address = "198.51.100.60";
                return LoginOnEngine(own_engine, session, "guest", password);
            };
            for (int round = 0; round < 3; ++round) {
                assert(attempt(std::nullopt).rfind("-ERR AUTH_FAILED", 0) == 0);
                assert(attempt(std::nullopt).rfind("-ERR AUTH_FAILED", 0) == 0);
                assert(attempt("guest-pw").rfind("%15\r\n", 0) == 0);
            }
            assert(own_engine.AuthFailureTrackedSourcesForTests() == 0U);
        }

        {
            // An ended ban resets the source's failures: one later failure
            // does not ban it again.
            AuthClock clock;
            constexpr std::size_t kBanDurationMs = 50U;
            chunkdb::CommandEngine period_engine(
                chunkdb::EngineConfig{
                    .require_auth = true,
                    .users = users,
                    .max_auth_failures = 10,
                    .max_auth_failures_per_ip = 2,
                    .auth_failure_delay_ms = 0,
                    .auth_failure_ban_ms = kBanDurationMs,
                },
                catalog);
            const auto attempt = [&](const std::optional<std::string>& password) {
                chunkdb::SessionState session;
                session.remote_address = "198.51.100.70";
                return LoginOnEngine(period_engine, session, "guest", password);
            };
            assert(attempt(std::nullopt).rfind("-ERR AUTH_FAILED", 0) == 0);
            assert(attempt(std::nullopt).rfind("-ERR AUTH_FAILED", 0) == 0);
            assert(attempt("guest-pw").starts_with("-ERR RATE_LIMITED reason=auth_ban retry_after_ms="));
            clock.Advance(std::chrono::milliseconds(kBanDurationMs + 1U));
            assert(attempt(std::nullopt).rfind("-ERR AUTH_FAILED", 0) == 0);
            assert(attempt("guest-pw").rfind("%15\r\n", 0) == 0);
        }

        // --auth none: HELLO 3 logs in without a user; HELLO 3 USER is refused.
        chunkdb::CommandEngine open_engine(chunkdb::EngineConfig{.require_auth = false}, catalog);
        {
            chunkdb::SessionState open;
            const std::string reply = open_engine.Execute(open, "HELLO 3\r\n");
            assert(reply.rfind("%15\r\n", 0) == 0);
            assert(reply.find("$16\r\nserver_signature\r\n_\r\n") != std::string::npos);
            assert(open.authenticated && open.greeted && open.user.empty());
            chunkdb::SessionState named;
            assert(LoginOnEngine(open_engine, named, "admin", "secret").rfind("-ERR INVALID_ARGUMENT", 0) == 0);
            assert(!named.greeted);
        }

        // Logins with users need the users.
        bool refused = false;
        try {
            chunkdb::CommandEngine without_users(chunkdb::EngineConfig{.require_auth = true}, catalog);
        } catch (const std::invalid_argument&) {
            refused = true;
        }
        assert(refused);
    }

    RemoveAllWithRetry(data_dir);
    return 0;
}
