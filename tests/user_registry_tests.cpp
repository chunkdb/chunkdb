// The user registry (docs/design/USERS_DESIGN.md): the first administrator, the
// rules of user changes, ordered grants, and that every change reaches
// chunkdb.users.

#include <algorithm>
#include <cassert>
#include <atomic>
#include <barrier>
#include <thread>
#include <cstdio>
#include <functional>
#include <future>
#include <initializer_list>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include "admin.hpp"
#include "checkpoint.hpp"
#include "migrations_test_utils.hpp"
#include "process_lock.hpp"
#include "test_utils.hpp"
#include "user_registry.hpp"
#include "chunkdb/crc32.hpp"

namespace {

using chunkdb::Right;
using chunkdb::UserRegistry;

void ExpectInvalid(const std::function<void()>& action, const std::string& part) {
    try {
        action();
    } catch (const std::invalid_argument& e) {
        if (std::string(e.what()).find(part) == std::string::npos) {
            std::fprintf(stderr, "expected '%s', got '%s'\n", part.c_str(), e.what());
            assert(false);
        }
        return;
    }
    std::fprintf(stderr, "expected an error with '%s'\n", part.c_str());
    assert(false);
}

chunkdb::scram::Verifier VerifierOf(const std::string& password) {
    return chunkdb::scram::MakeVerifier(password, std::vector<std::uint8_t>(16, 0x11), 4096);
}

constexpr std::array<std::uint8_t, 32> kSecret{1, 2, 3};

void TestFirstAdministrator() {
    chunkdb::test::ScopedTempDir dir("chunkdb-user-registry-first");
    ExpectInvalid([&] { UserRegistry registry(dir.path(), std::nullopt, kSecret); }, "has no users");
    ExpectInvalid(
        [&] { UserRegistry registry(dir.path(), std::make_pair(std::string("Admin"), VerifierOf("x")), kSecret); },
        "a user name is");
    {
        UserRegistry registry(dir.path(), std::make_pair(std::string("admin"), VerifierOf("secret")), kSecret);
        const auto admin = registry.Find("admin");
        assert(admin.has_value() && admin->manages_users && chunkdb::RightOn(*admin, "anything") == Right::kAdmin);
        assert(admin->verifier == VerifierOf("secret"));
    }
    // A later start reads the file; the first-start settings are not used.
    UserRegistry reopened(dir.path(), std::make_pair(std::string("other"), VerifierOf("x")), kSecret);
    assert(reopened.Find("admin").has_value() && !reopened.Find("other").has_value());
    assert(reopened.Snapshot().secret == kSecret);
}

// The verifier of an unknown user is shaped like those of the users that
// exist, and follows them when they change.
void TestDecoyFollowsUsers() {
    chunkdb::test::ScopedTempDir dir("chunkdb-user-registry-decoy");
    const auto strong = chunkdb::scram::MakeVerifier("secret", std::vector<std::uint8_t>(32, 0x22), 5000U);
    UserRegistry registry(dir.path(), std::make_pair(std::string("admin"), strong), kSecret);
    const auto decoy = registry.DecoyVerifier("ghost");
    assert(decoy.iterations == 5000U && decoy.salt.size() == 32U && decoy == registry.DecoyVerifier("ghost"));
    registry.SetVerifier("admin", VerifierOf("secret"));
    const auto plain = registry.DecoyVerifier("ghost");
    assert(plain.iterations == 4096U && plain.salt.size() == 16U);
}

void TestChanges() {
    chunkdb::test::ScopedTempDir dir("chunkdb-user-registry-changes");
    UserRegistry registry(dir.path(), std::make_pair(std::string("admin"), VerifierOf("secret")), kSecret);
    const auto before = registry.Generation();
    registry.Create("bot", VerifierOf("hunter2"), false);
    assert(registry.Generation() > before);
    const auto unchanged = registry.Generation();
    ExpectInvalid([&] { registry.Create("bot", VerifierOf("x"), false); }, "already exists");
    assert(registry.Generation() == unchanged);  // a refused change is not one
    ExpectInvalid([&] { registry.Create("bot", VerifierOf("x"), false); }, "already exists");
    ExpectInvalid([&] { registry.Create("no space", VerifierOf("x"), false); }, "a user name is");
    ExpectInvalid([&] { registry.Drop("ghost"); }, "does not exist");

    registry.Grant("bot", "world", Right::kWrite);
    registry.Grant("bot", "world", Right::kRead);  // a lower grant keeps the higher one
    assert(chunkdb::RightOn(*registry.Find("bot"), "world") == Right::kWrite);
    registry.Grant("bot", "*", Right::kRead);
    assert(chunkdb::RightOn(*registry.Find("bot"), "terrain") == Right::kRead);
    registry.Revoke("bot", "world", Right::kWrite);
    assert(chunkdb::RightOn(*registry.Find("bot"), "world") == Right::kRead);
    registry.Revoke("bot", "*", Right::kRead);
    registry.Revoke("bot", "world", Right::kRead);
    assert(!chunkdb::RightOn(*registry.Find("bot"), "world").has_value());

    registry.Grant("bot", "world", Right::kAdmin);
    registry.ForgetTable("world");
    assert(!chunkdb::RightOn(*registry.Find("bot"), "world").has_value());

    // Prefix grants and server rights stay through ForgetTable and a reopen.
    const auto monitor = static_cast<std::uint8_t>(chunkdb::ServerRight::kMonitor);
    registry.Grant("bot", "wor*", Right::kWrite);
    registry.Grant("bot", "*", std::nullopt, monitor);
    ExpectInvalid([&] { registry.Grant("bot", "_wor*", Right::kRead); }, "invalid table prefix");
    ExpectInvalid([&] { registry.Grant("bot", "world", std::nullopt, monitor); }, "granted ON *");
    registry.ForgetTable("world");
    assert(chunkdb::RightOn(*registry.Find("bot"), "world") == Right::kWrite);
    {
        UserRegistry reopened(dir.path(), std::nullopt, kSecret);
        const auto bot = reopened.Find("bot");
        assert(bot && chunkdb::RightOn(*bot, "worlds") == Right::kWrite && bot->server_rights == monitor);
        assert(*bot == *registry.Find("bot"));
    }
    registry.Revoke("bot", "wor*", Right::kRead);
    registry.Revoke("bot", "*", std::nullopt, monitor);
    assert(!chunkdb::RightOn(*registry.Find("bot"), "world").has_value() && registry.Find("bot")->server_rights == 0U);

    registry.SetVerifier("bot", VerifierOf("new"));
    assert(registry.Find("bot")->verifier == VerifierOf("new"));

    // Someone must always be able to manage users.
    ExpectInvalid([&] { registry.SetManagesUsers("admin", false); }, "the last user who manages users");
    ExpectInvalid([&] { registry.Drop("admin"); }, "the last user who manages users");
    registry.SetManagesUsers("bot", true);
    registry.SetManagesUsers("admin", false);
    registry.Drop("admin");

    // Every change reached the file.
    UserRegistry reopened(dir.path(), std::nullopt, kSecret);
    assert(reopened.Snapshot() == registry.Snapshot());
    assert(!reopened.Find("admin").has_value() && reopened.Find("bot")->manages_users);
}

void TestConditionalChanges() {
    chunkdb::test::ScopedTempDir dir("chunkdb-user-registry-conditional");
    UserRegistry registry(dir.path(), std::make_pair(std::string("admin"), VerifierOf("secret")), kSecret);
    registry.Create("bot", VerifierOf("original"), false, true);
    registry.Grant("bot", "world", Right::kWrite);
    const auto before = registry.Snapshot();
    const auto generation = registry.Generation();
    const auto bytes = chunkdb::LoadFile(dir.path() / chunkdb::kUsersFileName);
    bool converted = false;
    registry.Create("bot", [&]() -> chunkdb::scram::Verifier {
        converted = true;
        throw std::invalid_argument("invalid replacement verifier");
    }, true, true);
    registry.Drop("absent", true);
    assert(!converted && registry.Snapshot() == before && registry.Generation() == generation);
    assert(chunkdb::LoadFile(dir.path() / chunkdb::kUsersFileName) == bytes);
    ExpectInvalid([&] { registry.Create("bot", VerifierOf("replacement"), true); }, "already exists");
    ExpectInvalid([&] { registry.Drop("absent"); }, "does not exist");
    ExpectInvalid([&] { registry.Drop("admin", true); }, "last user");
    ExpectInvalid([&] { registry.Create("bad name", VerifierOf("x"), false, true); }, "a user name is");
    ExpectInvalid([&] { registry.Drop("bad name", true); }, "a user name is");
    ExpectInvalid([&] {
        registry.Create("new", []() -> chunkdb::scram::Verifier { throw std::invalid_argument("bad verifier"); }, false, true);
    }, "bad verifier");
    assert(!registry.Find("new") && registry.Generation() == generation);
    registry.Drop("bot", true);
    const auto dropped = registry.Generation();
    registry.Drop("bot", true);
    assert(registry.Generation() == dropped && !registry.Find("bot"));
    UserRegistry reopened(dir.path(), std::nullopt, kSecret);
    assert(reopened.Snapshot() == registry.Snapshot());
    auto health = std::make_shared<chunkdb::MigrationHealth>();
    registry.SetMigrationHealth(health);
    health->failed.store(true);
    for (const auto& action : std::vector<std::function<void()>>{
             [&] { registry.Create("admin", VerifierOf("x"), false, true); },
             [&] { registry.Drop("absent", true); }}) {
        bool rejected = false;
        try { action(); }
        catch (const chunkdb::MigrationRecoveryRequiredError&) { rejected = true; }
        assert(rejected);
    }
}

void TestConcurrentConditionalCreate() {
    chunkdb::test::ScopedTempDir dir("chunkdb-user-registry-conditional-concurrent");
    UserRegistry registry(dir.path(), std::make_pair(std::string("admin"), VerifierOf("secret")), kSecret);
    const auto generation = registry.Generation();
    const std::array verifiers{VerifierOf("first"), VerifierOf("second")};
    std::atomic<unsigned> conversions{0U};
    std::barrier start(3);
    std::array<std::exception_ptr, 2> errors;
    std::array<std::thread, 2> threads;
    for (std::size_t i = 0U; i < threads.size(); ++i) {
        threads[i] = std::thread([&, i] {
            start.arrive_and_wait();
            try {
                registry.Create("bot", [&] {
                    conversions.fetch_add(1U);
                    return verifiers[i];
                }, i == 1U, true);
            } catch (const std::exception&) { errors[i] = std::current_exception(); }
        });
    }
    start.arrive_and_wait();
    for (auto& thread : threads) thread.join();
    for (const auto& error : errors) if (error) std::rethrow_exception(error);
    assert(conversions.load() == 1U && registry.Generation() == generation + 1U);
    const auto bot = registry.Find("bot");
    assert(bot && bot->verifier == verifiers[bot->manages_users ? 1U : 0U]);
    assert(registry.Snapshot().users.size() == 2U);
    UserRegistry reopened(dir.path(), std::nullopt, kSecret);
    assert(reopened.Snapshot() == registry.Snapshot());
}

// The offline reset writes a new verifier only, and refuses while another
// process holds the directory.
void TestResetPassword() {
    chunkdb::test::ScopedTempDir dir("chunkdb-user-registry-reset");
    ExpectInvalid([&] { chunkdb::ResetPassword(dir.path(), "admin", "new"); }, "has no users");
    {
        UserRegistry registry(dir.path(), std::make_pair(std::string("admin"), VerifierOf("old")), kSecret);
        registry.Grant("admin", "world", Right::kRead);
    }
    ExpectInvalid([&] { chunkdb::ResetPassword(dir.path(), "ghost", "new"); }, "does not exist");
    ExpectInvalid([&] { chunkdb::ResetPassword(dir.path(), "admin", ""); }, "empty");
    chunkdb::ResetPassword(dir.path(), "admin", "new");
    UserRegistry reopened(dir.path(), std::nullopt, kSecret);
    const auto admin = reopened.Find("admin");
    assert(admin.has_value() && !(admin->verifier == VerifierOf("old")) && admin->manages_users);
    assert(admin->grants.at("world") == Right::kRead);
    {
        const auto held = chunkdb::AcquireWriterLock(dir.path(), chunkdb::AccessMode::kReadWrite, false);
        bool refused = false;
        try {
            chunkdb::ResetPassword(dir.path(), "admin", "again");
        } catch (const std::exception&) {
            refused = true;
        }
        assert(refused);
    }
}

void TestResetPasswordRecoversMigration() {
    using namespace chunkdb;
    using namespace chunkdb::migration_test;
    for (const auto* statement : {"GRANT WRITE ON realm TO limited", "REVOKE READ ON realm FROM limited", "DROP TABLE realm"}) {
        test::ScopedTempDir dir("chunkdb-user-reset-pending-migration");
        {
            Engine e(dir.path(), true);
            Reply(e.Run(kCreate), "+OK\r\n");
            e.users->Create("limited", VerifierOf("old"), false);
            e.users->Grant("limited", "realm", Right::kRead);
            txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_MIGRATION_AFTER_DECISION_FAIL_ONCE", "1");
            Error(e.Run(std::string("MIGRATE 'pending' ") + statement), "OUTCOME_UNKNOWN");
        }
        assert(ReadMigrationJournal(dir.path()));
        ResetPassword(dir.path(), "limited", "new-password");
        assert(!ReadMigrationJournal(dir.path()));
        auto catalog = std::make_shared<TableCatalog>(Config(dir.path()));
        auto users = std::make_shared<UserRegistry>(dir.path(), std::nullopt, kSecret);
        CommandEngine engine(EngineConfig{.require_auth = true, .users = users}, catalog);
        SessionState session;
        assert(test::LoginOnEngine(engine, session, "limited", "new-password").front() == '%');
        assert(catalog->Migrations().size() == 1U);
        const auto limited = users->Find("limited");
        if (std::string_view(statement).starts_with("GRANT")) assert(limited->grants.at("realm") == Right::kWrite);
        else assert(!limited->grants.contains("realm"));
        assert(static_cast<bool>(catalog->Find("realm")) == !std::string_view(statement).starts_with("DROP"));
    }
    test::ScopedTempDir bad("chunkdb-user-reset-bad-pending-migration");
    {
        Engine e(bad.path(), true);
        txn_test::ScopedEnv failure("CHUNKDB_FAILPOINT_MIGRATION_AFTER_DECISION_FAIL_ONCE", "1");
        Error(e.Run("MIGRATE 'pending' GRANT READ ON realm TO admin"), "OUTCOME_UNKNOWN");
    }
    auto bytes = LoadFile(bad.path()/kMigrationPendingFileName); bytes.back() ^= 1U;
    AtomicWrite(bad.path()/kMigrationPendingFileName, bytes, true, true);
    const auto users_before = LoadFile(bad.path()/kUsersFileName);
    bool rejected = false;
    try { ResetPassword(bad.path(), "admin", "new-password"); } catch (const std::exception&) { rejected = true; }
    assert(rejected && LoadFile(bad.path()/kUsersFileName) == users_before);
}

void TestCachedReadRightFollowsGrants() {
    using namespace chunkdb;
    using namespace chunkdb::migration_test;
    test::ScopedTempDir dir("chunkdb-cached-read-right");
    Engine e(dir.path(), true);
    Reply(e.Run(kCreate), "+OK\r\n");
    Reply(e.Run("CREATE TABLE hidden (v u16 REQUIRED) CHUNK 2 x 2 LARGE 1 x 1"), "+OK\r\n");
    e.users->Create("reader", VerifierOf("secret"), false);
    e.users->Grant("reader", "rea*", Right::kRead);
    SessionState reader;
    assert(test::LoginOnEngine(*e.engine, reader, "reader", "secret").starts_with("%"));
    const auto read = [&](std::string_view line) { return e.engine->Execute(reader, line); };
    Reply(read("GET BLOCK 0 0 FROM realm"), "_\r\n");
    Reply(read("GET CHUNK 0 0 FROM realm"), "_\r\n");
    Error(read("GET BLOCK 0 0 FROM hidden"), "NO_TABLE");
    Reply(read("GET BLOCK 0 0 FROM realm"), "_\r\n");
    e.users->Revoke("reader", "rea*", Right::kRead);
    Error(read("GET BLOCK 0 0 FROM realm"), "NO_TABLE");
    e.users->Grant("reader", "realm", Right::kRead);
    Reply(read("GET BLOCK 0 0 FROM realm"), "_\r\n");
}

void TestFormatRefusalPrecedesBookkeeping() {
    using namespace chunkdb;
    test::ScopedTempDir dir("chunkdb-users-admission");
    { TableCatalog catalog(migration_test::Config(dir.path())); }
    auto record = EncodeUsers(Users{});
    const auto seal = [](std::vector<std::uint8_t>& bytes) {
        const auto crc = Crc32(bytes.data(), bytes.size() - 4U);
        for (std::size_t i = 0; i < 4U; ++i)
            bytes[bytes.size() - 4U + i] = static_cast<std::uint8_t>(crc >> (8U * i));
    };
    const auto snapshot = [&] {
        using Entry = std::tuple<std::vector<std::uint8_t>, std::filesystem::perms,
            std::filesystem::file_time_type>;
        std::map<std::string, Entry> result;
        result.emplace("", Entry{{}, std::filesystem::status(dir.path()).permissions(),
            std::filesystem::last_write_time(dir.path())});
        for (const auto& item : std::filesystem::recursive_directory_iterator(dir.path())) {
            result.emplace(item.path().lexically_relative(dir.path()).generic_string(),
                Entry{item.is_regular_file() ? LoadFile(item.path()) : std::vector<std::uint8_t>{},
                    item.status().permissions(), std::filesystem::last_write_time(item.path())});
        }
        return result;
    };
    for (const auto version : {1U, 4U}) {
        auto unsupported = record;
        unsupported[4] = static_cast<std::uint8_t>(version);
        seal(unsupported);
        AtomicWrite(dir.path() / kUsersFileName, unsupported, true, true);
        const auto before = snapshot();
        const auto reason = version == 1U ? "recreate" : "does not read";
        ExpectInvalid([&] { TableCatalog catalog(migration_test::Config(dir.path())); }, reason);
        assert(snapshot() == before);
        ExpectInvalid([&] { ResetPassword(dir.path(), "admin", "new"); }, reason);
        assert(snapshot() == before);
    }
    auto damaged = record;
    damaged.back() ^= 1U;
    AtomicWrite(dir.path() / kUsersFileName, damaged, true, true);
    const auto before = snapshot();
    ExpectInvalid([&] { TableCatalog catalog(migration_test::Config(dir.path())); }, "checksum");
    assert(snapshot() == before);
    ExpectInvalid([&] { ResetPassword(dir.path(), "admin", "new"); }, "checksum");
    assert(snapshot() == before);

    const auto missing = dir.path() / "not-created";
    ExpectInvalid([&] { UserRegistry registry(missing, std::nullopt, kSecret); }, "has no users");
    assert(!std::filesystem::exists(missing));
    const auto independent = dir.path() / "independent-catalog";
    { TableCatalog catalog(migration_test::Config(independent)); }
    assert(std::filesystem::exists(independent) && !ReadUsersFile(independent));
}

class UserPublicationPause : public chunkdb::MigrationTestHook {
  public:
    void Run(Point point, std::string_view) override {
        if (point != Point::kBeforeUserPublication) return;
        entered_.set_value();
        released_.get_future().wait();
    }
    void Wait() {
        assert(entered_.get_future().wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    }
    void Release() { released_.set_value(); }
  private:
    std::promise<void> entered_, released_;
};

void TestPublishedReadsDoNotWaitForWriter() {
    chunkdb::test::ScopedTempDir dir("chunkdb-published-user-view");
    const auto original = VerifierOf("original");
    const auto replacement = VerifierOf("replacement");
    UserRegistry registry(dir.path(), std::make_pair(std::string("admin"), original), kSecret);
    UserPublicationPause pause;
    registry.SetMigrationTestHook(&pause);
    auto update = std::async(std::launch::async, [&] { registry.SetVerifier("admin", replacement); });
    pause.Wait();
    auto read = std::async(std::launch::async, [&] {
        assert(registry.Find("admin")->verifier == original);
        assert(registry.Secret() == kSecret);
        assert(registry.Snapshot().users.at("admin").verifier == original);
    });
    assert(read.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    read.get();
    assert(chunkdb::ReadUsersFile(dir.path())->users.at("admin").verifier == replacement);
    pause.Release();
    assert(update.wait_for(std::chrono::seconds(10)) == std::future_status::ready);
    update.get();
    assert(registry.Find("admin")->verifier == replacement);
    registry.SetMigrationTestHook(nullptr);
}

void ExpectDiverged(const std::function<void()>& action, const std::string& part) {
    std::string error;
    try { action(); }
    catch (const std::runtime_error& e) { error = e.what(); }
    if (error.find(part) == std::string::npos || error.empty()) {
        std::fprintf(stderr, "expected '%s', got '%s'\n", part.c_str(), error.c_str());
        assert(false);
    }
}

using FileBytes = std::vector<std::uint8_t>;

FileBytes UsersBytes(const chunkdb::test::ScopedTempDir& dir) {
    return chunkdb::LoadFile(dir.path() / chunkdb::kUsersFileName);
}

// A log entry holds these bytes and digests cover them, so they never change.
void TestUserRecordBytes() {
    using namespace chunkdb;
    User user;
    user.verifier.iterations = 4096U;
    user.verifier.salt.assign(16U, 0x5aU);
    user.manages_users = true;
    user.requires_channel_binding = true;
    user.grants = {{"world", Right::kWrite}, {"*", Right::kAdmin}};
    user.max_connections = 5U;
    user.statements_per_sec = 6U;
    user.prefix_grants = {{"w", Right::kRead}};
    user.server_rights = kKnownServerRights;
    user.verifier.stored_key.fill(0x11U);
    user.verifier.server_key.fill(0x22U);
    user.added_verifier = user.verifier;
    user.added_verifier->stored_key.fill(0x33U);
    user.added_verifier->server_key.fill(0x44U);

    FileBytes expected;
    expected.reserve(256U);
    const auto fill = [&](std::size_t count, std::uint8_t value) { expected.insert(expected.end(), count, value); };
    const auto put = [&](std::initializer_list<std::uint8_t> bytes) { expected.insert(expected.end(), bytes); };
    put({0x1fU, 0x00U, 0x10U, 0x00U, 0x00U, 0x10U, 0x00U});
    fill(16U, 0x5aU);
    fill(32U, 0x11U);
    fill(32U, 0x22U);
    put({1U});
    fill(32U, 0x33U);
    fill(32U, 0x44U);
    put({3U, 0U, 0U, 0U});
    put({1U, 0U, '*', 3U});
    put({5U, 0U, 'w', 'o', 'r', 'l', 'd', 2U});
    put({2U, 0U, 'w', '*', 1U});
    put({5U, 0U, 0U, 0U, 0U, 0U, 0U, 0U});
    put({6U, 0U, 0U, 0U, 0U, 0U, 0U, 0U});
    assert(EncodeUserRecord("bot", user) == expected);
    assert(DecodeUserRecord("bot", expected) == user);

    // The file holds the same bytes after the name.
    Users users;
    users.users["bot"] = user;
    const auto file = EncodeUsers(users);
    constexpr std::size_t kRecordAt = 4U + 4U + 32U + 4U + 2U + 3U;
    assert(file.size() == kRecordAt + expected.size() + 4U);
    assert(std::equal(expected.begin(), expected.end(), file.begin() + static_cast<std::ptrdiff_t>(kRecordAt)));

    for (std::size_t size = 0U; size < expected.size(); ++size) {
        const FileBytes cut(expected.begin(), expected.begin() + static_cast<std::ptrdiff_t>(size));
        ExpectInvalid([&] { (void)DecodeUserRecord("bot", cut); }, "truncated");
    }
    auto damaged = expected;
    damaged.push_back(0U);
    ExpectInvalid([&] { (void)DecodeUserRecord("bot", damaged); }, "bytes after it");
    damaged = expected;
    damaged[0] |= 0x20U;
    ExpectInvalid([&] { (void)DecodeUserRecord("bot", damaged); }, "unknown flags");
    ExpectInvalid([&] { (void)DecodeUserRecord("Bot", expected); }, "invalid user name");
    user.statements_per_sec = kMaxUserStatementsPerSecond + 1U;
    ExpectInvalid([&] { (void)EncodeUserRecord("bot", user); }, "statements_per_sec");
}

void TestUsersPatch() {
    using namespace chunkdb;
    Users before;
    before.secret = kSecret;
    before.users["admin"] = User{.verifier = VerifierOf("admin"), .manages_users = true, .grants = {{"*", Right::kAdmin}}};
    before.users["bot"] = User{.verifier = VerifierOf("bot"), .grants = {{"world", Right::kRead}}};
    before.users["gone"] = User{.verifier = VerifierOf("gone"), .grants = {}};
    auto after = before;
    after.users.erase("gone");
    after.users.at("bot").grants.clear();
    after.users["added"] = User{.verifier = VerifierOf("added"), .grants = {}};
    const auto old_image = EncodeUsers(before);
    const auto new_image = EncodeUsers(after);

    const auto patch = MakeUsersPatch(old_image, before, new_image, after);
    assert(patch.before == crypto::Sha256Of(old_image) && patch.after == crypto::Sha256Of(new_image));
    assert(patch.users.size() == 3U);
    assert(patch.users[0].name == "added" && patch.users[0].record == EncodeUserRecord("added", after.users.at("added")));
    assert(patch.users[1].name == "bot" && patch.users[1].record == EncodeUserRecord("bot", after.users.at("bot")));
    assert(patch.users[2].name == "gone" && patch.users[2].record.empty());
    const auto patched = ApplyUsersPatch(old_image, patch);
    assert(patched && patched->users == after && patched->image == new_image);
    assert(!ApplyUsersPatch(new_image, patch));
    const auto back = ApplyUsersPatch(new_image, MakeUsersPatch(new_image, after, old_image, before));
    assert(back && back->image == old_image);

    // Users that are not the ones of the change, or do not become them.
    auto other = before;
    other.users.at("admin").max_connections = 1U;
    ExpectDiverged([&] { (void)ApplyUsersPatch(EncodeUsers(other), patch); }, "not the file");
    auto wrong = patch;
    wrong.users.pop_back();
    ExpectDiverged([&] { (void)ApplyUsersPatch(old_image, wrong); }, "another chunkdb.users");
    wrong = patch;
    std::swap(wrong.users[0], wrong.users[1]);
    ExpectInvalid([&] { (void)ApplyUsersPatch(old_image, wrong); }, "out of order");
    wrong = patch;
    wrong.users[1] = wrong.users[0];
    ExpectInvalid([&] { (void)ApplyUsersPatch(old_image, wrong); }, "out of order");
    wrong = patch;
    wrong.users[2].name = "zero";
    ExpectInvalid([&] { (void)ApplyUsersPatch(old_image, wrong); }, "does not exist");
    wrong = patch;
    wrong.users[1].record.pop_back();
    ExpectInvalid([&] { (void)ApplyUsersPatch(old_image, wrong); }, "truncated");
    other = after;
    other.secret[0] ^= 1U;
    ExpectInvalid([&] { (void)MakeUsersPatch(old_image, before, EncodeUsers(other), other); }, "secret");

    // The digest before covers the file as it is, also in version 2, which
    // the change replaces by version 3.
    Users one;
    one.users["bot"] = User{.verifier = VerifierOf("bot"), .grants = {}};
    auto version2 = EncodeUsers(one);
    constexpr std::size_t kAddedVerifierCountAt = 4U + 4U + 32U + 4U + 2U + 3U + 1U + 4U + 2U + 16U + 64U;
    assert(version2[kAddedVerifierCountAt] == 0U);
    version2.erase(version2.begin() + static_cast<std::ptrdiff_t>(kAddedVerifierCountAt));
    version2[4] = 2U;
    const auto crc = Crc32(version2.data(), version2.size() - 4U);
    for (std::size_t i = 0U; i < 4U; ++i)
        version2[version2.size() - 4U + i] = static_cast<std::uint8_t>(crc >> (8U * i));
    assert(DecodeUsers(version2) == one);
    test::ScopedTempDir dir("chunkdb-users-patch-version2");
    AtomicWrite(dir.path() / kUsersFileName, version2, true, true);
    UserRegistry registry(dir.path(), std::nullopt, kSecret);
    UsersPatch taken;
    registry.SetDecide([&](const UsersPatch& change) { taken = change; });
    registry.Grant("bot", "world", Right::kRead);
    assert(taken.before == crypto::Sha256Of(version2) && taken.users.size() == 1U);
    const auto upgraded = ApplyUsersPatch(version2, taken);
    assert(upgraded && upgraded->image == UsersBytes(dir));
}

// A change is decided after everything that can refuse it, and before the
// file, the published users or a reader notices it.
void TestDecisionPrecedesChange() {
    using namespace chunkdb;
    test::ScopedTempDir dir("chunkdb-user-registry-decide");
    UserRegistry registry(dir.path(), std::make_pair(std::string("admin"), VerifierOf("secret")), kSecret);
    registry.Create("bot", VerifierOf("bot"), false);
    std::vector<UsersPatch> decided;
    registry.SetDecide([&](const UsersPatch& patch) {
        assert(patch.before == crypto::Sha256Of(UsersBytes(dir)));
        auto read = std::async(std::launch::async, [&] {
            return registry.Find("bot")->grants.empty() && registry.Rights()->users.at("bot").grants.empty();
        });
        assert(read.wait_for(std::chrono::seconds(10)) == std::future_status::ready && read.get());
        decided.push_back(patch);
    });
    int woken = 0;
    const auto listener = registry.OnChange([&] { ++woken; });
    registry.Grant("bot", "world", Right::kWrite);
    assert(decided.size() == 1U && decided[0].users.size() == 1U && decided[0].users[0].name == "bot");
    assert(DecodeUserRecord("bot", decided[0].users[0].record) == *registry.Find("bot"));
    assert(decided[0].after == crypto::Sha256Of(UsersBytes(dir)) && woken == 1);

    // Refused changes and those that change nothing are never decided.
    const auto generation = registry.Generation();
    ExpectInvalid([&] { registry.Drop("admin"); }, "last user");
    ExpectInvalid([&] { registry.Create("bot", VerifierOf("x"), false); }, "already exists");
    registry.Grant("bot", "world", Right::kRead);
    registry.Create("bot", VerifierOf("x"), false, true);
    assert(decided.size() == 1U && registry.Generation() == generation && woken == 1);

    // A decision that fails leaves everything as it was.
    const auto file = UsersBytes(dir);
    const auto users = registry.Snapshot();
    registry.SetDecide([](const UsersPatch&) { throw std::runtime_error("no quorum"); });
    ExpectDiverged([&] { registry.Drop("bot"); }, "no quorum");
    assert(UsersBytes(dir) == file && registry.Snapshot() == users && registry.Generation() == generation && woken == 1);

    // A file that something else changed has no digest to decide on.
    auto edited = users;
    edited.users.at("bot").max_connections = 9U;
    WriteUsersFile(dir.path(), edited);
    bool asked = false;
    registry.SetDecide([&](const UsersPatch&) { asked = true; });
    ExpectDiverged([&] { registry.Drop("bot"); }, "changed outside the server");
    assert(!asked && registry.Snapshot() == users && ReadUsersFile(dir.path()) == edited);
    WriteUsersFile(dir.path(), users);

    registry.SetDecide({});
    registry.Drop("bot");
    assert(!registry.Find("bot"));
}

// Makes a change that a log holds, as another member and a restart do.
void Follow(const std::filesystem::path& data_dir, UserRegistry* registry, const chunkdb::UsersPatch& patch) {
    chunkdb::DecidedUsersChange change(data_dir, registry);
    change.Plan(patch);
    change.Publish();
}

// Another member reaches the same file, byte for byte, from the changes alone.
void TestDecidedChangesFollow() {
    using namespace chunkdb;
    test::ScopedTempDir leader_dir("chunkdb-user-registry-leader");
    test::ScopedTempDir member_dir("chunkdb-user-registry-member");
    UserRegistry leader(leader_dir.path(), std::make_pair(std::string("admin"), VerifierOf("secret")), kSecret);
    test::ScopedTempDir closed_dir("chunkdb-user-registry-closed");
    AtomicWrite(member_dir.path() / kUsersFileName, UsersBytes(leader_dir), true, true);
    AtomicWrite(closed_dir.path() / kUsersFileName, UsersBytes(leader_dir), true, true);
    UserRegistry member(member_dir.path(), std::nullopt, kSecret);
    member.SetDecide([](const UsersPatch&) { assert(false); });
    std::vector<UsersPatch> log;
    leader.SetDecide([&](const UsersPatch& patch) { log.push_back(patch); });
    int woken = 0;
    const auto listener = member.OnChange([&] { ++woken; });

    const std::vector<std::function<void()>> changes{
        [&] { leader.Create("bot", VerifierOf("bot"), false); },
        [&] { leader.Grant("bot", "world", Right::kWrite); },
        [&] { leader.Grant("bot", "wor*", Right::kRead, 0U); },
        [&] { leader.Grant("bot", "*", std::nullopt, kKnownServerRights); },
        [&] { leader.Revoke("bot", "world", Right::kWrite); },
        [&] { leader.AddVerifier("bot", VerifierOf("next")); },
        [&] { leader.DropOldVerifier("bot"); },
        [&] { leader.SetLimits("bot", 3U, 4U); },
        [&] { leader.SetRequiresChannelBinding("bot", true); },
        [&] { leader.ForgetTable("world"); },
        [&] { leader.SetManagesUsers("bot", true); },
        [&] { leader.Drop("admin"); },
    };
    for (const auto& change : changes) {
        const auto count = log.size();
        change();
        assert(log.size() == count + 1U);
        Follow(member_dir.path(), &member, log.back());
        assert(UsersBytes(member_dir) == UsersBytes(leader_dir) && member.Snapshot() == leader.Snapshot());
        // A repeat, as after a restart, finds the change made.
        const auto generation = member.Generation();
        Follow(member_dir.path(), &member, log.back());
        assert(member.Generation() == generation);
        // A start has no registry yet.
        Follow(closed_dir.path(), nullptr, log.back());
        assert(UsersBytes(closed_dir) == UsersBytes(leader_dir));
        Follow(closed_dir.path(), nullptr, log.back());
        assert(UsersBytes(closed_dir) == UsersBytes(leader_dir));
    }
    assert(woken == static_cast<int>(changes.size()));

    const auto file = UsersBytes(member_dir);
    ExpectDiverged([&] { Follow(member_dir.path(), &member, log.front()); }, "not the file");
    ExpectDiverged([&] { Follow(closed_dir.path(), nullptr, log.front()); }, "not the file");
    assert(UsersBytes(member_dir) == file && member.Snapshot() == leader.Snapshot());
    UserRegistry read_only(member_dir.path(), std::nullopt, kSecret, true);
    ExpectInvalid([&] { Follow(member_dir.path(), &read_only, log.back()); }, "read-only");
}

// The decision stands when the file cannot follow it: the change is then
// made again from the same patch.
void TestDecidedChangeIsFinished() {
    using namespace chunkdb;
    test::ScopedTempDir dir("chunkdb-user-registry-finish");
    UserRegistry registry(dir.path(), std::make_pair(std::string("admin"), VerifierOf("secret")), kSecret);
    std::vector<UsersPatch> log;
    registry.SetDecide([&](const UsersPatch& patch) { log.push_back(patch); });
    const auto file = UsersBytes(dir);
    {
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_ATOMICWRITE_TEMP_WRITE_FAIL_ONCE", "1");
        bool failed = false;
        try { registry.Create("bot", VerifierOf("bot"), false); }
        catch (const std::exception&) { failed = true; }
        assert(failed);
    }
    assert(log.size() == 1U && UsersBytes(dir) == file && !registry.Find("bot"));
    Follow(dir.path(), &registry, log.back());
    assert(registry.Find("bot") && crypto::Sha256Of(UsersBytes(dir)) == log.back().after);

    {
        txn_test::ScopedEnv fail("CHUNKDB_FAILPOINT_FULL_SYNC_DIRECTORY_FAIL_ONCE", "1");
        bool unknown = false;
        try { registry.Drop("bot"); }
        catch (const UsersOutcomeUnknownError&) { unknown = true; }
        assert(unknown);
    }
    assert(log.size() == 2U && !registry.Find("bot"));
    // The repeat only confirms the file, with a directory sync.
    std::atomic<int> syncs{0};
    const auto data_dir = std::filesystem::weakly_canonical(dir.path());
    SetDirectorySyncObserverForTests([&](const std::filesystem::path& synced) {
        if (synced == data_dir) ++syncs;
    });
    Follow(dir.path(), &registry, log.back());
    assert(syncs == 1 && crypto::Sha256Of(UsersBytes(dir)) == log.back().after);
    // So does a start, which cannot know whether the file is durable.
    Follow(data_dir, nullptr, log.back());
    SetDirectorySyncObserverForTests({});
    assert(syncs == 2);
}

// The users that a change plans become visible only when it is published, and
// the registry waits for it.
void TestPlannedChangeKeepsOthersOut() {
    using namespace chunkdb;
    test::ScopedTempDir dir("chunkdb-user-registry-planned");
    UserRegistry registry(dir.path(), std::make_pair(std::string("admin"), VerifierOf("secret")), kSecret);
    registry.Create("bot", VerifierOf("bot"), false);
    registry.Grant("bot", "world", Right::kRead);
    const auto file = UsersBytes(dir);
    const auto forget = [](Users& users) { users.users.at("bot").grants.erase("world"); };
    std::future<void> grant;
    {
        DecidedUsersChange change(dir.path(), &registry);
        const auto patch = change.Plan(forget);
        assert(patch && patch->users.size() == 1U && patch->before == crypto::Sha256Of(file));
        assert(UsersBytes(dir) == file && !registry.Find("bot")->grants.empty());
        grant = std::async(std::launch::async, [&] { registry.Grant("bot", "other", Right::kRead); });
        change.Publish();
        assert(crypto::Sha256Of(UsersBytes(dir)) == patch->after && registry.Find("bot")->grants.empty());
        change.Publish();
    }
    grant.get();
    assert(registry.Find("bot")->grants.size() == 1U && registry.Find("bot")->grants.contains("other"));

    // Without Publish, or without a difference, nothing happens.
    const auto kept = UsersBytes(dir);
    {
        DecidedUsersChange change(dir.path(), &registry);
        assert(!change.Plan(forget));
        change.Publish();
    }
    {
        DecidedUsersChange change(dir.path(), &registry);
        assert(change.Plan([](Users& users) { users.users.erase("bot"); }));
    }
    assert(UsersBytes(dir) == kept && registry.Find("bot"));
}

// An installed directory brings other users under the registry of a running
// server. A connection stays with its user only if a verifier of it stayed.
void TestInstalledUsers() {
    using namespace chunkdb;
    test::ScopedTempDir dir("chunkdb-user-registry-installed");
    UserRegistry registry(dir.path(), std::make_pair(std::string("admin"), VerifierOf("secret")), kSecret);
    registry.Create("kept", VerifierOf("kept"), false);
    registry.Create("other", VerifierOf("before"), false);
    registry.Create("gone", VerifierOf("gone"), false);
    const auto connect = [&](const std::string& name) {
        return registry.AcquireConnection(*registry.AuthenticationSnapshot(name)).ticket;
    };
    const auto kept = connect("kept");
    const auto other = connect("other");
    const auto gone = connect("gone");
    int woken = 0;
    const auto listener = registry.OnChange([&] { ++woken; });
    registry.Reload();
    assert(woken == 0);

    auto installed = registry.Snapshot();
    installed.users.erase("gone");
    installed.users.at("kept").grants["world"] = Right::kRead;
    installed.users.at("kept").added_verifier = VerifierOf("next");
    installed.users.at("other") = User{.verifier = VerifierOf("after"), .manages_users = true, .grants = {}};
    WriteUsersFile(dir.path(), installed);
    registry.Reload();
    assert(woken == 1 && registry.Snapshot() == installed);
    assert(registry.FindForConnection("kept", kept)->grants.contains("world"));
    assert(!registry.FindForConnection("other", other) && !registry.FindForConnection("gone", gone));
    assert(registry.AdmitStatement(other).status == UserAdmissionStatus::kStale);
    assert(registry.FindForConnection("other", connect("other"))->manages_users);
}

}  // namespace

// A user keeps its incarnation through changes and gets a new one when
// created again; a check of READ for a watch notices both, and only those.
void TestIncarnations() {
    chunkdb::test::ScopedTempDir dir("chunkdb-user-registry-incarnations");
    const auto registry = std::make_shared<UserRegistry>(
        dir.path(), std::make_pair(std::string("admin"), VerifierOf("secret")), kSecret);
    registry->Create("bot", VerifierOf("first"), false);
    registry->Create("other", VerifierOf("other"), false);
    const auto first = registry->FindIncarnation("bot")->incarnation;
    registry->Grant("bot", "world", Right::kRead);
    assert(registry->FindIncarnation("bot")->incarnation == first);
    chunkdb::ReadRightCheck revoked(registry, "bot", first, "world", registry->Generation());
    chunkdb::ReadRightCheck dropped(registry, "bot", first, "world", registry->Generation());
    registry->Grant("other", "world", Right::kRead);
    registry->Revoke("bot", "world", Right::kWrite);
    assert(revoked.Check() == chunkdb::ReadRightCheck::State::kHeld);
    registry->Revoke("bot", "world", Right::kRead);
    assert(revoked.Check() == chunkdb::ReadRightCheck::State::kNoRight);
    registry->Grant("bot", "world", Right::kRead);
    assert(revoked.Check() == chunkdb::ReadRightCheck::State::kNoRight); // Lost for good.
    assert(dropped.Check() == chunkdb::ReadRightCheck::State::kHeld);

    registry->Drop("bot");
    assert(!registry->FindIncarnation("bot"));
    registry->Create("bot", VerifierOf("second"), false);
    registry->Grant("bot", "world", Right::kRead);
    const auto second = registry->FindIncarnation("bot")->incarnation;
    assert(second != first && dropped.Check() == chunkdb::ReadRightCheck::State::kNoUser);
    assert(!registry->SetOwnVerifier("bot", first, VerifierOf("taken")));
    assert(registry->Find("bot")->verifier == VerifierOf("second"));
    assert(registry->SetOwnVerifier("bot", second, VerifierOf("third")));
    assert(registry->Find("bot")->verifier == VerifierOf("third"));
}

int main() {
    TestFirstAdministrator();
    TestDecoyFollowsUsers();
    TestIncarnations();
    TestChanges();
    TestConditionalChanges();
    TestConcurrentConditionalCreate();
    TestResetPassword();
    TestResetPasswordRecoversMigration();
    TestCachedReadRightFollowsGrants();
    TestFormatRefusalPrecedesBookkeeping();
    TestPublishedReadsDoNotWaitForWriter();
    TestUserRecordBytes();
    TestUsersPatch();
    TestDecisionPrecedesChange();
    TestDecidedChangesFollow();
    TestDecidedChangeIsFinished();
    TestPlannedChangeKeepsOthersOut();
    TestInstalledUsers();
    return 0;
}
