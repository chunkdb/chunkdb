// chunkdb_admin set-administrator (docs/PASSWORD_RESET.md): one user of a stopped
// standalone directory gets a password and every right, and nothing else changes.

#include <algorithm>
#include <array>
#include <cassert>
#include <cstdint>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <iterator>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#ifndef _WIN32
#include <sys/wait.h>
#include <unistd.h>
#endif

#include "admin.hpp"
#include "backup_restore_test_utils.hpp"
#include "catalog_revision.hpp"
#include "chunkdb/engine.hpp"
#include "file_permissions.hpp"
#include "login_helpers.hpp"
#include "process_lock.hpp"
#include "replication_group.hpp"
#include "replication_test_members.hpp"
#include "user_registry.hpp"

namespace {

using namespace chunkdb;
using backup_test::Bytes;
using backup_test::Save;

constexpr std::string_view kPassword = "a-new-private-password";

bool Contains(const std::string& text, std::string_view part) { return text.find(part) != std::string::npos; }

std::string Text(const std::filesystem::path& path) {
    std::ifstream input(path, std::ios::binary);
    return {std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>()};
}

struct Tool {
    std::string admin;
    test::ScopedTempDir temporary{"chunkdb-set-administrator"};
    std::filesystem::path root = std::filesystem::canonical(temporary.path());
    std::filesystem::path data = root / "data";
    std::filesystem::path password_file = root / "new.password";

    explicit Tool(std::string executable) : admin(std::move(executable)) {
        std::ofstream(password_file, std::ios::binary) << kPassword << "\nnot the password\n";
        assert(std::filesystem::exists(password_file));
    }
    [[nodiscard]] CatalogConfig Config() const {
        CatalogConfig config;
        config.data_dir = data;
        return config;
    }
    // Whether the tool exits with `status`. Its output never has the password.
    [[nodiscard]] bool Exits(int status, const std::string& arguments, std::string* output) const {
        const auto log = root / "admin.log";
        std::string command = "\"" + admin + "\" --data-dir \"" + data.string() + "\" " + arguments + " > \"" + log.string() + "\" 2>&1";
#ifdef _WIN32
        command = "\"" + command + "\"";
        const int actual = std::system(command.c_str());
#else
        const int result = std::system(command.c_str());
        const int actual = WIFEXITED(result) ? WEXITSTATUS(result) : -1;
#endif
        *output = Text(log);
        if (actual != status) std::cerr << arguments << ": exit " << actual << " instead of " << status << "\n" << *output;
        assert(!Contains(*output, kPassword));
        return actual == status;
    }
    [[nodiscard]] std::string Set(const std::string& user) const {
        return "set-administrator " + user + " --password-file \"" + password_file.string() + "\"";
    }
    // The tool refuses the directory and leaves its users as they are.
    void Refuses(std::string_view reason) const {
        const auto users = Text(data / kUsersFileName);
        std::string output;
        assert(Exits(1, Set("operator"), &output));
        if (!Contains(output, reason)) std::cerr << "expected '" << reason << "' in: " << output;
        assert(Contains(output, reason));
        assert(Text(data / kUsersFileName) == users);
    }
    // The user logs in with the new password alone and has both rights.
    void ExpectAdministrator(const std::string& user) const {
        const auto catalog = std::make_shared<TableCatalog>(Config());
        const auto users = std::make_shared<UserRegistry>(data, std::nullopt, std::array<std::uint8_t, 32>{});
        CommandEngine engine(EngineConfig{.require_auth = true, .users = users}, catalog);
        SessionState refused;
        assert(test::LoginOnEngine(engine, refused, user, "another-password").starts_with("-ERR AUTH_FAILED"));
        SessionState session;
        assert(test::LoginOnEngine(engine, session, user, std::string(kPassword)).starts_with("%"));
        assert(RightOn(users->Find(user).value(), "a_future_table") == Right::kAdmin);
        // Needs MANAGES USERS.
        assert(engine.Execute(session, "GRANT READ ON world TO " + user + "\r\n") == "+OK\r\n");
    }
};

void CreatesOrReplaces(const std::string& admin) {
    const Tool tool(admin);
    { TableCatalog catalog(tool.Config()); }
    const auto salt = std::vector<std::uint8_t>(16U, 0x11U);
    {
        const auto users = test::MakeUsers(tool.data, "admin", "forgotten");
        users->Create("operator", scram::MakeVerifier("old", salt, scram::kMinIterations), false);
        users->AddVerifier("operator", scram::MakeVerifier("older", salt, scram::kMinIterations));
        users->Grant("operator", "world", Right::kWrite);
        users->Grant("operator", kEveryTable, std::nullopt, static_cast<std::uint8_t>(ServerRight::kMonitor));
        users->SetLimits("operator", 4U, 1000U);
    }
    // Consumers of the catalog must not resume at a revision without the change.
    CatalogRevisionRecord revision{.epoch = NewStoreId(), .revision = 7U};
    Save(tool.data / kCatalogRevisionFileName, EncodeCatalogRevision(revision));
    const auto before = ReadUsersFile(tool.data).value();
    std::string output;
    assert(tool.Exits(0, tool.Set("operator"), &output) && Contains(output, "administrator operator set"));
    revision.in_progress = true;
    assert(ReadCatalogRevision(tool.data) == revision);
    auto expected = before;
    auto& changed = expected.users.at("operator");
    const auto after = ReadUsersFile(tool.data).value();
    changed.verifier = after.users.at("operator").verifier;
    changed.added_verifier.reset();
    changed.manages_users = true;
    changed.grants[kEveryTable] = Right::kAdmin;
    assert(after == expected && !(changed.verifier == before.users.at("operator").verifier));
    assert(FileIsOwnerOnly(tool.data / kUsersFileName));

    assert(tool.Exits(0, tool.Set("newcomer"), &output) && Contains(output, "administrator newcomer set"));
    expected = after;
    auto& created = expected.users["newcomer"];
    created.verifier = ReadUsersFile(tool.data)->users.at("newcomer").verifier;
    created.manages_users = true;
    created.grants[kEveryTable] = Right::kAdmin;
    assert(ReadUsersFile(tool.data) == expected);
    for (const auto& entry : std::filesystem::recursive_directory_iterator(tool.data))
        if (entry.is_regular_file()) assert(!Contains(Text(entry.path()), kPassword));
    tool.ExpectAdministrator("operator");
    tool.ExpectAdministrator("newcomer");
}

// A restored directory has the users of its backup, which nobody here may know,
// or none at all.
void WorksAfterRestore(const std::string& admin) {
    const Tool tool(admin);
    const backup_test::Fixture fixture;
    RestoreBackup(fixture.backup, tool.data);
    std::string output;
    assert(tool.Exits(0, tool.Set("operator"), &output));
    tool.ExpectAdministrator("operator");

    const Tool without_users(admin);
    { TableCatalog catalog(without_users.Config()); }
    assert(!std::filesystem::exists(without_users.data / kUsersFileName));
    assert(without_users.Exits(0, without_users.Set("operator"), &output));
    const auto users = ReadUsersFile(without_users.data).value();
    // The secret hides which users exist, so it must be random.
    const std::array<std::uint8_t, 32> zero{};
    assert(users.users.size() == 1U && users.secret != zero);
    without_users.ExpectAdministrator("operator");
}

void RefusesOtherDirectories(const std::string& admin) {
    {
        const Tool tool(admin);
        assert(std::filesystem::create_directory(tool.data));
        tool.Refuses("is not a chunkdb data directory");
        assert(std::filesystem::is_empty(tool.data));
    }
    {
        const Tool tool(admin);
        { TableCatalog catalog(tool.Config()); }
        (void)test::MakeUsers(tool.data, "admin", "secret");
        const TableCatalog running(tool.Config());
        tool.Refuses("chunkdb_admin: ");
    }
    {
        const Tool tool(admin);
        const backup_test::Fixture fixture;
        std::filesystem::copy(fixture.backup, tool.data, std::filesystem::copy_options::recursive);
        tool.Refuses("backup or incomplete restore directory cannot be opened");
        assert(backup_test::Verify(tool.data).errors == 0U);
    }
    // A feature that this version can only read.
    {
        const Tool tool(admin);
        { TableCatalog catalog(tool.Config()); }
        (void)test::MakeUsers(tool.data, "admin", "secret");
        auto manifest = ReadDataDirManifest(tool.data).value();
        manifest.features.ro_compat |= 1U << 3U;
        Save(DataDirManifestPath(tool.data), SerializeDataDirManifest(manifest));
        tool.Refuses("can only be opened read-only");
    }
#ifndef _WIN32
    // Root writes to it all the same.
    if (::geteuid() != 0) {
        const Tool tool(admin);
        { TableCatalog catalog(tool.Config()); }
        (void)test::MakeUsers(tool.data, "admin", "secret");
        using std::filesystem::perms;
        std::filesystem::permissions(tool.data, perms::owner_read | perms::owner_exec);
        tool.Refuses("chunkdb_admin: ");
        std::filesystem::permissions(tool.data, perms::owner_all);
    }
#endif
}

void RefusesMember(const std::string& admin) {
    const Tool tool(admin);
    { TableCatalog catalog(tool.Config()); }
    (void)test::MakeUsers(tool.data, "admin", "secret");
    const auto roster = tool.root / "roster";
    std::ofstream(roster, std::ios::binary) << "group " << replication_test::kTestGroup << "\ngenesis "
        << PrintReplicationGenesis(tool.data) << "\nvoter a chunks://a.example:4242/\nvoter b chunks://b.example:4242/\n"
        << "voter c chunks://c.example:4242/\n";
    auto config = tool.Config();
    config.replication_bootstrap = roster;
    config.replication_member = "a";
    { TableCatalog member(config); }
    tool.Refuses("managed replication fences offline mutations");
}

void RefusesArguments(const std::string& admin) {
    const Tool tool(admin);
    { TableCatalog catalog(tool.Config()); }
    std::string output;
    // No form takes the password itself.
    assert(tool.Exits(2, "set-administrator operator", &output));
    assert(tool.Exits(2, "set-administrator operator secret-argument --password-file x", &output));
    assert(!Contains(output, "secret-argument"));
    assert(tool.Exits(1, tool.Set("Operator"), &output) && Contains(output, "a user name is"));
    assert(tool.Exits(1, "set-administrator operator --password-file missing.password", &output));
    std::ofstream(tool.password_file, std::ios::binary | std::ios::trunc) << "\n";
    assert(tool.Exits(1, tool.Set("operator"), &output));
    assert(!std::filesystem::exists(tool.data / kUsersFileName));
}

}  // namespace

int main(int argc, char** argv) {
    if (argc != 2) {
        std::cerr << "usage: " << argv[0] << " <chunkdb_admin>\n";
        return 2;
    }
    const auto admin = std::filesystem::absolute(argv[1]).string();
    CreatesOrReplaces(admin);
    WorksAfterRestore(admin);
    RefusesOtherDirectories(admin);
    RefusesMember(admin);
    RefusesArguments(admin);
    std::cout << "admin_set_administrator tests passed\n";
    return 0;
}
