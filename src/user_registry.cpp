#include "user_registry.hpp"

#include <algorithm>
#include <cctype>
#include <stdexcept>
#include <type_traits>
#include <utility>

#include "file_permissions.hpp"
#include "chunkdb/logging.hpp"
#include "checkpoint.hpp"

namespace chunkdb {

bool IsValidUserName(std::string_view name) noexcept {
    if (name.empty() || name.size() > 63U || !((name[0] >= 'a' && name[0] <= 'z') || name[0] == '_')) {
        return false;
    }
    return std::all_of(name.begin(), name.end(), [](char c) {
        return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_';
    });
}

namespace {

[[nodiscard]] bool ValidName(const std::string& name) noexcept {
    return IsValidUserName(name);
}

void RequireName(const std::string& name) {
    if (!ValidName(name)) {
        throw std::invalid_argument("a user name is [a-z_][a-z0-9_]*, at most 63 bytes: " + name);
    }
}

[[nodiscard]] User& Existing(Users& users, const std::string& name) {
    const auto found = users.users.find(name);
    if (found == users.users.end()) {
        throw std::invalid_argument("user " + name + " does not exist");
    }
    return found->second;
}

// The user logs in with `verifier` alone.
void ReplaceVerifiers(User& user, scram::Verifier verifier) {
    user.verifier = std::move(verifier);
    user.added_verifier.reset();
}

// Adds `verifier` as the second verifier of `user`; false, changing nothing,
// for a verifier the user already has, so a retry succeeds.
[[nodiscard]] bool AddTo(User& user, const std::string& name, scram::Verifier verifier) {
    if (HoldsVerifier(user, verifier)) return false;
    if (user.added_verifier.has_value()) {
        throw std::invalid_argument("user " + name + " already has two verifiers; DROP OLD VERIFIER first");
    }
    RequireAddableVerifier(user.verifier, verifier);
    user.added_verifier = std::move(verifier);
    return true;
}

// Makes the added verifier of `user` its only one; false, changing nothing,
// for a user with one verifier, so a retry succeeds.
[[nodiscard]] bool DropOld(User& user) {
    if (!user.added_verifier.has_value()) return false;
    user.verifier = std::move(*user.added_verifier);
    user.added_verifier.reset();
    return true;
}

void RequireUserManager(const Users& users) {
    if (std::none_of(users.users.begin(), users.users.end(), [](const auto& entry) { return entry.second.manages_users; })) {
        throw std::invalid_argument("the last user who manages users cannot be dropped or lose that right");
    }
}

}  // namespace

Users FirstUsers(const std::string& name, scram::Verifier verifier, const std::array<std::uint8_t, 32>& secret) {
    RequireName(name);
    Users created;
    created.secret = secret;
    created.users[name] = User{
        .verifier = std::move(verifier),
        .manages_users = true,
        .grants = {{kEveryTable, Right::kAdmin}},
    };
    return created;
}

UserRegistry::UserRegistry(Users users) : read_only_(true), users_(std::move(users)) {
    Publish(PreparePublication(std::make_shared<const Users>(users_)));
}

UserRegistry::UserRegistry(std::filesystem::path data_dir, Users first)
    : data_dir_(std::filesystem::weakly_canonical(data_dir)), read_only_(false), without_file_(true),
      users_(std::move(first)) {
    Publish(PreparePublication(std::make_shared<const Users>(users_)));
}

UserRegistry::UserRegistry(
    std::filesystem::path data_dir,
    std::optional<std::pair<std::string, scram::Verifier>> first_admin,
    const std::array<std::uint8_t, 32>& secret,
    bool read_only,
    UserAdmissionClock admission_clock)
    : data_dir_(std::filesystem::weakly_canonical(data_dir)), read_only_(read_only),
      admission_clock_(std::move(admission_clock)) {
    const auto users_path = data_dir_ / kUsersFileName;
    // Refuse unsupported records before changing permissions or bookkeeping.
    auto existing = ReadUsersFile(data_dir_);
    if (read_only_) {
        if (std::filesystem::exists(users_path) && !FileIsOwnerOnly(users_path)) {
            LogMessage(LogLevel::kWarn, LogComponent::kStore,
                "users file is not owner-only; read-only mode leaves its permissions as they are",
                {{"path", users_path.string()}});
        }
    } else if (std::filesystem::exists(users_path) && RestrictFileToOwner(users_path)) {
        LogMessage(LogLevel::kInfo, LogComponent::kStore, "restricted users file to owner-only access",
            {{"path", users_path.string()}});
    }
    if (existing.has_value()) {
        if (!read_only_) SyncDirectoryPath(data_dir_);
        users_ = std::move(*existing);
        Publish(PreparePublication(std::make_shared<const Users>(users_)));
        return;
    }
    if (read_only_) {
        throw std::invalid_argument("the data directory has no users, and a read-only registry creates none");
    }
    if (!first_admin.has_value()) {
        throw std::invalid_argument(
            "the data directory has no users: set CHUNKDB_ADMIN_USER and CHUNKDB_ADMIN_PASSWORD (or "
            "--admin-user and --admin-password-file) for the first start, or run with --auth none");
    }
    auto created = FirstUsers(first_admin->first, std::move(first_admin->second), secret);
    auto published = PreparePublication(std::make_shared<const Users>(created));
    WriteUsersFile(data_dir_, created);
    users_ = std::move(created);
    Publish(std::move(published));
}

UserRegistry::Wakes::~Wakes() {
    if (!changed_ || registry_ == nullptr) return;
    // Outside the registry lock: a callback that drops the last owner of
    // what it wakes destroys it here, not under that lock.
    std::lock_guard lock(registry_->listeners_mutex_);
    std::erase_if(registry_->listeners_, [](const auto& listener) {
        const auto wake = listener.lock();
        if (wake) (*wake)();
        return !wake;
    });
}

std::shared_ptr<const UserRegistry::RightsView> UserRegistry::Rights() const {
    std::lock_guard lock(rights_mutex_);
    return rights_;
}

std::shared_ptr<const std::function<void()>> UserRegistry::OnChange(std::function<void()> wake) {
    auto handle = std::make_shared<const std::function<void()>>(std::move(wake));
    std::lock_guard lock(listeners_mutex_);
    listeners_.push_back(handle);
    return handle;
}

void UserRegistry::SetMigrationHealth(std::shared_ptr<MigrationHealth> health) {
    Wakes wakes(this);
    std::lock_guard lock(mutex_);
    health->Check();
    if (without_file_.load()) {
        migration_health_ = std::move(health);
        return;
    }
    ConfirmPublication();
    const auto stored = ReadUsersFile(data_dir_);
    if (!stored) throw std::runtime_error("users file disappeared while binding the catalog");
    if (users_ != *stored) {
        CommitPublication(*stored, PreparePublication(std::make_shared<const Users>(*stored)), wakes);
    }
    migration_health_ = std::move(health);
}

// Moving what was prepared allocates nothing and cannot throw.
static_assert(std::is_nothrow_move_assignable_v<Users>);
static_assert(std::is_nothrow_move_constructible_v<Users>);
static_assert(std::is_nothrow_move_constructible_v<UserPublication>);

void UserRegistry::CommitPublication(Users next, UserPublication publication, Wakes& wakes) noexcept {
    users_ = std::move(next);
    Publish(std::move(publication));
    // The view is published before the generation moves: a reader that sees
    // the new generation reads a view at least that new.
    generation_.fetch_add(1, std::memory_order_acq_rel);
    wakes.changed_ = true;
}

std::optional<User> UserRegistry::Find(const std::string& name) const {
    const auto published = Published();
    const auto found = published->users.find(name);
    if (found == published->users.end()) {
        return std::nullopt;
    }
    return found->second;
}

std::optional<UserRegistry::Incarnated> UserRegistry::FindIncarnation(const std::string& name) const {
    std::shared_ptr<const Users> users;
    std::uint64_t incarnation = 0U;
    {
        std::lock_guard lock(published_mutex_);
        const auto found = admissions_->find(name);
        if (found == admissions_->end()) return std::nullopt;
        incarnation = found->second.state->incarnation;
        users = published_;
    }
    return Incarnated{.user = users->users.at(name), .incarnation = incarnation};
}

Users UserRegistry::Snapshot() const {
    return *Published();
}

std::array<std::uint8_t, 32> UserRegistry::Secret() const {
    return Published()->secret;
}

scram::Verifier UserRegistry::DecoyVerifier(std::string_view name) const {
    std::shared_ptr<const Users> users;
    std::shared_ptr<const std::vector<scram::VerifierShape>> shapes;
    {
        std::lock_guard lock(published_mutex_);
        users = published_;
        shapes = shapes_;
    }
    return scram::DecoyVerifier(users->secret, name, *shapes);
}

std::shared_ptr<const Users> UserRegistry::Published() const {
    std::lock_guard lock(published_mutex_);
    return published_;
}

void UserRegistry::ConfirmPublication() {
    if (!publication_unknown_) return;
    // Republish the visible bytes from memory so the directory sync
    // covers a fresh replacement.
    try { WriteUsersFile(data_dir_, users_); }
    catch (const std::exception&) { std::rethrow_exception(publication_unknown_); }
    publication_unknown_ = nullptr;
}

void UserRegistry::CheckWritable() const {
    if (read_only_) {
        throw std::invalid_argument("users cannot change: the data directory is open read-only");
    }
    if (without_file_.load())
        throw std::invalid_argument("users cannot change: this member has no copy of its group's directory yet");
}

std::vector<std::uint8_t> UserRegistry::CurrentImage() const {
    auto image = ReadUsersFileImage(data_dir_);
    if (!image) throw std::runtime_error("chunkdb.users disappeared from the data directory");
    // The digest of a file that something else changed would not stand for
    // the users that the change was planned on.
    if (DecodeUsers(*image) != users_) throw std::runtime_error("chunkdb.users was changed outside the server");
    return std::move(*image);
}

UserRegistry::Planned UserRegistry::Plan(Users next, std::vector<std::uint8_t> image) const {
    Planned planned{.next = std::move(next), .image = std::move(image), .publication = {}, .unknown = {}};
    planned.publication = PreparePublication(std::make_shared<const Users>(planned.next));
    // Allocate an exact outcome error before replacement can become visible.
    try { throw UsersOutcomeUnknownError("users record replacement is visible, but its durability could not be confirmed"); }
    catch (const UsersOutcomeUnknownError&) { planned.unknown = std::current_exception(); }
    return planned;
}

void UserRegistry::WriteAndPublish(Planned planned, Wakes& wakes) {
    bool replaced = false;
    try { WriteUsersFileImage(data_dir_, planned.image, &replaced); }
    catch (const std::exception&) {
        if (!replaced) throw;
        CommitPublication(std::move(planned.next), std::move(planned.publication), wakes);
        publication_unknown_ = planned.unknown;
        std::rethrow_exception(planned.unknown);
    }
    if (auto* hook = test_hook_.load(std::memory_order_acquire))
        hook->Run(MigrationTestHook::Point::kBeforeUserPublication, {});
    CommitPublication(std::move(planned.next), std::move(planned.publication), wakes);
}

void UserRegistry::SetDecide(Decide decide) {
    std::lock_guard lock(mutex_);
    decide_ = std::move(decide);
}

void UserRegistry::Reload() {
    Wakes wakes(this);
    std::lock_guard lock(mutex_);
    auto stored = ReadUsersFile(data_dir_);
    if (!stored) throw std::runtime_error("the installed directory has no users file");
    // The installation made its file durable.
    publication_unknown_ = nullptr;
    without_file_.store(false);
    if (users_ == *stored) return;
    auto publication = PreparePublication(std::make_shared<const Users>(*stored), /*installed=*/true);
    CommitPublication(std::move(*stored), std::move(publication), wakes);
}

DecidedUsersChange::DecidedUsersChange(std::filesystem::path data_dir, UserRegistry* registry)
    : data_dir_(std::move(data_dir)), registry_(registry), wakes_(registry) {
    if (registry_ != nullptr) {
        registry_->CheckWritable();
        lock_ = std::unique_lock(registry_->mutex_);
        if (registry_->migration_health_) registry_->migration_health_->Check();
        registry_->ConfirmPublication();
        image_ = registry_->CurrentImage();
        return;
    }
    auto image = ReadUsersFileImage(data_dir_);
    if (!image) throw std::runtime_error("chunkdb.users disappeared from the data directory");
    image_ = std::move(*image);
}

std::optional<UsersPatch> DecidedUsersChange::Plan(const std::function<void(Users&)>& change) {
    const auto users = DecodeUsers(image_);
    auto next = users;
    change(next);
    if (next == users) return std::nullopt;
    auto image = EncodeUsers(next);
    auto patch = MakeUsersPatch(image_, users, image, next);
    Take(std::move(next), std::move(image));
    return patch;
}

void DecidedUsersChange::Plan(const UsersPatch& patch) {
    if (auto patched = ApplyUsersPatch(image_, patch)) {
        Take(std::move(patched->users), std::move(patched->image));
        return;
    }
    // A registry knows that its file is durable. A start can find one that was
    // replaced just before a crash, and the next change declares it finished.
    if (registry_ == nullptr) SyncDirectoryPath(data_dir_);
}

void DecidedUsersChange::Take(Users next, std::vector<std::uint8_t> image) {
    if (registry_ != nullptr) planned_.emplace(registry_->Plan(std::move(next), std::move(image)));
    else next_image_ = std::move(image);
}

void DecidedUsersChange::Publish() {
    if (planned_) {
        auto planned = std::move(*planned_);
        planned_.reset();
        registry_->WriteAndPublish(std::move(planned), wakes_);
    } else if (next_image_) {
        WriteUsersFileImage(data_dir_, *next_image_);
        next_image_.reset();
    }
}

template <typename Change>
void UserRegistry::UpdateIf(Change&& change) {
    if (auto* hook = test_hook_.load(std::memory_order_acquire))
        hook->Run(MigrationTestHook::Point::kBeforeUserUpdate, {});
    CheckWritable();
    Wakes wakes(this);
    std::lock_guard lock(mutex_);
    if (migration_health_) migration_health_->Check();
    ConfirmPublication();
    Users next = users_;
    if (!change(next)) return;
    if (decide_ && next == users_) return;
    auto image = EncodeUsers(next);
    auto planned = Plan(std::move(next), std::move(image));
    if (decide_) decide_(MakeUsersPatch(CurrentImage(), users_, planned.image, planned.next));
    WriteAndPublish(std::move(planned), wakes);
}

template <typename Change>
void UserRegistry::Update(Change&& change) {
    UpdateIf([&](Users& users) {
        change(users);
        return true;
    });
}

void UserRegistry::Create(const std::string& name, scram::Verifier verifier, bool manages_users, bool if_not_exists,
    bool requires_channel_binding) {
    Create(name, [&] { return std::move(verifier); }, manages_users, if_not_exists, requires_channel_binding);
}

void UserRegistry::Create(const std::string& name, const std::function<scram::Verifier()>& make_verifier,
    bool manages_users, bool if_not_exists, bool requires_channel_binding) {
    RequireName(name);
    UpdateIf([&](Users& users) {
        if (users.users.contains(name)) {
            if (if_not_exists) return false;
            throw std::invalid_argument("user " + name + " already exists");
        }
        users.users.emplace(name, User{.verifier = make_verifier(), .manages_users = manages_users,
            .requires_channel_binding = requires_channel_binding, .grants = {}});
        return true;
    });
}

template <typename Change>
bool UserRegistry::UpdateOwn(const std::string& name, std::uint64_t incarnation, Change&& change) {
    bool current = false;
    UpdateIf([&](Users& users) {
        {
            // admissions_ changes only under mutex_, which UpdateIf holds.
            std::lock_guard lock(published_mutex_);
            const auto found = admissions_->find(name);
            current = found != admissions_->end() && found->second.state->incarnation == incarnation;
        }
        return current && change(Existing(users, name));
    });
    return current;
}

void UserRegistry::SetVerifier(const std::string& name, scram::Verifier verifier) {
    Update([&](Users& users) { ReplaceVerifiers(Existing(users, name), std::move(verifier)); });
}

bool UserRegistry::SetOwnVerifier(const std::string& name, std::uint64_t incarnation, scram::Verifier verifier) {
    return UpdateOwn(name, incarnation, [&](User& user) {
        ReplaceVerifiers(user, std::move(verifier));
        return true;
    });
}

void UserRegistry::AddVerifier(const std::string& name, scram::Verifier verifier) {
    UpdateIf([&](Users& users) { return AddTo(Existing(users, name), name, std::move(verifier)); });
}

bool UserRegistry::AddOwnVerifier(const std::string& name, std::uint64_t incarnation, scram::Verifier verifier) {
    return UpdateOwn(name, incarnation, [&](User& user) { return AddTo(user, name, std::move(verifier)); });
}

void UserRegistry::DropOldVerifier(const std::string& name) {
    UpdateIf([&](Users& users) { return DropOld(Existing(users, name)); });
}

bool UserRegistry::DropOwnOldVerifier(const std::string& name, std::uint64_t incarnation) {
    return UpdateOwn(name, incarnation, [](User& user) { return DropOld(user); });
}

void UserRegistry::SetLimits(const std::string& name, std::optional<std::uint64_t> max_connections,
    std::optional<std::uint64_t> statements_per_sec) {
    if (!max_connections && !statements_per_sec) throw std::invalid_argument("LIMIT needs at least one setting");
    if (statements_per_sec && *statements_per_sec > kMaxUserStatementsPerSecond)
        throw std::invalid_argument("statements_per_sec must be between 0 and 65536");
    UpdateIf([&](Users& users) {
        auto& user = Existing(users, name);
        const auto connections = max_connections.value_or(user.max_connections);
        const auto rate = statements_per_sec.value_or(user.statements_per_sec);
        if (user.max_connections == connections && user.statements_per_sec == rate) return false;
        user.max_connections = connections;
        user.statements_per_sec = rate;
        return true;
    });
}

void UserRegistry::SetManagesUsers(const std::string& name, bool manages_users) {
    Update([&](Users& users) {
        Existing(users, name).manages_users = manages_users;
        RequireUserManager(users);
    });
}

void UserRegistry::SetRequiresChannelBinding(const std::string& name, bool requires_channel_binding) {
    Update([&](Users& users) { Existing(users, name).requires_channel_binding = requires_channel_binding; });
}

void UserRegistry::Drop(const std::string& name, bool if_exists) {
    RequireName(name);
    UpdateIf([&](Users& users) {
        const auto found = users.users.find(name);
        if (found == users.users.end()) {
            if (if_exists) return false;
            throw std::invalid_argument("user " + name + " does not exist");
        }
        users.users.erase(found);
        RequireUserManager(users);
        return true;
    });
}

void UserRegistry::Grant(const std::string& name, const std::string& table, std::optional<Right> right, std::uint8_t server_rights) {
    RequireValidGrantTable(table);
    Update([&](Users& users) { ApplyGrant(Existing(users, name), table, right, server_rights, false); });
}

void UserRegistry::Revoke(const std::string& name, const std::string& table, std::optional<Right> right, std::uint8_t server_rights) {
    Update([&](Users& users) { ApplyGrant(Existing(users, name), table, right, server_rights, true); });
}

void UserRegistry::ForgetTable(const std::string& table) {
    Update([&](Users& users) {
        for (auto& [name, user] : users.users) {
            (void)name;
            user.grants.erase(table);
        }
    });
}

ReadRightCheck::State ReadRightCheck::Recheck(std::uint64_t generation) {
    // A change after this load bumps the generation again and is read next time.
    generation_ = generation;
    if (state_ != State::kHeld) return state_;
    const auto rights = users_->Rights();
    const auto found = rights->users.find(user_);
    if (found == rights->users.end() || found->second.incarnation != incarnation_) state_ = State::kNoUser;
    else if (replication_) {
        if ((found->second.server_rights & static_cast<std::uint8_t>(ServerRight::kReplication)) == 0U)
            state_ = State::kNoRight;
    }
    else if (catalog_) {
        const auto& user = found->second;
        const auto every = user.grants.find(kEveryTable);
        const bool admin_all = every != user.grants.end() && every->second >= Right::kAdmin;
        const bool monitor = (user.server_rights & static_cast<std::uint8_t>(ServerRight::kMonitor)) != 0U;
        const bool no_monitor = !monitor && !admin_all;
        const bool no_users = catalog_users_ && !user.manages_users;
        if (no_monitor || no_users) {
            state_ = State::kNoRight;
            missing_catalog_right_ = no_monitor
                ? (no_users ? "(MONITOR or ADMIN) and MANAGES USERS" : "MONITOR or ADMIN")
                : "MANAGES USERS";
        }
    }
    else if (!RightOn(found->second.grants, found->second.prefix_grants, table_).has_value()) state_ = State::kNoRight;
    else if (every_table_admin_) {
        const auto every = found->second.grants.find(kEveryTable);
        if (every == found->second.grants.end() || every->second < Right::kAdmin) state_ = State::kNoRight;
    }
    return state_;
}

}  // namespace chunkdb
