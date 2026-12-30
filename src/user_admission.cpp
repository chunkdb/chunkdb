#include "user_registry.hpp"
#include "chunk_store_internal.hpp"

#include <algorithm>
#include <limits>
#include <new>
#include <stdexcept>
#include <utility>

namespace chunkdb {
namespace {
std::atomic<std::uint64_t> next_incarnation{1U};
std::uint64_t NewIncarnation() {
    auto current = next_incarnation.load(std::memory_order_relaxed);
    for (;;) {
        if (current == std::numeric_limits<std::uint64_t>::max())
            throw std::runtime_error("user incarnation space exhausted");
        if (next_incarnation.compare_exchange_weak(current, current + 1U, std::memory_order_relaxed))
            return current;
    }
}
}

UserAdmissionState::UserAdmissionState(std::uint64_t id, const User& user, UserAdmissionClock now)
    : incarnation(id), max_connections(user.max_connections), statements_per_sec(user.statements_per_sec),
      clock(std::move(now)) {}

UserConnectionTicket::~UserConnectionTicket() {
    if (!admitted_) return;
    std::lock_guard lock(state_->mutex);
    if (state_->live.load(std::memory_order_acquire)) --state_->connections;
}

UserPublication UserRegistry::PreparePublication(std::shared_ptr<const Users> next, bool installed) const {
    std::shared_ptr<const Users> before;
    std::shared_ptr<const UserAdmissionMap> old;
    {
        std::lock_guard lock(published_mutex_);
        before = published_;
        old = admissions_;
    }
    auto entries = std::make_shared<UserAdmissionMap>();
    UserPublication result;
    result.users = std::move(next);
    result.admissions = entries;
    const auto add = [&](const std::string& name, const User& user) {
        entries->emplace(name, UserAdmissionEntry{std::make_shared<UserAdmissionState>(NewIncarnation(), user, admission_clock_)});
    };
    for (const auto& [name, user] : result.users->users) {
        if (user.statements_per_sec > kMaxUserStatementsPerSecond)
            throw std::invalid_argument("statements_per_sec exceeds the admission history bound");
        const auto existing = old ? old->find(name) : UserAdmissionMap::const_iterator{};
        if (!old || existing == old->end()) {
            add(name, user);
            continue;
        }
        const auto& previous = before->users.at(name);
        if (installed && !HoldsVerifier(user, previous.verifier) &&
            !(previous.added_verifier.has_value() && HoldsVerifier(user, *previous.added_verifier))) {
            add(name, user);
            continue;
        }
        auto state = existing->second.state;
        auto entry = existing->second;
        // A login checked against a verifier the user no longer has, or
        // against the previous binding requirement, must not take a ticket.
        // Adding a verifier keeps those a login was checked against.
        const bool credentials_changed = !HoldsVerifier(user, previous.verifier) ||
            (previous.added_verifier.has_value() && !HoldsVerifier(user, *previous.added_verifier)) ||
            user.requires_channel_binding != previous.requires_channel_binding;
        if (!credentials_changed && user.max_connections == previous.max_connections &&
            user.statements_per_sec == previous.statements_per_sec) {
            entries->emplace(name, entry);
            continue;
        }
        UserAdmissionUpdate update{.state = state};
        {
            std::lock_guard lock(state->mutex);
            update.verifier_generation = entry.verifier_generation;
            if (credentials_changed) {
                if (update.verifier_generation == std::numeric_limits<std::uint64_t>::max())
                    throw std::runtime_error("user verifier generation space exhausted");
                ++update.verifier_generation;
            }
        }
        update.max_connections = user.max_connections;
        update.statements_per_sec = user.statements_per_sec;
        entry.verifier_generation = update.verifier_generation;
        entries->emplace(name, std::move(entry));
        result.updates.push_back(std::move(update));
    }
    if (old) for (const auto& [name, entry] : *old) {
        const auto now = entries->find(name);
        if (now == entries->end() || now->second.state != entry.state)
            result.updates.push_back(UserAdmissionUpdate{.state = entry.state, .retire = true});
    }
    auto rights = std::make_shared<UserRightsView>();
    for (const auto& [name, user] : result.users->users) {
        rights->users.emplace(name, UserRightsView::Entry{.incarnation = entries->at(name).state->incarnation,
            .grants = user.grants, .prefix_grants = user.prefix_grants,
            .manages_users = user.manages_users, .server_rights = user.server_rights});
    }
    result.rights = std::move(rights);
    auto shapes = std::make_shared<std::vector<scram::VerifierShape>>();
    shapes->reserve(result.users->users.size());
    for (const auto& [name, user] : result.users->users)
        shapes->push_back({.iterations = user.verifier.iterations, .salt_bytes = user.verifier.salt.size()});
    std::sort(shapes->begin(), shapes->end(), [](const scram::VerifierShape& a, const scram::VerifierShape& b) {
        return a.iterations != b.iterations ? a.iterations < b.iterations : a.salt_bytes < b.salt_bytes;
    });
    result.shapes = std::move(shapes);
    return result;
}

void UserRegistry::Publish(UserPublication next) noexcept {
    for (auto& update : next.updates) {
        auto& state = *update.state;
        std::lock_guard lock(state.mutex);
        if (update.retire) {
            state.live.store(false, std::memory_order_release);
            state.connections = 0U;
            std::vector<UserAdmissionTime>().swap(state.history);
            state.history_head = state.history_size = 0U;
            state.statements_per_sec.store(0U, std::memory_order_release);
            continue;
        }
        state.verifier_generation = update.verifier_generation;
        state.max_connections = update.max_connections;
        state.statements_per_sec.store(update.statements_per_sec, std::memory_order_release);
    }
    {
        std::lock_guard lock(published_mutex_);
        published_.swap(next.users);
        admissions_.swap(next.admissions);
        shapes_.swap(next.shapes);
    }
    // Installed before the caller moves the generation: a reader that sees
    // the new generation reads a view at least that new. The previous view
    // is freed after the lock, never while a reader waits.
    {
        std::lock_guard lock(rights_mutex_);
        rights_.swap(next.rights);
    }
}

std::optional<UserAuthenticationSnapshot> UserRegistry::AuthenticationSnapshot(const std::string& name) const {
    std::shared_ptr<const Users> users;
    std::shared_ptr<UserAdmissionState> state;
    std::uint64_t generation = 0U;
    {
        std::lock_guard lock(published_mutex_);
        const auto at = admissions_->find(name);
        if (at == admissions_->end()) return std::nullopt;
        state = at->second.state;
        generation = at->second.verifier_generation;
        users = published_;
    }
    const auto& user = users->users.at(name);
    return UserAuthenticationSnapshot{.verifier = user.verifier, .added_verifier = user.added_verifier,
        .requires_channel_binding = user.requires_channel_binding, .state = std::move(state),
        .verifier_generation = generation};
}

UserAdmissionResult UserRegistry::AcquireConnection(const UserAuthenticationSnapshot& expected) const {
    auto ticket = std::make_shared<UserConnectionTicket>(expected.state);
    std::lock_guard lock(expected.state->mutex);
    auto& state = *expected.state;
    if (!state.live.load(std::memory_order_acquire) || state.verifier_generation != expected.verifier_generation)
        return {.status = UserAdmissionStatus::kStale};
    if ((state.max_connections != 0U && state.connections >= state.max_connections) ||
        state.connections == std::numeric_limits<std::uint64_t>::max())
        return {.status = UserAdmissionStatus::kConnectionLimit, .retry_after_ms = 1000U};
    ++state.connections;
    ticket->admitted_ = true;
    return {.status = UserAdmissionStatus::kAllowed, .ticket = std::move(ticket)};
}

bool UserRegistry::AuthenticationCurrent(const UserAuthenticationSnapshot& expected) const {
    std::lock_guard lock(expected.state->mutex);
    return expected.state->live.load(std::memory_order_acquire) &&
        expected.state->verifier_generation == expected.verifier_generation;
}

std::optional<User> UserRegistry::FindForConnection(const std::string& name,
    const std::shared_ptr<UserConnectionTicket>& ticket) const {
    if (!ticket || !ticket->state_->live.load(std::memory_order_acquire)) return std::nullopt;
    std::shared_ptr<const Users> users;
    {
        std::lock_guard lock(published_mutex_);
        const auto state = admissions_->find(name);
        if (state == admissions_->end() || state->second.state != ticket->state_) return std::nullopt;
        users = published_;
    }
    return users->users.at(name);
}

UserAdmissionResult UserRegistry::AdmitStatement(const std::shared_ptr<UserConnectionTicket>& ticket) const {
    if (!ticket || !ticket->state_->live.load(std::memory_order_acquire))
        return {.status = UserAdmissionStatus::kStale};
    auto& state = *ticket->state_;
    if (state.statements_per_sec.load(std::memory_order_acquire) == 0U) return {};
    std::lock_guard lock(state.mutex);
    if (!state.live.load(std::memory_order_acquire)) return {.status = UserAdmissionStatus::kStale};
    const auto rate = state.statements_per_sec.load(std::memory_order_relaxed);
    if (rate == 0U) return {};
    const auto now = state.clock ? state.clock() : std::chrono::steady_clock::now();
    constexpr auto window = std::chrono::seconds(1);
    while (state.history_size != 0U && now - state.history[state.history_head] >= window) {
        state.history_head = (state.history_head + 1U) % state.history.size();
        --state.history_size;
    }
    if (state.history_size >= rate) {
        const auto index = (state.history_head + state.history_size - static_cast<std::size_t>(rate)) % state.history.size();
        const auto remaining = window - (now - state.history[index]);
        const auto retry = std::chrono::ceil<std::chrono::milliseconds>(remaining).count();
        return {.status = UserAdmissionStatus::kRateLimit, .retry_after_ms = static_cast<std::uint64_t>(retry)};
    }
    if (state.history_size == state.history.size()) {
        // Grow only as the user spends credits. Keep the old ring and
        // charge no admission if allocation fails.
        std::vector<UserAdmissionTime> grown;
        try {
#ifdef CHUNKDB_FAILPOINTS
            if (ConsumeFailpointEnv("CHUNKDB_FAILPOINT_USER_ADMISSION_HISTORY_ALLOC_FAIL_ONCE")) throw std::bad_alloc();
#endif
            const auto capacity = std::max<std::size_t>(1U, state.history.size() * 2U);
            grown.resize(std::min(capacity, static_cast<std::size_t>(rate)));
        } catch (const std::bad_alloc&) {
            return {.status = UserAdmissionStatus::kHistoryMemory};
        }
        for (std::size_t i = 0U; i < state.history_size; ++i)
            grown[i] = state.history[(state.history_head + i) % state.history.size()];
        state.history.swap(grown);
        state.history_head = 0U;
    }
    state.history[(state.history_head + state.history_size) % state.history.size()] = now;
    ++state.history_size;
    return {};
}
}  // namespace chunkdb
