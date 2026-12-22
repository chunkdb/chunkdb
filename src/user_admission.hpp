#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "users.hpp"

namespace chunkdb {
using UserAdmissionTime = std::chrono::steady_clock::time_point;
using UserAdmissionClock = std::function<UserAdmissionTime()>;

struct UserAdmissionState {
    const std::uint64_t incarnation;
    std::atomic<bool> live{true};
    std::mutex mutex;
    std::uint64_t verifier_generation = 1U;
    std::uint64_t connections = 0U;
    std::uint64_t max_connections = 0U;
    std::atomic<std::uint64_t> statements_per_sec{0U};
    std::vector<UserAdmissionTime> history;
    std::size_t history_head = 0U, history_size = 0U;
    UserAdmissionClock clock;
    UserAdmissionState(std::uint64_t id, const User& user, UserAdmissionClock now);
};

class UserConnectionTicket {
  public:
    explicit UserConnectionTicket(std::shared_ptr<UserAdmissionState> state) : state_(std::move(state)) {}
    ~UserConnectionTicket();
    UserConnectionTicket(const UserConnectionTicket&) = delete;
    UserConnectionTicket& operator=(const UserConnectionTicket&) = delete;
    [[nodiscard]] std::uint64_t incarnation() const noexcept { return state_->incarnation; }
  private:
    friend class UserRegistry;
    std::shared_ptr<UserAdmissionState> state_;
    bool admitted_ = false;
};

enum class UserAdmissionStatus { kAllowed, kStale, kConnectionLimit, kRateLimit, kHistoryMemory };
struct UserAdmissionResult {
    UserAdmissionStatus status = UserAdmissionStatus::kAllowed;
    std::uint64_t retry_after_ms = 0U;
    std::shared_ptr<UserConnectionTicket> ticket{};
};
// What a login is checked against. A login waiting for its proof holds it, so
// it has a bounded size: the user's rights are not part of it.
struct UserAuthenticationSnapshot {
    scram::Verifier verifier;
    std::optional<scram::Verifier> added_verifier;
    bool requires_channel_binding = false;
    std::shared_ptr<UserAdmissionState> state;
    std::uint64_t verifier_generation = 0U;
};

// The rights and incarnation of every user as of one publication.
struct UserRightsView {
    struct Entry {
        std::uint64_t incarnation = 0;
        std::map<std::string, Right> grants;
        std::map<std::string, Right> prefix_grants = {};
        bool manages_users = false;
        // ServerRight bits.
        std::uint8_t server_rights = 0U;
    };
    std::map<std::string, Entry> users;
};

struct UserAdmissionEntry {
    std::shared_ptr<UserAdmissionState> state;
    std::uint64_t verifier_generation = 1U;
};
using UserAdmissionMap = std::map<std::string, UserAdmissionEntry>;
struct UserAdmissionUpdate {
    std::shared_ptr<UserAdmissionState> state;
    bool retire = false;
    std::uint64_t verifier_generation = 0U;
    std::uint64_t max_connections = 0U, statements_per_sec = 0U;
};
struct UserPublication {
    UserPublication() = default;
    UserPublication(const UserPublication&) = delete;
    UserPublication& operator=(const UserPublication&) = delete;
    UserPublication(UserPublication&&) = default;
    UserPublication& operator=(UserPublication&&) = default;
    std::shared_ptr<const Users> users;
    std::shared_ptr<const UserAdmissionMap> admissions;
    std::shared_ptr<const UserRightsView> rights;
    // The shape of every user's verifier, sorted: what decoys follow.
    std::shared_ptr<const std::vector<scram::VerifierShape>> shapes;
    std::vector<UserAdmissionUpdate> updates;
};
}  // namespace chunkdb
