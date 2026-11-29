#include "chunkdb/engine.hpp"

#include <limits>
#include <stdexcept>

#include "users.hpp"

namespace chunkdb {
namespace {

class ConnectionResponseLimit : public std::length_error {
  public:
    ConnectionResponseLimit() : std::length_error("connection listing exceeds the response limit") {}
};

std::size_t Digits(std::size_t value) {
    std::size_t count = 1U;
    while (value >= 10U) { value /= 10U; ++count; }
    return count;
}

}  // namespace

SessionControlAccess CommandEngine::ControlAccess(SessionState& session) const {
    SessionControlAccess access{.requester_connection_id = session.connection_id};
    if (!config_.require_auth) {
        access.admin_all = true;
        access.list_all = true;
        return access;
    }
    if (const User* user = CurrentUser(session)) {
        access.user_incarnation = session.user_incarnation;
        access.admin_all = RightOn(*user, "*") == Right::kAdmin;
        access.list_all = access.admin_all || chunkdb::HasServerRight(*user, ServerRight::kMonitor);
    }
    return access;
}

std::string CommandEngine::ListConnections(SessionState& session) const {
    const auto controls = session.connection_controls;
    if (!controls || !controls->enumerate)
        throw std::invalid_argument("SHOW CONNECTIONS is not available on this connection");
    try {
        // The longest array header fits in this prefix, including on 64-bit hosts.
        constexpr std::size_t kPrefix = std::numeric_limits<std::size_t>::digits10 + 4U;
        std::string reply(kPrefix, ' ');
        std::size_t count = 0U;
        std::size_t header = 4U;
        const auto check = [&](std::size_t bytes) {
            const auto body = reply.size() - kPrefix;
            const auto limit = controls->max_response_bytes;
            if (header > limit || body > limit - header || bytes > limit - header - body)
                throw ConnectionResponseLimit();
        };
        const auto bulk = [&](std::string_view value) {
            check(Digits(value.size()) + 5U);
            check(value.size());
            // Check the complete bulk frame before copying its contents.
            const auto framing = Digits(value.size()) + 5U;
            const auto available = controls->max_response_bytes - header - (reply.size() - kPrefix);
            if (value.size() > available - framing) throw ConnectionResponseLimit();
            Protocol::AppendBulk(reply, value);
        };
        check(0U);
        controls->enumerate(ControlAccess(session), [&](const ConnectionInfo& item) {
            if (count == std::numeric_limits<std::size_t>::max()) throw ConnectionResponseLimit();
            header = Digits(count + 1U) + 3U;
            check(4U);
            Protocol::AppendMapHeader(reply, 6U);
            const auto number = [&](std::string_view key, std::uint64_t value) {
                bulk(key);
                std::string encoded;
                Protocol::AppendInteger(encoded, value);
                check(encoded.size());
                reply += encoded;
            };
            number("id", item.id);
            const auto field = [&](std::string_view key, std::string_view value, bool nullable) {
                bulk(key);
                if (nullable && value.empty()) { check(3U); Protocol::AppendNull(reply); }
                else bulk(value);
            };
            field("user", item.user, true);
            field("peer", item.peer, false);
            field("state", item.state, false);
            field("statement", item.statement, true);
            bulk("progress");
            if (!item.progress) {
                check(3U);
                Protocol::AppendNull(reply);
            } else {
                const auto& progress = *item.progress;
                const auto fields = progress.chunks_done ? 6U : 4U;
                check(fields);
                Protocol::AppendMapHeader(reply, fields);
                number("files_done", progress.files_done);
                number("files_total", progress.files_total);
                number("bytes_done", progress.bytes_done);
                number("bytes_total", progress.bytes_total);
                if (progress.chunks_done) {
                    number("chunks_done", *progress.chunks_done);
                    number("chunks_total", progress.chunks_total);
                }
            }
            ++count;
        });
        std::string prefix;
        Protocol::AppendArrayHeader(prefix, count);
        reply.replace(0U, kPrefix, prefix);
        return reply;
    } catch (const ConnectionResponseLimit& error) {
        return Protocol::Error("OUT_OF_RANGE", error.what(), {{"reason", "response_limit"}});
    }
}

std::string CommandEngine::ControlConnection(SessionState& session, std::uint64_t id, bool kill) const {
    const auto controls = session.connection_controls;
    if (!controls || (kill ? !controls->kill : !controls->cancel))
        throw std::invalid_argument(kill ? "KILL CONNECTION is not available on this connection" :
                                          "CANCEL is not available on this connection");
    const bool kills_self = kill && id == session.connection_id;
    const auto reply = [&](bool accepted) {
        const bool closing = accepted && kills_self;
        std::string out;
        Protocol::AppendMapHeader(out, closing ? 2U : 1U);
        Protocol::AppendBulk(out, kill ? "killed" : "cancelled");
        Protocol::AppendBoolean(out, accepted);
        if (closing) {
            Protocol::AppendBulk(out, "reason");
            Protocol::AppendBulk(out, "self_kill");
        }
        return out;
    };
    auto accepted_reply = reply(true);
    auto refused_reply = reply(false);
    if (!kill && id == session.connection_id) return refused_reply;
    const auto access = ControlAccess(session);
    const bool accepted = kill ? controls->kill(access, id) : controls->cancel(access, id);
    if (accepted && kills_self) session.close_after_reply = true;
    return accepted ? std::move(accepted_reply) : std::move(refused_reply);
}

}  // namespace chunkdb
