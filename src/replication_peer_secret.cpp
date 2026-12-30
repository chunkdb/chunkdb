#include "replication_peer_secret.hpp"

#include <algorithm>
#include <span>
#include <stdexcept>
#include <string_view>
#include <utility>

#include "chunkdb/logging.hpp"
#include "crypto.hpp"
#include "secret_file.hpp"
#include "store_manifest.hpp"

namespace chunkdb {
namespace {

// Every server with the secret derives the same verifiers, and a login shows the salt
// before the secret is proven. It therefore says nothing about the group or the cluster.
crypto::Sha256Digest SaltDigest(PeerSecret::Kind kind) {
    return crypto::Sha256Of(crypto::Bytes(kind == PeerSecret::Kind::kGroup ? "chunkdb peer secret v1"
        : "chunkdb cluster secret v1"));
}

const char* NameOf(PeerSecret::Kind kind) {
    return kind == PeerSecret::Kind::kGroup ? "the peer secret" : "the cluster secret";
}

}  // namespace

PeerSecret::PeerSecret(std::string path, Kind kind) : path_(std::move(path)), kind_(kind) { (void)Lines(); }

std::vector<std::string> PeerSecret::Lines() const {
    auto lines = ReadSecretLines(path_, NameOf(kind_), 2U, true);
    if (lines.size() == 2U && lines.back().empty()) lines.pop_back();
    for (const auto& line : lines) {
        if (line.size() < kMinBytes)
            throw std::invalid_argument(std::string(NameOf(kind_)) + " file " + path_ + " has a line of fewer than " +
                std::to_string(kMinBytes) + " bytes");
    }
    return lines;
}

std::string PeerSecret::Sent() const {
    auto lines = Lines();
    return std::move(lines.front());
}

std::vector<scram::Verifier> PeerSecret::Accepted() const {
    std::vector<std::string> lines;
    try {
        lines = Lines();
    } catch (const std::invalid_argument& error) {
        const std::lock_guard lock(mutex_);
        if (std::exchange(reported_, error.what()) != error.what())
            LogMessage(LogLevel::kError, LogComponent::kServer, std::string(NameOf(kind_)) + " cannot be read",
                {{"error", error.what()}});
        return {};
    }
    const std::lock_guard lock(mutex_);
    reported_.clear();
    if (lines != lines_) {
        const auto digest = SaltDigest(kind_);
        const auto salt = std::span(digest).first(scram::kMinSaltBytes);
        std::vector<scram::Verifier> verifiers;
        for (const auto& line : lines) verifiers.push_back(scram::MakeVerifier(line, salt, scram::kMinIterations));
        verifiers_ = std::move(verifiers);
        lines_ = std::move(lines);
    }
    return verifiers_;
}

bool PeerSecret::SharesLineWith(const PeerSecret& other) const {
    const auto lines = Lines();
    const auto others = other.Lines();
    return std::ranges::any_of(lines, [&](const std::string& line) { return std::ranges::find(others, line) != others.end(); });
}

std::vector<std::string> PeerSecret::Digests(std::span<const std::uint8_t> key) const {
    // The same key makes the salts of unknown users, whose messages begin otherwise.
    constexpr std::string_view label = "chunkdb peer secret digest v1";
    std::vector<std::string> digests;
    for (const auto& verifier : Accepted()) {
        std::vector<std::uint8_t> message(label.begin(), label.end());
        message.insert(message.end(), verifier.stored_key.begin(), verifier.stored_key.end());
        const auto digest = crypto::HmacSha256(key, message);
        StoreId shortened{};
        std::copy_n(digest.begin(), shortened.size(), shortened.begin());
        digests.push_back(StoreIdHex(shortened));
    }
    return digests;
}

}  // namespace chunkdb
