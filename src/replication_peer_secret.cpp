#include "replication_peer_secret.hpp"

#include <span>
#include <stdexcept>
#include <utility>

#include "chunkdb/logging.hpp"
#include "crypto.hpp"
#include "secret_file.hpp"

namespace chunkdb {
namespace {

// Every member derives the same verifiers, and a login shows the salt before
// the secret is proven. It therefore says nothing about the group.
crypto::Sha256Digest SaltDigest() {
    return crypto::Sha256Of(crypto::Bytes("chunkdb peer secret v1"));
}

}  // namespace

PeerSecret::PeerSecret(std::string path) : path_(std::move(path)) { (void)Lines(); }

std::vector<std::string> PeerSecret::Lines() const {
    auto lines = ReadSecretLines(path_, "the peer secret", 2U, true);
    if (lines.size() == 2U && lines.back().empty()) lines.pop_back();
    for (const auto& line : lines) {
        if (line.size() < kMinBytes)
            throw std::invalid_argument("the peer secret file " + path_ + " has a line of fewer than " +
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
            LogMessage(LogLevel::kError, LogComponent::kServer, "the peer secret cannot be read",
                {{"error", error.what()}});
        return {};
    }
    const std::lock_guard lock(mutex_);
    reported_.clear();
    if (lines != lines_) {
        const auto digest = SaltDigest();
        const auto salt = std::span(digest).first(scram::kMinSaltBytes);
        std::vector<scram::Verifier> verifiers;
        for (const auto& line : lines) verifiers.push_back(scram::MakeVerifier(line, salt, scram::kMinIterations));
        verifiers_ = std::move(verifiers);
        lines_ = std::move(lines);
    }
    return verifiers_;
}

}  // namespace chunkdb
