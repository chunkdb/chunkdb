#pragma once

#include <cstddef>
#include <cstdint>
#include <mutex>
#include <span>
#include <string>
#include <vector>

#include "scram.hpp"

namespace chunkdb {

// The secret that all members of a replication group share. A member logs in at
// another one with it, under the name cql::kPeerLogin, which is no user. So a
// member can prove itself to one whose log does not name it yet.
//
// The first line of the file is sent and accepted, the second one only
// accepted. The file is read again at each login, so a new secret needs no
// restart: add it as the second line on every member, then swap the lines,
// then drop the old one.
class PeerSecret {
  public:
    static constexpr std::size_t kMinBytes = 16U;

    // Reads the file once, so that a bad one stops the start. Throws
    // std::invalid_argument for a file that is missing, open to others or has
    // a short line.
    explicit PeerSecret(std::string path);
    PeerSecret(const PeerSecret&) = delete;
    PeerSecret& operator=(const PeerSecret&) = delete;

    // What this member sends. Throws like the constructor.
    [[nodiscard]] std::string Sent() const;
    // What it accepts. They share one salt, as a SCRAM exchange requires.
    // Nothing while the file cannot be used. The log then has the cause, once
    // for each cause, because the other members try again all the time.
    [[nodiscard]] std::vector<scram::Verifier> Accepted() const;
    // One text for each accepted line, in the order of the file. Equal lines have equal
    // texts on every member that uses the same key, so a new secret can be followed
    // from member to member. The text says nothing about the line to whoever lacks
    // `key`. With the key guesses can be tested, so it must be a secret itself.
    [[nodiscard]] std::vector<std::string> Digests(std::span<const std::uint8_t> key) const;

  private:
    [[nodiscard]] std::vector<std::string> Lines() const;

    const std::string path_;
    // The verifiers of the lines that the last login found. Deriving one takes
    // thousands of hashes.
    mutable std::mutex mutex_;
    mutable std::vector<std::string> lines_{};
    mutable std::vector<scram::Verifier> verifiers_{};
    mutable std::string reported_{};
};

}  // namespace chunkdb
