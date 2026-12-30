#pragma once

#ifdef CHUNKDB_WITH_OPENSSL

#include "chunkdb/server.hpp"

#include <openssl/ssl.h>

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>

namespace chunkdb::server_detail {

// What a login can bind to on a connection whose TLS handshake is complete.
[[nodiscard]] ChannelBindings TlsChannelBindings(SSL* tls_session);

SSL_CTX* BuildTlsContext(const ServerConfig& config);

// Which certificate and key files the paths lead to now, and how old they are. Two
// equal answers mean the same files. It reads neither of them. Empty if they cannot be
// watched: one is no regular file, such as a pipe, which gives its contents only once,
// or a path of Windows is in another encoding than the file system functions take.
[[nodiscard]] std::string TlsFiles(const ServerConfig& config);

// The certificate and key in use, and how new ones take their place. Safe for
// concurrent use. No lock is held while a file is read, because that can hang.
class TlsReloader {
  public:
    // Without `prepared` this loads the files. `files` is what TlsFiles said before
    // `prepared` was loaded.
    TlsReloader(const ServerConfig& config, std::shared_ptr<SSL_CTX> prepared, std::string files);
    TlsReloader(const TlsReloader&) = delete;
    TlsReloader& operator=(const TlsReloader&) = delete;

    [[nodiscard]] std::shared_ptr<SSL_CTX> Context() const;
    // See ChunkServer::ReloadTls and ReloadChangedTls.
    void Reload() { Load(/*watch=*/false); }
    void ReloadChanged();
    // Looks at the files again and again until StopWatch.
    void Watch(std::chrono::milliseconds interval);
    // Whether Watch has ended within the limit. A later end changes and logs nothing.
    [[nodiscard]] bool StopWatch(std::chrono::milliseconds limit);

  private:
    void Load(bool watch);

    // Only what a TLS context needs.
    ServerConfig config_{};
    mutable std::mutex mutex_;
    std::shared_ptr<SSL_CTX> context_{};
    // Reloads get a number when they begin. One that ends after a later one has read
    // older files and changes nothing.
    std::uint64_t begun_ = 0U;
    std::uint64_t installed_ = 0U;
    // TlsFiles before the current context was loaded, and at the last look.
    std::string files_{};
    std::string seen_{};
    // Why the last reload failed, or nothing.
    std::string refusal_{};
    bool unwatched_ = false;
    bool stop_ = false;
    bool ended_ = false;
    std::condition_variable changed_;
};

#ifdef CHUNKDB_FAILPOINTS
// Runs at the start of every look at the files, in place of a file system that hangs.
void SetTlsLookHookForTests(const std::function<void()>* hook) noexcept;
#endif

}  // namespace chunkdb::server_detail

#endif
