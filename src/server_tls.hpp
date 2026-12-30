#pragma once

#ifdef CHUNKDB_WITH_OPENSSL

#include "chunkdb/server.hpp"

#include <openssl/ssl.h>

#include <string>

namespace chunkdb::server_detail {

// What a login can bind to on a connection whose TLS handshake is complete.
[[nodiscard]] ChannelBindings TlsChannelBindings(SSL* tls_session);

SSL_CTX* BuildTlsContext(const ServerConfig& config);

// Which certificate and key files the paths lead to now, and how old they are. Two
// equal answers mean the same files. It reads neither of them.
[[nodiscard]] std::string TlsFiles(const ServerConfig& config);

}  // namespace chunkdb::server_detail

#endif
