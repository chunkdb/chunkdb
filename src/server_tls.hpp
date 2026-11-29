#pragma once

#ifdef CHUNKDB_WITH_OPENSSL

#include "chunkdb/server.hpp"

#include <openssl/ssl.h>

namespace chunkdb::server_detail {

// What a login can bind to on a connection whose TLS handshake is complete.
[[nodiscard]] ChannelBindings TlsChannelBindings(SSL* tls_session);

SSL_CTX* BuildTlsContext(const ServerConfig& config);

}  // namespace chunkdb::server_detail

#endif
