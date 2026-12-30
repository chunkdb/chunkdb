#ifdef CHUNKDB_WITH_OPENSSL

#include "server_tls.hpp"

#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#include <array>
#include <cerrno>
#include <cstdint>
#include <filesystem>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#ifndef _WIN32
#include <sys/stat.h>
#endif

namespace chunkdb {
namespace server_detail {

namespace {
std::string LastTlsErrorMessage() {
    // The oldest queued error names the cause; the rest are discarded so a
    // later failure on this thread does not report this one.
    const unsigned long code = ERR_get_error();
    ERR_clear_error();
    if (code == 0) {
        return "unknown TLS error";
    }

    std::array<char, 256> buffer{};
    ERR_error_string_n(code, buffer.data(), buffer.size());
    return std::string(buffer.data());
}

}  // namespace

ChannelBindings TlsChannelBindings(SSL* tls_session) {
    ChannelBindings bindings;
    bindings.tls = true;
    // RFC 9266: 32 bytes of the exporter under this label with an empty
    // context, defined for TLS 1.3.
    if (SSL_version(tls_session) == TLS1_3_VERSION) {
        constexpr std::string_view kLabel = "EXPORTER-Channel-Binding";
        std::vector<std::uint8_t> exporter(32);
        const unsigned char no_context = 0;
        if (SSL_export_keying_material(
                tls_session, exporter.data(), exporter.size(), kLabel.data(), kLabel.size(), &no_context, 0, 1) == 1) {
            bindings.tls_exporter = std::move(exporter);
        } else {
            ERR_clear_error();
        }
    }
    // RFC 5929 section 4.1: the certificate the server presented, hashed
    // with the hash of its signature algorithm, SHA-256 in place of MD5 and
    // SHA-1. An algorithm without one hash leaves the binding undefined.
    if (auto* certificate = SSL_get_certificate(tls_session); certificate != nullptr) {
        int digest_nid = NID_undef;
        if (X509_get_signature_info(certificate, &digest_nid, nullptr, nullptr, nullptr) == 1 &&
            digest_nid != NID_undef) {
            if (digest_nid == NID_md5 || digest_nid == NID_sha1) digest_nid = NID_sha256;
            if (const EVP_MD* digest = EVP_get_digestbynid(digest_nid); digest != nullptr) {
                std::array<unsigned char, EVP_MAX_MD_SIZE> hash{};
                unsigned int size = 0;
                if (X509_digest(certificate, digest, hash.data(), &size) == 1) {
                    bindings.tls_server_end_point.assign(hash.begin(), hash.begin() + size);
                }
            }
        }
        ERR_clear_error();
    }
    return bindings;
}

namespace {
constexpr const char* kTls12CipherList =
    "ECDHE-ECDSA-AES128-GCM-SHA256:ECDHE-RSA-AES128-GCM-SHA256:"
    "ECDHE-ECDSA-AES256-GCM-SHA384:ECDHE-RSA-AES256-GCM-SHA384:"
    "ECDHE-ECDSA-CHACHA20-POLY1305:ECDHE-RSA-CHACHA20-POLY1305";
}  // namespace

SSL_CTX* BuildTlsContext(const ServerConfig& config) {
    // A reload runs on a thread whose queue may hold errors of an earlier
    // failure; start empty so the message names this one.
    ERR_clear_error();
    SSL_CTX* context = SSL_CTX_new(TLS_server_method());
    if (context == nullptr) {
        throw std::runtime_error("failed to create TLS context: " + LastTlsErrorMessage());
    }

    const int min_version = config.tls_min_version == TlsMinVersion::k1_3 ? TLS1_3_VERSION : TLS1_2_VERSION;
    if (SSL_CTX_set_min_proto_version(context, min_version) != 1) {
        SSL_CTX_free(context);
        throw std::runtime_error("failed to set TLS minimum version: " + LastTlsErrorMessage());
    }

    // TLS 1.2 offers only ECDHE key exchange, for forward secrecy, with AEAD
    // ciphers. No DH parameters are configured, so DHE is not listed. TLS 1.3
    // suites keep the library defaults, which all meet this rule.
    if (SSL_CTX_set_cipher_list(context, kTls12CipherList) != 1) {
        SSL_CTX_free(context);
        throw std::runtime_error("failed to set TLS 1.2 cipher list: " + LastTlsErrorMessage());
    }

#ifdef SSL_OP_NO_RENEGOTIATION
    // A TLS 1.2 client may ask to renegotiate as often as it likes, and each
    // handshake costs the server far more than the request that triggers it;
    // the protocol never needs one. TLS 1.3 has no renegotiation.
    SSL_CTX_set_options(context, SSL_OP_NO_RENEGOTIATION);
#endif

    // The certificate file holds the server certificate followed by any
    // intermediates, which are sent to clients with it.
    if (SSL_CTX_use_certificate_chain_file(context, config.tls_cert_path.c_str()) != 1) {
        SSL_CTX_free(context);
        throw std::runtime_error("failed to load TLS certificate '" + config.tls_cert_path + "': " + LastTlsErrorMessage() + "; set --tls-cert to a readable PEM certificate file");
    }

    // An encrypted key would make OpenSSL prompt on the terminal and block
    // the thread loading it; refuse it instead.
    SSL_CTX_set_default_passwd_cb(context, [](char*, int, int, void*) { return 0; });
    if (SSL_CTX_use_PrivateKey_file(context, config.tls_key_path.c_str(), SSL_FILETYPE_PEM) != 1) {
        SSL_CTX_free(context);
        throw std::runtime_error("failed to load TLS private key '" + config.tls_key_path + "': " + LastTlsErrorMessage() + "; set --tls-key to a readable PEM private key file");
    }

    if (SSL_CTX_check_private_key(context) != 1) {
        SSL_CTX_free(context);
        ERR_clear_error();
        throw std::runtime_error("TLS private key does not match certificate; set --tls-cert and --tls-key to a matching pair");
    }

    return context;
}

std::string TlsFiles(const ServerConfig& config) {
    std::string files;
    for (const auto* name : {&config.tls_cert_path, &config.tls_key_path}) {
        std::error_code error;
        // The links are followed, because Kubernetes swaps the one of the whole directory.
        const auto path = std::filesystem::canonical(*name, error);
        if (!error) {
            files += path.string() + ' ';
#ifdef _WIN32
            const auto written = std::filesystem::last_write_time(path, error);
            const auto size = error ? std::uintmax_t{0U} : std::filesystem::file_size(path, error);
            if (!error) files += std::to_string(written.time_since_epoch().count()) + ' ' + std::to_string(size);
#else
            // The time of the last change of any kind. A copy can keep the time of the
            // contents, and new permissions can make a file readable.
            struct stat info {};
            if (::stat(path.c_str(), &info) != 0) error.assign(errno, std::generic_category());
#ifdef __APPLE__
            const auto& changed = info.st_ctimespec;
#else
            const auto& changed = info.st_ctim;
#endif
            files += std::to_string(changed.tv_sec) + '.' + std::to_string(changed.tv_nsec) + ' ' +
                std::to_string(info.st_size);
#endif
        }
        if (error) files += "error " + std::to_string(error.value());
        files += '\n';
    }
    return files;
}

}  // namespace server_detail
}  // namespace chunkdb

#else

namespace chunkdb {
namespace server_detail {
namespace {
[[maybe_unused]] const int kTlsUnitPlaceholder = 0;
}  // namespace
}  // namespace server_detail
}  // namespace chunkdb

#endif
