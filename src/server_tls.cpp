#ifdef CHUNKDB_WITH_OPENSSL

#include "server_tls.hpp"

#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/ssl.h>
#include <openssl/x509.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <exception>
#include <filesystem>
#include <functional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <utility>
#include <vector>

#include "chunkdb/logging.hpp"
#include "statement_control.hpp"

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
    try {
        for (const auto* name : {&config.tls_cert_path, &config.tls_key_path}) {
            std::error_code error;
#ifdef _WIN32
            const std::filesystem::path path(*name);
            const auto status = std::filesystem::status(path, error);
            if (std::filesystem::exists(status) && !std::filesystem::is_regular_file(status)) return {};
            if (!error) {
                const auto written = std::filesystem::last_write_time(path, error);
                const auto size = error ? std::uintmax_t{0U} : std::filesystem::file_size(path, error);
                if (!error) files += std::to_string(written.time_since_epoch().count()) + ' ' + std::to_string(size) + ' ';
            }
#else
            struct stat info {};
            if (::stat(name->c_str(), &info) != 0) {
                error.assign(errno, std::generic_category());
            } else if (!S_ISREG(info.st_mode)) {
                return {};
            } else {
                // The time of the last change of any kind. A copy can keep the time of the
                // contents, and new permissions can make a file readable.
#ifdef __APPLE__
                const auto& changed = info.st_ctimespec;
#else
                const auto& changed = info.st_ctim;
#endif
                files += std::to_string(changed.tv_sec) + '.' + std::to_string(changed.tv_nsec) + ' ' +
                    std::to_string(info.st_size) + ' ';
            }
#endif
            // The path behind the links, because Kubernetes swaps the one of the whole
            // directory, and both files can have one age and size.
            if (!error) files += std::filesystem::canonical(*name, error).string();
            if (error) files += "error " + std::to_string(error.value());
            files += '\n';
        }
    } catch (const std::system_error&) {
        // A path that Windows cannot convert. OpenSSL can still open the file.
        return {};
    }
    return files;
}

#ifdef CHUNKDB_FAILPOINTS
namespace {
std::atomic<const std::function<void()>*> look_hook{nullptr};
}  // namespace

void SetTlsLookHookForTests(const std::function<void()>* hook) noexcept {
    look_hook.store(hook, std::memory_order_release);
}
#endif

TlsReloader::TlsReloader(const ServerConfig& config, std::shared_ptr<SSL_CTX> prepared, std::string files)
    : context_(std::move(prepared)), files_(std::move(files)) {
    config_.tls_cert_path = config.tls_cert_path;
    config_.tls_key_path = config.tls_key_path;
    config_.tls_min_version = config.tls_min_version;
    if (context_) return;
    files_ = TlsFiles(config_);
    context_ = std::shared_ptr<SSL_CTX>(BuildTlsContext(config_), SSL_CTX_free);
}

std::shared_ptr<SSL_CTX> TlsReloader::Context() const {
    const std::lock_guard lock(mutex_);
    return context_;
}

void TlsReloader::Load(bool watch) {
    std::uint64_t number = 0U;
    {
        const std::lock_guard lock(mutex_);
        number = ++begun_;
    }
    // Before the files are read, so that a change meanwhile is seen as one.
    auto files = TlsFiles(config_);
    std::shared_ptr<SSL_CTX> next;
    try {
        next = std::shared_ptr<SSL_CTX>(BuildTlsContext(config_), SSL_CTX_free);
    } catch (const std::exception& error) {
        bool report = true;
        {
            const std::lock_guard lock(mutex_);
            const bool known = std::exchange(refusal_, error.what()) == error.what();
            if (watch) report = !known && !stop_;
        }
        if (report)
            LogMessage(LogLevel::kError, LogComponent::kServer, "TLS reload failed; the current certificate stays in use", {
                {"cert", config_.tls_cert_path}, {"key", config_.tls_key_path}, {"error", error.what()},
            });
        throw std::invalid_argument(std::string("TLS reload failed; the current certificate stays in use: ") +
                                    error.what());
    }
    {
        const std::lock_guard lock(mutex_);
        if (watch && stop_) return;
        EnterStatementDecision();
        if (number < installed_) return;
        installed_ = number;
        context_.swap(next);
        files_ = std::move(files);
        refusal_.clear();
    }
    // Open sessions hold their own reference to the previous context.
    next.reset();
    LogMessage(LogLevel::kInfo, LogComponent::kServer, "TLS certificate reloaded", {
        {"cert", config_.tls_cert_path}, {"key", config_.tls_key_path},
    });
}

void TlsReloader::ReloadChanged() {
#ifdef CHUNKDB_FAILPOINTS
    if (const auto* hook = look_hook.load(std::memory_order_acquire)) (*hook)();
#endif
    const auto files = TlsFiles(config_);
    bool tell = false;
    {
        const std::lock_guard lock(mutex_);
        if (stop_) return;
        const bool settled = std::exchange(seen_, files) == files;
        if (files.empty()) {
            tell = !std::exchange(unwatched_, true);
        } else if (files == files_) {
            refusal_.clear();
            return;
        } else if (!settled) {
            return;
        }
    }
    if (files.empty()) {
        if (tell)
            LogMessage(LogLevel::kWarn, LogComponent::kServer,
                "the TLS files cannot be watched, so only RELOAD TLS takes a renewed certificate",
                {{"cert", config_.tls_cert_path}, {"key", config_.tls_key_path}});
        return;
    }
    try {
        Load(/*watch=*/true);
    } catch (const std::invalid_argument&) {
        // Load logged why; the current certificate stays.
    }
}

void TlsReloader::Watch(std::chrono::milliseconds interval) {
    std::unique_lock lock(mutex_);
    while (!changed_.wait_for(lock, interval, [this] { return stop_; })) {
        lock.unlock();
        try {
            ReloadChanged();
        } catch (const std::exception&) {
            // Such as no memory. It must not end the process, and the next look tries again.
            DeferLogMessage(LogLevel::kError, LogComponent::kServer,
                "a look at the TLS files failed; the current certificate stays in use");
        }
        lock.lock();
    }
    ended_ = true;
    changed_.notify_all();
}

bool TlsReloader::StopWatch(std::chrono::milliseconds limit) {
    std::unique_lock lock(mutex_);
    stop_ = true;
    changed_.notify_all();
    return changed_.wait_for(lock, limit, [this] { return ended_; });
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
