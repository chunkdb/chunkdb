#include <cassert>
#include <stdexcept>
#include <string>

#include "chunkdb/uri.hpp"

int main() {
    {
        const auto uri = chunkdb::ParseConnectionUri("chunk://bot:hunter2@localhost:4242/");
        assert(!uri.secure);
        assert(uri.user == "bot" && uri.password == "hunter2");
        assert(uri.host == "localhost");
        assert(uri.port == 4242);
        assert(uri.path == "/");
    }

    {
        const auto uri = chunkdb::ParseConnectionUri("chunks://abc@127.0.0.1/");
        assert(uri.secure);
        assert(uri.user == "abc" && uri.password.empty());
        assert(uri.host == "127.0.0.1");
        assert(uri.port == 4242);
    }

    {
        // Escapes let a password hold ':', '@' and '/'.
        const auto uri = chunkdb::ParseConnectionUri("chunk://bot:a%3Ab%40c%2Fd@host:1/world");
        assert(uri.user == "bot" && uri.password == "a:b@c/d" && uri.host == "host" && uri.path == "/world");
        bool thrown = false;
        try {
            (void)chunkdb::ParseConnectionUri("chunk://bot:%zz@host/");
        } catch (const std::invalid_argument&) {
            thrown = true;
        }
        assert(thrown);
    }

    {
        bool thrown = false;
        try {
            (void)chunkdb::ParseConnectionUri("http://localhost:1/");
        } catch (const std::invalid_argument& error) {
            thrown = std::string(error.what()) == "unsupported URI scheme: http; use chunk:// or chunks://";
        }
        assert(thrown);
    }

    {
        bool thrown = false;
        try {
            (void)chunkdb::ParseConnectionUri("chunk://:4242/");
        } catch (const std::invalid_argument&) {
            thrown = true;
        }
        assert(thrown);
    }

    {
        // Port 0 is a free port a listener picks; a client cannot connect to it.
        assert(chunkdb::ParseConnectionUri("chunks://127.0.0.1:0/", chunkdb::UriUse::kListen).port == 0U);
        const auto listen = chunkdb::ParseConnectionUri("chunk://[::1]:0/", chunkdb::UriUse::kListen);
        assert(listen.host == "::1" && listen.port == 0U);
        for (const char* uri : {"chunk://127.0.0.1:0/", "chunk://[::1]:0/"}) {
            bool thrown = false;
            try {
                (void)chunkdb::ParseConnectionUri(uri);
            } catch (const std::invalid_argument& error) {
                thrown = std::string(error.what()).starts_with("invalid port: 0 ");
            }
            assert(thrown);
        }
    }

    {
        const auto remote = chunkdb::ParseConnectionUri("chunks://bot:pw@[2001:db8::1]:65535/world");
        assert(remote.secure && remote.user == "bot" && remote.password == "pw");
        assert(remote.host == "2001:db8::1" && remote.port == 65535U && remote.path == "/world");
        const auto implicit_port = chunkdb::ParseConnectionUri("chunk://[::1]/");
        assert(implicit_port.host == "::1" && implicit_port.port == 4242U);
        for (const char* uri : {"chunk://[]:4242/", "chunk://[localhost]/", "chunk://[::1/",
                                "chunk://::1:4242/", "chunk://[::1]:+1/", "chunk://host: 1/",
                                "chunk://host:65536/", "chunk://host:18446744073709551616/"}) {
            bool thrown = false;
            try {
                (void)chunkdb::ParseConnectionUri(uri);
            } catch (const std::invalid_argument&) {
                thrown = true;
            }
            assert(thrown);
        }
    }

    return 0;
}
