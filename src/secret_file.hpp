#pragma once

#include <fstream>
#include <stdexcept>
#include <string>

#ifndef _WIN32
#include <sys/stat.h>
#endif

namespace chunkdb {

// Read a nonempty first line from a secret file with either LF or CRLF endings.
inline std::string ReadFirstLineSecret(const std::string& path, const char* what,
                                      [[maybe_unused]] bool require_owner_only = false) {
    const std::string description = std::string(what) + " file " + path;
    std::ifstream input(path, std::ios::binary);
    if (!input) {
        throw std::invalid_argument("cannot open " + description);
    }
#ifndef _WIN32
    if (require_owner_only) {
        struct stat status {};
        if (::stat(path.c_str(), &status) != 0) {
            throw std::invalid_argument("cannot read the mode of " + description);
        }
        if ((status.st_mode & 077) != 0) {
            throw std::invalid_argument(description + " is accessible by group or others; make it readable "
                                                    "by its owner only (chmod 600)");
        }
    }
#endif
    std::string secret;
    std::getline(input, secret);
    if (input.bad()) {
        throw std::invalid_argument("cannot read " + description);
    }
    if (!secret.empty() && secret.back() == '\r') {
        secret.pop_back();
    }
    if (secret.empty()) {
        throw std::invalid_argument(description + " has an empty first line");
    }
    return secret;
}

}  // namespace chunkdb
