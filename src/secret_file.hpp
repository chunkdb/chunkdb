#pragma once

#include <stdexcept>
#include <string>

#ifdef _WIN32
#include <fstream>
#else
#include <cstdio>
#include <fcntl.h>
#include <memory>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace chunkdb {

#ifndef _WIN32
namespace secret_detail {

inline std::string ReadOpenedSecret(std::FILE& file, const std::string& description, bool require_owner_only) {
    if (require_owner_only) {
        struct stat status {};
        if (::fstat(::fileno(&file), &status) != 0)
            throw std::invalid_argument("cannot read the mode of " + description);
        if (!S_ISREG(status.st_mode))
            throw std::invalid_argument(description + " must be a regular file");
        if ((status.st_mode & 077) != 0) {
            throw std::invalid_argument(description + " is accessible by group or others; make it readable "
                                                    "by its owner only (chmod 600)");
        }
    }
    std::string secret;
    for (int byte; (byte = std::fgetc(&file)) != EOF && byte != '\n';)
        secret.push_back(static_cast<char>(byte));
    if (std::ferror(&file)) throw std::invalid_argument("cannot read " + description);
    return secret;
}

}  // namespace secret_detail
#endif

// Read a nonempty first line from a secret file with either LF or CRLF endings.
inline std::string ReadFirstLineSecret(const std::string& path, const char* what,
                                      [[maybe_unused]] bool require_owner_only = false) {
    const std::string description = std::string(what) + " file " + path;
#ifdef _WIN32
    std::ifstream input(path, std::ios::binary);
    if (!input) throw std::invalid_argument("cannot open " + description);
    std::string secret;
    std::getline(input, secret);
    if (input.bad()) throw std::invalid_argument("cannot read " + description);
#else
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | (require_owner_only ? O_NONBLOCK : 0));
    if (fd < 0) throw std::invalid_argument("cannot open " + description);
    const auto close = [](std::FILE* file) { (void)std::fclose(file); };
    const std::unique_ptr<std::FILE, decltype(close)> input(::fdopen(fd, "rb"), close);
    if (!input) {
        (void)::close(fd);
        throw std::invalid_argument("cannot read " + description);
    }
    auto secret = secret_detail::ReadOpenedSecret(*input, description, require_owner_only);
#endif
    if (!secret.empty() && secret.back() == '\r') {
        secret.pop_back();
    }
    if (secret.empty()) {
        throw std::invalid_argument(description + " has an empty first line");
    }
    return secret;
}

}  // namespace chunkdb
