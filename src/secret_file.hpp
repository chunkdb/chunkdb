#pragma once

#include <cstddef>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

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

// Kubernetes mounts a secret for a process that is not root as a file of root that the
// pod's group can read. Any other access beyond the owner's is refused.
inline void CheckSecretAccess(const struct stat& status, const std::string& description) {
    if (!S_ISREG(status.st_mode))
        throw std::invalid_argument(description + " must be a regular file");
    const auto shared = status.st_mode & (S_IRWXG | S_IRWXO);
    if (shared != 0 && !(status.st_uid == 0 && shared == S_IRGRP)) {
        throw std::invalid_argument(description + " is accessible by group or others; make it readable "
                                                "by its owner only (chmod 600), or also by its group "
                                                "if root owns it (chmod 440)");
    }
}

// The first `count` lines, or fewer when the file ends before.
inline std::vector<std::string> ReadOpenedSecret(std::FILE& file, const std::string& description, bool require_private,
    std::size_t count = 1U) {
    if (require_private) {
        struct stat status {};
        if (::fstat(::fileno(&file), &status) != 0)
            throw std::invalid_argument("cannot read the mode of " + description);
        CheckSecretAccess(status, description);
    }
    std::vector<std::string> lines(1U);
    for (int byte; (byte = std::fgetc(&file)) != EOF;) {
        if (byte != '\n') lines.back().push_back(static_cast<char>(byte));
        else if (lines.size() == count) break;
        else lines.emplace_back();
    }
    if (std::ferror(&file)) throw std::invalid_argument("cannot read " + description);
    return lines;
}

}  // namespace secret_detail
#endif

// Read up to `count` lines from a secret file with either LF or CRLF endings. The
// first one is there and not empty.
inline std::vector<std::string> ReadSecretLines(const std::string& path, const char* what, std::size_t count,
                                                [[maybe_unused]] bool require_private = false) {
    const std::string description = std::string(what) + " file " + path;
#ifdef _WIN32
    std::ifstream input(path, std::ios::binary);
    if (!input) throw std::invalid_argument("cannot open " + description);
    std::vector<std::string> lines(1U);
    for (int byte; (byte = input.get()) != std::ifstream::traits_type::eof();) {
        if (byte != '\n') lines.back().push_back(static_cast<char>(byte));
        else if (lines.size() == count) break;
        else lines.emplace_back();
    }
    if (input.bad()) throw std::invalid_argument("cannot read " + description);
#else
    const int fd = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | (require_private ? O_NONBLOCK : 0));
    if (fd < 0) throw std::invalid_argument("cannot open " + description);
    const auto close = [](std::FILE* file) { (void)std::fclose(file); };
    const std::unique_ptr<std::FILE, decltype(close)> input(::fdopen(fd, "rb"), close);
    if (!input) {
        (void)::close(fd);
        throw std::invalid_argument("cannot read " + description);
    }
    auto lines = secret_detail::ReadOpenedSecret(*input, description, require_private, count);
#endif
    for (auto& line : lines)
        if (!line.empty() && line.back() == '\r') line.pop_back();
    if (lines.front().empty()) {
        throw std::invalid_argument(description + " has an empty first line");
    }
    return lines;
}

// Read a nonempty first line.
inline std::string ReadFirstLineSecret(const std::string& path, const char* what, bool require_private = false) {
    auto lines = ReadSecretLines(path, what, 1U, require_private);
    return std::move(lines.front());
}

}  // namespace chunkdb
