// Files that hold a password or another secret (src/secret_file.hpp): the first
// line, and who may read the file.

#include <cassert>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <functional>
#include <stdexcept>
#include <string>
#include <vector>

#ifndef _WIN32
#include <sys/stat.h>
#include <unistd.h>
#endif

#include "secret_file.hpp"
#include "test_utils.hpp"

namespace {

using chunkdb::ReadFirstLineSecret;

void ExpectInvalid(const std::function<void()>& action, const std::string& part) {
    try {
        action();
    } catch (const std::invalid_argument& error) {
        if (std::string(error.what()).find(part) == std::string::npos) {
            std::fprintf(stderr, "expected '%s', got '%s'\n", part.c_str(), error.what());
            assert(false);
        }
        return;
    }
    std::fprintf(stderr, "expected an error with '%s'\n", part.c_str());
    assert(false);
}

void WriteFile(const std::filesystem::path& path, const std::string& content) {
    std::ofstream out(path, std::ios::binary);
    out << content;
    out.close();
    assert(out);
}

void TestFirstLine() {
    chunkdb::test::ScopedTempDir dir("chunkdb-secret-file-line");
    const auto path = dir.path() / "secret";
    for (const std::string content : {"secret", "secret\n", "secret\r\nsecond\r\n"}) {
        WriteFile(path, content);
        assert(ReadFirstLineSecret(path.string(), "secret") == "secret");
    }
    for (const std::string content : {"", "\nsecret\n", "\r\nsecret\r\n"}) {
        WriteFile(path, content);
        ExpectInvalid([&] { (void)ReadFirstLineSecret(path.string(), "secret"); }, "has an empty first line");
    }
    ExpectInvalid([&] { (void)ReadFirstLineSecret((dir.path() / "missing").string(), "secret"); }, "cannot open");
}

void TestSeveralLines() {
    chunkdb::test::ScopedTempDir dir("chunkdb-secret-file-lines");
    const auto path = dir.path() / "secret";
    const auto read = [&](const std::string& content) {
        WriteFile(path, content);
        return chunkdb::ReadSecretLines(path.string(), "secret", 2U);
    };
    using Lines = std::vector<std::string>;
    assert((read("one") == Lines{"one"}));
    assert((read("one\ntwo") == Lines{"one", "two"}));
    assert((read("one\r\ntwo\r\nthree\r\n") == Lines{"one", "two"}));
    // The end of the first line begins an empty second one.
    assert((read("one\n") == Lines{"one", ""}));
    ExpectInvalid([&] { (void)read("\ntwo\n"); }, "has an empty first line");
}

#ifndef _WIN32
void CheckAccess(uid_t owner, mode_t mode) {
    struct stat status {};
    status.st_uid = owner;
    status.st_mode = mode;
    chunkdb::secret_detail::CheckSecretAccess(status, "secret file");
}

// Only root can give a file to root, so the rule is checked on a status as well.
void TestAccessRule() {
    constexpr uid_t kRoot = 0;
    constexpr uid_t kUser = 1000;
    for (const uid_t owner : {kRoot, kUser}) {
        for (const mode_t mode : {0400, 0600}) CheckAccess(owner, S_IFREG | mode);
        for (const mode_t mode : {0420, 0460, 0660, 0410, 0450, 0404, 0444, 0644, 0402, 0401}) {
            ExpectInvalid([&] { CheckAccess(owner, S_IFREG | mode); }, "accessible by group or others");
        }
        ExpectInvalid([&] { CheckAccess(owner, S_IFIFO | 0400); }, "must be a regular file");
    }
    for (const mode_t mode : {0440, 0640}) {
        CheckAccess(kRoot, S_IFREG | mode);
        ExpectInvalid([&] { CheckAccess(kUser, S_IFREG | mode); }, "accessible by group or others");
    }
}

void TestFilePermissions() {
    chunkdb::test::ScopedTempDir dir("chunkdb-secret-file-mode");
    // Kubernetes mounts a secret as a link to a file in a directory that it replaces.
    const auto file = dir.path() / "data";
    const auto path = dir.path() / "secret";
    WriteFile(file, "secret\n");
    std::filesystem::create_symlink("data", path);
    const auto read = [&] { return ReadFirstLineSecret(path.string(), "secret", true); };
    const auto set_mode = [&](mode_t mode) { assert(::chmod(file.c_str(), mode) == 0); };

    set_mode(0400);
    assert(read() == "secret");
    set_mode(0444);
    ExpectInvalid([&] { (void)read(); }, "accessible by group or others");
    assert(ReadFirstLineSecret(path.string(), "secret") == "secret");

    set_mode(0440);
    if (::geteuid() == 0) {
        assert(read() == "secret");
        // The same mode under another owner is no longer a file that root shares.
        assert(::chown(file.c_str(), 1000, static_cast<gid_t>(-1)) == 0);
    }
    ExpectInvalid([&] { (void)read(); }, "accessible by group or others");
}
#endif

}  // namespace

int main() {
    TestFirstLine();
    TestSeveralLines();
#ifndef _WIN32
    TestAccessRule();
    TestFilePermissions();
#endif
    return 0;
}
