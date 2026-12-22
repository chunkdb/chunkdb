#pragma once

#include <cstdint>
#include <filesystem>
#include <istream>
#include <memory>
#include <optional>
#include <span>
#include <stdexcept>
#include <string_view>
#include <vector>

namespace chunkdb {

// Inspect a known relative path below a trusted root, which may itself be an
// alias. Missing descendants are permitted. This check does not pin directories.
void RequireNoPathLinks(const std::filesystem::path& root, const std::filesystem::path& relative);
void RequirePlainPath(const std::filesystem::path& path, bool directory = false);

// An unbuffered regular-file handle. POSIX ReadAt uses pread.
class SharedFileHandle final {
  public:
    explicit SharedFileHandle(const std::filesystem::path& path, bool sequential = false);
    // The caller supplies a single leaf beneath an already admitted directory.
#ifdef _WIN32
    SharedFileHandle(const std::filesystem::path& label, void* parent, const std::filesystem::path& leaf);
#else
    SharedFileHandle(const std::filesystem::path& label, int parent, const std::filesystem::path& leaf);
#endif
    ~SharedFileHandle();
    SharedFileHandle(const SharedFileHandle&) = delete;
    SharedFileHandle& operator=(const SharedFileHandle&) = delete;
    [[nodiscard]] bool IsOpen() const noexcept;
    void Close() noexcept;
    [[nodiscard]] std::uint64_t Size() const;
    [[nodiscard]] bool SameFile(const SharedFileHandle& other) const;
    [[nodiscard]] std::size_t Read(std::span<std::uint8_t> bytes);
    [[nodiscard]] bool Seek(std::uint64_t offset);
    void SeekOrThrow(std::uint64_t offset);
    [[nodiscard]] std::size_t ReadAt(std::uint64_t offset, std::span<std::uint8_t> bytes);
    [[nodiscard]] std::vector<std::uint8_t> ReadAt(std::uint64_t offset, std::size_t count);

  private:
    [[noreturn]] void Error(int error, const char* operation) const;
    void Admit();
    const std::filesystem::path path_;
#ifdef _WIN32
    void* handle_ = nullptr;
#else
    int handle_ = -1;
#endif
};

// Pins one regular file while its name may be replaced or removed.
// Construction rejects symbolic links and reparse points at the leaf.
// Hard links and parent directory aliases are allowed.
class SharedFileInput final : public std::istream {
  public:
    explicit SharedFileInput(const std::filesystem::path& path);
#ifndef _WIN32
    // Open the leaf relative to an already admitted directory descriptor.
    SharedFileInput(const std::filesystem::path& path, int parent_fd);
#endif
    ~SharedFileInput() override;
    SharedFileInput(const SharedFileInput&) = delete;
    SharedFileInput& operator=(const SharedFileInput&) = delete;
    SharedFileInput(SharedFileInput&&) = delete;
    SharedFileInput& operator=(SharedFileInput&&) = delete;
    [[nodiscard]] bool is_open() const noexcept;
    void close() noexcept;
    [[nodiscard]] std::uint64_t Size() const;
    [[nodiscard]] bool NamesFile(const std::filesystem::path& path) const;
    // Reposition with native error reporting. Clear stream state before using the stream interface again.
    void Reposition(std::uint64_t offset);
    // Read up to the requested size, allowing EOF and preserving native errors.
    [[nodiscard]] std::size_t ReadSome(std::span<std::uint8_t> bytes);

  private:
    class Buffer;
    std::unique_ptr<Buffer> buffer_;
};

// Read exactly the measured bytes and check for a trailing suffix.
[[nodiscard]] std::vector<std::uint8_t> ReadMeasuredFile(
    SharedFileHandle& input, std::uint64_t size, const std::filesystem::path& path);

class FileSizeLimitError : public std::range_error {
  public:
    using std::range_error::range_error;
};

// If supplied, the hook runs after regular-file admission and before sizing.
[[nodiscard]] std::optional<std::vector<std::uint8_t>> ReadOptionalRegularFile(
    const std::filesystem::path& path, std::uint64_t limit, std::string_view what,
    void (*after_open)(const std::filesystem::path&) = nullptr);

}  // namespace chunkdb
