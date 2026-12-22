#include "shared_file_input.hpp"

#include "chunk_store_internal.hpp"

#include <algorithm>
#include <array>
#include <cerrno>
#include <cstdint>
#include <limits>
#include <stdexcept>
#include <streambuf>
#include <system_error>

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include "windows_relative_io.hpp"
#else
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#endif

namespace chunkdb {
namespace {

std::filesystem::file_type PlainPathType(const std::filesystem::path& path) {
    using std::filesystem::file_type;
#ifdef _WIN32
    const auto attributes = GetFileAttributesW(path.c_str());
    if (attributes == INVALID_FILE_ATTRIBUTES) {
        const auto error = GetLastError();
        if (error == ERROR_FILE_NOT_FOUND || error == ERROR_PATH_NOT_FOUND) return file_type::not_found;
        throw std::filesystem::filesystem_error("cannot inspect path", path,
            std::error_code(static_cast<int>(error), std::system_category()));
    }
    if ((attributes & FILE_ATTRIBUTE_REPARSE_POINT) != 0U) return file_type::symlink;
    if ((attributes & FILE_ATTRIBUTE_DIRECTORY) != 0U) return file_type::directory;
    return (attributes & FILE_ATTRIBUTE_DEVICE) == 0U ? file_type::regular : file_type::unknown;
#else
    std::error_code error;
    const auto status = std::filesystem::symlink_status(path, error);
    if (error && error != std::errc::no_such_file_or_directory)
        throw std::filesystem::filesystem_error("cannot inspect path", path, error);
    return status.type();
#endif
}

}  // namespace

void RequireNoPathLinks(const std::filesystem::path& root, const std::filesystem::path& relative) {
    auto path = root;
    for (const auto& part : relative) {
        path /= part;
        const auto type = PlainPathType(path);
        if (type == std::filesystem::file_type::not_found) return;
        if (type == std::filesystem::file_type::symlink)
            throw std::invalid_argument("path contains a symlink or reparse point below its root: " + path.string());
    }
}

void RequirePlainPath(const std::filesystem::path& path, bool directory) {
    const auto expected = directory ? std::filesystem::file_type::directory : std::filesystem::file_type::regular;
    if (PlainPathType(path) != expected)
        throw std::runtime_error("missing or non-plain path " + path.string());
}

SharedFileHandle::SharedFileHandle(const std::filesystem::path& path, bool sequential) : path_(path) {
#ifdef _WIN32
    const auto handle = CreateFileW(path.c_str(), GENERIC_READ,
        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE, nullptr, OPEN_EXISTING,
        FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT | (sequential ? FILE_FLAG_SEQUENTIAL_SCAN : 0U),
        nullptr);
    if (handle == INVALID_HANDLE_VALUE) Error(static_cast<int>(GetLastError()), "open");
    handle_ = handle;
#else
    (void)sequential;
    handle_ = ::open(path.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (handle_ < 0) Error(errno, "open");
#endif
    Admit();
}

#ifdef _WIN32
SharedFileHandle::SharedFileHandle(const std::filesystem::path& label, void* parent, const std::filesystem::path& leaf)
    : path_(label) {
    const auto opened = OpenWindowsRelative(parent, leaf.native(),
        GENERIC_READ | SYNCHRONIZE, FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
        1U, kRelativeOpenReparsePoint | kRelativeSynchronousIo | kRelativeNonDirectoryFile);
    if (opened.handle == INVALID_HANDLE_VALUE) Error(static_cast<int>(opened.error), "open");
    handle_ = opened.handle;
    Admit();
}
#else
SharedFileHandle::SharedFileHandle(const std::filesystem::path& label, int parent, const std::filesystem::path& leaf)
    : path_(label) {
    handle_ = ::openat(parent, leaf.c_str(), O_RDONLY | O_CLOEXEC | O_NOFOLLOW | O_NONBLOCK);
    if (handle_ < 0) Error(errno, "open");
    Admit();
}
#endif

void SharedFileHandle::Admit() {
#ifdef _WIN32
    BY_HANDLE_FILE_INFORMATION information{};
    if (!GetFileInformationByHandle(handle_, &information)) {
        const auto error = static_cast<int>(GetLastError());
        Close();
        Error(error, "inspect");
    }
    const bool regular = GetFileType(handle_) == FILE_TYPE_DISK &&
        (information.dwFileAttributes & (FILE_ATTRIBUTE_DIRECTORY | FILE_ATTRIBUTE_REPARSE_POINT)) == 0U;
    if (!regular) {
        Close();
        throw std::runtime_error("shared file input is not a regular file: " + path_.string());
    }
#else
    struct stat information {};
    if (fstat(handle_, &information) != 0) {
        const auto error = errno;
        Close();
        Error(error, "inspect");
    }
    if (!S_ISREG(information.st_mode)) {
        Close();
        throw std::runtime_error("shared file input is not a regular file: " + path_.string());
    }
#endif
}

SharedFileHandle::~SharedFileHandle() { Close(); }

bool SharedFileHandle::IsOpen() const noexcept {
#ifdef _WIN32
    return handle_ != nullptr;
#else
    return handle_ >= 0;
#endif
}

void SharedFileHandle::Close() noexcept {
    if (!IsOpen()) return;
#ifdef _WIN32
    CloseHandle(handle_);
    handle_ = nullptr;
#else
    ::close(handle_);
    handle_ = -1;
#endif
}

[[noreturn]] void SharedFileHandle::Error(int error, const char* operation) const {
#ifdef _WIN32
    const auto& category = std::system_category();
#else
    const auto& category = std::generic_category();
#endif
    throw std::system_error(error, category,
        std::string("shared file input ") + operation + ": " + path_.string());
}

bool SharedFileHandle::SameFile(const SharedFileHandle& other) const {
#ifdef _WIN32
    BY_HANDLE_FILE_INFORMATION first{}, second{};
    if (!GetFileInformationByHandle(handle_, &first)) Error(static_cast<int>(GetLastError()), "inspect");
    if (!GetFileInformationByHandle(other.handle_, &second)) other.Error(static_cast<int>(GetLastError()), "inspect");
    return first.dwVolumeSerialNumber == second.dwVolumeSerialNumber &&
        first.nFileIndexHigh == second.nFileIndexHigh && first.nFileIndexLow == second.nFileIndexLow;
#else
    struct stat first {}, second {};
    if (fstat(handle_, &first) != 0) Error(errno, "inspect");
    if (fstat(other.handle_, &second) != 0) other.Error(errno, "inspect");
    return first.st_dev == second.st_dev && first.st_ino == second.st_ino;
#endif
}

std::uint64_t SharedFileHandle::Size() const {
#ifdef _WIN32
    LARGE_INTEGER size{};
    if (!GetFileSizeEx(handle_, &size)) Error(static_cast<int>(GetLastError()), "size");
    if (size.QuadPart < 0) throw std::runtime_error("shared file input has a negative size");
    return static_cast<std::uint64_t>(size.QuadPart);
#else
    struct stat information {};
    if (fstat(handle_, &information) != 0) Error(errno, "size");
    if (information.st_size < 0) throw std::runtime_error("shared file input has a negative size");
    return static_cast<std::uint64_t>(information.st_size);
#endif
}

std::size_t SharedFileHandle::Read(std::span<std::uint8_t> bytes) {
#ifdef _WIN32
    DWORD count = 0U;
    const auto requested = static_cast<DWORD>(std::min<std::size_t>(bytes.size(), MAXDWORD));
    if (!ReadFile(handle_, bytes.data(), requested, &count, nullptr))
        Error(static_cast<int>(GetLastError()), "read");
#else
    ssize_t count;
    const auto requested = std::min(bytes.size(), static_cast<std::size_t>(std::numeric_limits<ssize_t>::max()));
    do { count = ::read(handle_, bytes.data(), requested); } while (count < 0 && errno == EINTR);
    if (count < 0) Error(errno, "read");
#endif
    return static_cast<std::size_t>(count);
}

bool SharedFileHandle::Seek(std::uint64_t offset) {
#ifdef _WIN32
    if (offset > static_cast<std::uint64_t>(std::numeric_limits<LONGLONG>::max())) {
        SetLastError(ERROR_ARITHMETIC_OVERFLOW);
        return false;
    }
    LARGE_INTEGER position{};
    position.QuadPart = static_cast<LONGLONG>(offset);
    return SetFilePointerEx(handle_, position, nullptr, FILE_BEGIN) != 0;
#else
    if (offset > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max())) {
        errno = EOVERFLOW;
        return false;
    }
    return lseek(handle_, static_cast<off_t>(offset), SEEK_SET) >= 0;
#endif
}

void SharedFileHandle::SeekOrThrow(std::uint64_t offset) {
    if (Seek(offset)) return;
#ifdef _WIN32
    Error(static_cast<int>(GetLastError()), "seek");
#else
    Error(errno, "seek");
#endif
}

std::size_t SharedFileHandle::ReadAt(std::uint64_t offset, std::span<std::uint8_t> bytes) {
    if (bytes.empty()) return 0U;
#ifdef _WIN32
    if (!Seek(offset)) Error(static_cast<int>(GetLastError()), "seek");
#endif
    std::size_t at = 0U;
    while (at < bytes.size()) {
#ifdef _WIN32
        const auto read = Read(bytes.subspan(at));
#else
        if (offset > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max()) ||
            at > static_cast<std::uint64_t>(std::numeric_limits<off_t>::max()) - offset)
            Error(EOVERFLOW, "seek");
        const auto requested = std::min(bytes.size() - at, static_cast<std::size_t>(std::numeric_limits<ssize_t>::max()));
        ssize_t count;
        do {
            count = pread(handle_, bytes.data() + at, requested, static_cast<off_t>(offset + at));
        } while (count < 0 && errno == EINTR);
        if (count < 0) Error(errno, "read");
        const auto read = static_cast<std::size_t>(count);
#endif
        if (read == 0U) break;
        at += read;
    }
    return at;
}

std::vector<std::uint8_t> SharedFileHandle::ReadAt(std::uint64_t offset, std::size_t count) {
    std::vector<std::uint8_t> bytes(count);
    bytes.resize(ReadAt(offset, bytes));
    return bytes;
}

class SharedFileInput::Buffer final : public std::streambuf {
  public:
    explicit Buffer(const std::filesystem::path& path) : file_(path, /*sequential=*/true) { Empty(); }
#ifndef _WIN32
    Buffer(const std::filesystem::path& path, int parent_fd)
        : file_(path, parent_fd, path.filename()) { Empty(); }
#endif
    [[nodiscard]] bool IsOpen() const noexcept { return file_.IsOpen(); }
    [[nodiscard]] std::uint64_t Size() const { return file_.Size(); }
    [[nodiscard]] bool NamesFile(const std::filesystem::path& path) const {
        const SharedFileHandle current(path);
        return current.IsOpen() && file_.SameFile(current);
    }
    void Close() noexcept { file_.Close(); Empty(); }
    void Reposition(std::uint64_t offset) {
        if (offset == native_position_ - static_cast<std::uint64_t>(egptr() - gptr())) return;
        file_.SeekOrThrow(offset);
        native_position_ = offset;
        Empty();
    }

    std::size_t ReadSome(char* bytes, std::size_t size) {
        if (size == 0U || !IsOpen()) return 0U;
        if (gptr() != egptr() || size < bytes_.size())
            return static_cast<std::size_t>(sgetn(bytes, static_cast<std::streamsize>(size)));
        std::size_t at = 0U;
        while (at < size) {
            const auto read = ReadNative(bytes + at, size - at);
            if (read == 0U) break;
            at += read;
        }
        return at;
    }
  private:
    void Empty() noexcept { setg(bytes_.data(), bytes_.data(), bytes_.data()); }
    std::size_t ReadNative(char* bytes, std::size_t size) {
        const auto read = file_.Read({reinterpret_cast<std::uint8_t*>(bytes), size});
        if (read > static_cast<std::uint64_t>(std::numeric_limits<off_type>::max()) - native_position_)
            throw std::overflow_error("shared file input position exceeds the stream range");
        native_position_ += read;
        return read;
    }
    int_type underflow() override {
        if (gptr() != egptr()) return traits_type::to_int_type(*gptr());
        if (!IsOpen()) return traits_type::eof();
        const auto read = ReadNative(bytes_.data(), bytes_.size());
        if (read == 0U) return traits_type::eof();
        setg(bytes_.data(), bytes_.data(), bytes_.data() + read);
        return traits_type::to_int_type(*gptr());
    }
    pos_type seekoff(off_type offset, std::ios_base::seekdir direction, std::ios_base::openmode mode) override {
        static_assert(std::numeric_limits<off_type>::is_signed && std::numeric_limits<off_type>::digits <= 63);
        if (!IsOpen() || mode != std::ios_base::in) return pos_type(off_type(-1));
        std::uint64_t base;
        if (direction == std::ios_base::beg) base = 0U;
        else if (direction == std::ios_base::cur)
            base = native_position_ - static_cast<std::uint64_t>(egptr() - gptr());
        else if (direction == std::ios_base::end) base = file_.Size();
        else return pos_type(off_type(-1));
        std::uint64_t target;
        const auto maximum = static_cast<std::uint64_t>(std::numeric_limits<off_type>::max());
        if (offset < 0) {
            const auto magnitude = static_cast<std::uint64_t>(-(offset + 1)) + 1U;
            if (magnitude > base) return pos_type(off_type(-1));
            target = base - magnitude;
        } else {
            const auto magnitude = static_cast<std::uint64_t>(offset);
            if (base > maximum || magnitude > maximum - base) return pos_type(off_type(-1));
            target = base + magnitude;
        }
        if (target > maximum) return pos_type(off_type(-1));
        if (!Seek(target)) return pos_type(off_type(-1));
        return pos_type(static_cast<off_type>(target));
    }
    bool Seek(std::uint64_t target) {
        if (target == native_position_ && gptr() == egptr()) return true;
        if (!file_.Seek(target)) return false;
        native_position_ = target;
        Empty();
        return true;
    }
    pos_type seekpos(pos_type position, std::ios_base::openmode mode) override {
        return seekoff(static_cast<off_type>(position), std::ios_base::beg, mode);
    }
    SharedFileHandle file_;
    std::array<char, 8192> bytes_{};
    std::uint64_t native_position_ = 0U;
};

SharedFileInput::SharedFileInput(const std::filesystem::path& path)
    : std::istream(nullptr), buffer_(std::make_unique<Buffer>(path)) { rdbuf(buffer_.get()); }
#ifndef _WIN32
SharedFileInput::SharedFileInput(const std::filesystem::path& path, int parent_fd)
    : std::istream(nullptr), buffer_(std::make_unique<Buffer>(path, parent_fd)) { rdbuf(buffer_.get()); }
#endif
SharedFileInput::~SharedFileInput() = default;
bool SharedFileInput::is_open() const noexcept { return buffer_->IsOpen(); }
void SharedFileInput::close() noexcept { buffer_->Close(); }
std::uint64_t SharedFileInput::Size() const { return buffer_->Size(); }
bool SharedFileInput::NamesFile(const std::filesystem::path& path) const { return buffer_->NamesFile(path); }
void SharedFileInput::Reposition(std::uint64_t offset) { buffer_->Reposition(offset); }
std::size_t SharedFileInput::ReadSome(std::span<std::uint8_t> bytes) {
    if (bytes.size() > static_cast<std::uint64_t>(std::numeric_limits<std::streamsize>::max()))
        throw std::length_error("shared file input read exceeds the stream range");
    return buffer_->ReadSome(reinterpret_cast<char*>(bytes.data()), bytes.size());
}
std::vector<std::uint8_t> ReadMeasuredFile(
    SharedFileHandle& input, std::uint64_t size, const std::filesystem::path& path) {
    if (size > std::vector<std::uint8_t>{}.max_size())
        throw std::length_error("file exceeds the addressable buffer size");
    auto bytes = input.ReadAt(0U, static_cast<std::size_t>(size));
    std::uint8_t extra{};
    if (bytes.size() != size || input.ReadAt(size, {&extra, 1U}) != 0U)
        throw std::runtime_error("file changed size while reading: " + path.string());
    return bytes;
}

namespace {
std::vector<std::uint8_t> ReadBoundedFile(
    SharedFileHandle& input, const std::filesystem::path& path, std::uint64_t limit, std::string_view what) {
    const auto size = input.Size();
    if (size > limit)
        throw FileSizeLimitError(std::string(what) + " " + path.string() + " is " + std::to_string(size) +
            " bytes, more than " + std::to_string(limit));
    return ReadMeasuredFile(input, size, path);
}
}  // namespace

std::vector<std::uint8_t> LoadFile(const std::filesystem::path& path, std::uint64_t limit) {
    SharedFileHandle input(path);
    return ReadBoundedFile(input, path, limit, "file");
}

std::optional<std::vector<std::uint8_t>> ReadOptionalRegularFile(
    const std::filesystem::path& path, std::uint64_t limit, std::string_view what,
    void (*after_open)(const std::filesystem::path&)) {
    std::optional<SharedFileHandle> input;
    try {
        input.emplace(path);
    } catch (const std::system_error& error) {
        if (error.code() == std::errc::no_such_file_or_directory) return std::nullopt;
        throw;
    } catch (const std::runtime_error& error) {
        throw std::runtime_error(std::string(what) + ": " + error.what());
    }
    if (after_open) after_open(path);
    return ReadBoundedFile(*input, path, limit, what);
}

}  // namespace chunkdb
