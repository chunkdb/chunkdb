#pragma once

#ifdef _WIN32
#ifndef NOMINMAX
#define NOMINMAX
#endif
#include <windows.h>
#include <winternl.h>

#include <cstring>
#include <limits>
#include <stdexcept>
#include <string_view>
#include <system_error>

namespace chunkdb {

struct WindowsRelativeOpenApi {
    using Create = NTSTATUS (NTAPI*)(PHANDLE, ACCESS_MASK, POBJECT_ATTRIBUTES, PIO_STATUS_BLOCK,
        PLARGE_INTEGER, ULONG, ULONG, ULONG, ULONG, PVOID, ULONG);
    using Error = ULONG (WINAPI*)(NTSTATUS);
    Create create = nullptr;
    Error error = nullptr;

    WindowsRelativeOpenApi() {
        const auto module = GetModuleHandleW(L"ntdll.dll");
        if (module == nullptr)
            throw std::system_error(static_cast<int>(GetLastError()), std::system_category(), "find native I/O module");
        const auto create_address = GetProcAddress(module, "NtCreateFile");
        const auto error_address = GetProcAddress(module, "RtlNtStatusToDosError");
        if (!create_address || !error_address) throw std::runtime_error("native relative I/O capability unavailable");
        static_assert(sizeof(create) == sizeof(create_address));
        static_assert(sizeof(error) == sizeof(error_address));
        std::memcpy(&create, &create_address, sizeof(create));
        std::memcpy(&error, &error_address, sizeof(error));
    }
};

inline const WindowsRelativeOpenApi& GetWindowsRelativeOpenApi() {
    static const WindowsRelativeOpenApi api;
    return api;
}

struct WindowsRelativeOpenResult {
    HANDLE handle = INVALID_HANDLE_VALUE;
    DWORD error = ERROR_SUCCESS;
};

// NtCreateFile options used for synchronous opens of files or directories.
inline constexpr ULONG kRelativeDirectoryFile = 0x1U;
inline constexpr ULONG kRelativeSynchronousIo = 0x20U;
inline constexpr ULONG kRelativeNonDirectoryFile = 0x40U;
inline constexpr ULONG kRelativeOpenReparsePoint = 0x00200000U;

[[nodiscard]] inline WindowsRelativeOpenResult OpenWindowsRelative(HANDLE parent, std::wstring_view name,
    ACCESS_MASK access, ULONG share, ULONG disposition, ULONG options, PSECURITY_DESCRIPTOR security = nullptr) {
    if (name.empty() || name == L"." || name == L".." || name.find_first_of(L"/\\:") != std::wstring_view::npos ||
        name.find(L'\0') != std::wstring_view::npos)
        return {.error = ERROR_INVALID_NAME};
    if (name.size() > std::numeric_limits<USHORT>::max() / sizeof(wchar_t))
        return {.error = ERROR_FILENAME_EXCED_RANGE};
    UNICODE_STRING leaf{};
    leaf.Length = static_cast<USHORT>(name.size() * sizeof(wchar_t));
    leaf.MaximumLength = leaf.Length;
    leaf.Buffer = const_cast<PWSTR>(name.data());
    OBJECT_ATTRIBUTES attributes{};
    attributes.Length = sizeof(attributes);
    attributes.RootDirectory = parent;
    attributes.ObjectName = &leaf;
    attributes.Attributes = 0x40U;  // OBJ_CASE_INSENSITIVE.
    attributes.SecurityDescriptor = security;
    IO_STATUS_BLOCK status{};
    HANDLE handle = INVALID_HANDLE_VALUE;
    const auto& api = GetWindowsRelativeOpenApi();
    const auto result = api.create(&handle, access, &attributes, &status, nullptr, FILE_ATTRIBUTE_NORMAL,
        share, disposition, options, nullptr, 0U);
    if (result < 0) return {.error = api.error(result)};
    return {.handle = handle};
}

}  // namespace chunkdb
#endif
