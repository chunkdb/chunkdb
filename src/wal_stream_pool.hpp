#pragma once

#include "chunk_store_internal.hpp"
#include "native_file_path.hpp"

namespace chunkdb {

[[nodiscard]] std::uintmax_t WalFileSize(NativeFilePath path, std::error_code& error);
[[nodiscard]] bool WalFileExists(NativeFilePath path, std::error_code& error);

}  // namespace chunkdb
