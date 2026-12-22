// CRC32 throughput of each implementation this build and CPU can run, in
// MB/s, for buffers of 64 B, 1 KiB, 16 KiB and 1 MiB: the median of 9 runs.
//
//   chunkdb_crc32_bench [--runs N] [--bytes-per-run N]

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <string>
#include <vector>

#include "bench_args.hpp"
#include "bench_statistics.hpp"
#include "crc32_impl.hpp"

namespace {

using chunkdb::crc32_detail::Crc32ExtendWith;
using chunkdb::crc32_detail::Crc32Impl;

double MegabytesPerSecond(Crc32Impl impl, const std::vector<std::uint8_t>& buffer, std::size_t size,
                          std::size_t bytes_per_run, std::uint32_t* sink) {
    const std::size_t calls = std::max<std::size_t>(1, bytes_per_run / size);
    std::uint32_t crc = *sink;
    const auto start = std::chrono::steady_clock::now();
    for (std::size_t i = 0; i < calls; ++i) {
        crc = Crc32ExtendWith(impl, crc, buffer.data() + (i & 7U), size);
    }
    const std::chrono::duration<double> elapsed = std::chrono::steady_clock::now() - start;
    *sink = crc;
    return static_cast<double>(calls * size) / 1e6 / elapsed.count();
}

}  // namespace

int main(int argc, char** argv) {
    std::size_t runs = 9;
    std::size_t bytes_per_run = 256U << 20U;
    try {
        for (int i = 1; i < argc; ++i) {
            const std::string flag = argv[i];
            if (flag == "--help" || flag == "-h") {
                std::puts("Usage: chunkdb_crc32_bench [--runs N] [--bytes-per-run N]");
                return 0;
            }
            if (flag != "--runs" && flag != "--bytes-per-run") {
                throw std::invalid_argument("unknown argument: " + flag);
            }
            if (i + 1 >= argc) throw std::invalid_argument("missing value for " + flag);
            auto& value = flag == "--runs" ? runs : bytes_per_run;
            value = chunkdb::bench::ParseSize(argv[++i], flag.c_str());
        }
    } catch (const std::invalid_argument& error) {
        std::fprintf(stderr, "CRC32 benchmark failed: %s\n", error.what());
        return 2;
    }
    const std::size_t sizes[] = {64, 1024, 16 * 1024, 1024 * 1024};
    std::vector<std::uint8_t> buffer(sizes[3] + 8);
    for (std::size_t i = 0; i < buffer.size(); ++i) {
        buffer[i] = static_cast<std::uint8_t>(i * 2654435761U >> 13U);
    }
    std::uint32_t sink = 0;
    std::printf("%-8s %12s %12s %12s %12s   (MB/s, median of %zu)\n", "impl", "64 B", "1 KiB", "16 KiB", "1 MiB", runs);
    for (const Crc32Impl impl : chunkdb::crc32_detail::kAllCrc32Impls) {
        if (!chunkdb::crc32_detail::Crc32ImplAvailable(impl)) {
            continue;
        }
        std::printf("%-8s", chunkdb::crc32_detail::Crc32ImplName(impl));
        for (const std::size_t size : sizes) {
            std::vector<double> results;
            for (std::size_t run = 0; run < runs; ++run) {
                results.push_back(MegabytesPerSecond(impl, buffer, size, bytes_per_run, &sink));
            }
            std::sort(results.begin(), results.end());
            std::printf(" %12.0f", chunkdb::bench::PercentileFromSorted(results, 50.0));
        }
        std::printf("\n");
    }
    std::printf("active: %s (checksum %08x)\n", chunkdb::crc32_detail::Crc32ImplName(chunkdb::crc32_detail::ActiveCrc32Impl()),
                static_cast<unsigned>(sink));
    return 0;
}
