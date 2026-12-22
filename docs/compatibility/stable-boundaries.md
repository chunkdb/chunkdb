# Stable boundaries

The [durability contract](../DURABILITY_CONTRACT.md) applies throughout 2.x. The server supports one writer per data directory, [WATCH REPLICATION](../reference/feed/watch-replication.md#watch-replication) and single-table [follower APPLY](../reference/feed/apply.md#apply). Transactions can read and write several tables in one directory. Distributed commits and shared multi-writer operation are outside the contract.

Native platforms are Linux, macOS and Windows 10 or later. Native Windows TLS uses [MSYS2 UCRT64 and OpenSSL](../WINDOWS_NATIVE.md). The filesystem and devices must support the required durability operations.

[Metric names, types and label names](../EXPORTER.md#metrics) are stable within 2.x. Internal C++ symbols, diagnostic log text and benchmark results are outside this policy.
