cmake_minimum_required(VERSION 3.20)
project(chunk VERSION 2.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

option(CHUNKDB_BUILD_TESTS "Build chunkdb tests" ON)
option(CHUNKDB_WITH_TLS "Enable TLS support (OpenSSL)" ON)
option(CHUNKDB_WERROR "Treat compiler warnings as errors" OFF)
option(CHUNKDB_TXN_CONCURRENCY_GDB "Run the txn_concurrency smoke test under GDB" OFF)
option(CHUNKDB_FUZZ "Build local libFuzzer parser/decoder harnesses (Clang)" OFF)
if(CHUNKDB_FUZZ)
    if(NOT CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        message(FATAL_ERROR "CHUNKDB_FUZZ requires Clang with libFuzzer, AddressSanitizer and UndefinedBehaviorSanitizer")
    endif()
    add_compile_options(-fsanitize=fuzzer-no-link,address,undefined -fno-omit-frame-pointer)
    add_link_options(-fsanitize=address,undefined)
endif()
option(
    CHUNKDB_MINGW_SERIAL_CHUNK_LOCKS
    "Use serialized chunk locking on MinGW instead of std::shared_mutex"
    ON
)
option(CHUNKDB_ENABLE_PACKAGING "Enable CPack archive packaging configuration" ON)
if(CHUNKDB_ENABLE_PACKAGING)
    include(GNUInstallDirs)
endif()
# Benchmark builds only: every commit takes a fixed time per chunk instead of
# the wall clock, so a paired budget run measures the commit-time bookkeeping.
option(CHUNKDB_BENCH_CONSTANT_COMMIT_TIME "Benchmark only: fixed commit times, not for serving data" OFF)
if(CHUNKDB_BENCH_CONSTANT_COMMIT_TIME)
    message(WARNING "CHUNKDB_BENCH_CONSTANT_COMMIT_TIME is for benchmark comparisons only: commit times are not wall-clock times")
    add_compile_definitions(CHUNKDB_BENCH_CONSTANT_COMMIT_TIME=1)
endif()
# Failure injection read from CHUNKDB_FAILPOINT_* environment variables, used
# by the tests; without it the engine never reads them.
option(CHUNKDB_FAILPOINTS "Compile test failure injection into the engine" ${CHUNKDB_BUILD_TESTS})
# Every test links the whole core. With sanitizers that is hundreds of MiB per
# program, so their CI build shares it.
option(CHUNKDB_SHARED_CORE "Build the core and tools libraries as shared libraries, for sanitizer test builds" OFF)
set(CHUNKDB_LIBRARY_TYPE STATIC)
if(CHUNKDB_SHARED_CORE)
    set(CHUNKDB_LIBRARY_TYPE SHARED)
endif()
if(CHUNKDB_FAILPOINTS)
    add_compile_definitions(CHUNKDB_FAILPOINTS=1)
endif()
if(CHUNKDB_BUILD_TESTS AND NOT CHUNKDB_FAILPOINTS)
    message(FATAL_ERROR "the tests inject failures: CHUNKDB_BUILD_TESTS needs CHUNKDB_FAILPOINTS")
endif()

if(MSVC)
    add_compile_options(/W4)
    if(CHUNKDB_WERROR)
        add_compile_options(/WX)
    endif()
else()
    add_compile_options(-Wall -Wextra)
    if(CHUNKDB_WERROR)
        add_compile_options(-Werror)
    endif()
endif()

add_library(chunkdb_core ${CHUNKDB_LIBRARY_TYPE}
    src/aggregate.cpp
    src/area_copy.cpp
    src/atomic_write.cpp
    src/barrier.cpp
    src/backup_create.cpp
    src/backup_records.cpp
    src/backup_restore.cpp
    src/bit_codec.cpp
    src/block_checks.cpp
    src/block_filter.cpp
    src/block_selection.cpp
    src/read_plan.cpp
    src/block_ops.cpp
    src/checked_shared_mutex.cpp
    src/checkpoint.cpp
    src/chunk_cache.cpp
    src/chunk_coordinate_index.cpp
    src/coordinate_index_store.cpp
    src/coordinate_hash.cpp
    src/chunk_format.cpp
    src/chunk_form.cpp
    src/chunk_scale.cpp
    src/typed_chunk_form.cpp
    src/sectioned_chunk_form.cpp
    src/txn_intent_format.cpp
    src/populated_index_format.cpp
    src/archive_base_format.cpp
    src/archive_txn_cuts.cpp
    src/commit_group_identity.cpp
    src/commit_group_format.cpp
    src/commit_request_fingerprint.cpp
    src/commit_group_journal.cpp
    src/commit_group_coordinator.cpp
    src/commit_group_recovery.cpp
    src/commit_group_owner_format.cpp
    src/commit_owner_value_format.cpp
    src/commit_owner_artifact_io.cpp
    src/commit_owner_artifact_identity.cpp
    src/commit_owner_bootstrap_format.cpp
    src/commit_owner_bootstrap.cpp
    src/commit_owner_context.cpp
    src/chunk_file_header.cpp
    src/feed_protocol.cpp
    src/change_feed.cpp
    src/catalog_feed.cpp
    src/catalog_revision.cpp
    src/catalog_apply.cpp
    src/feed_slot_partitions.cpp
    src/feed_slot_records.cpp
    src/feed_slots.cpp
    src/slot_watch.cpp
    src/feed_archive.cpp
    src/feed_prefix.cpp
    src/chunk_ops.cpp
    src/chunk_scan.cpp
    src/chunk_store.cpp
    src/conditional_intent.cpp
    src/rollback_preflight.cpp
    src/crc32.cpp
    src/crc32_armv8.cpp
    src/crc32_clmul.cpp
    src/crypto.cpp
    src/scram.cpp
    src/users.cpp
    src/user_registry.cpp
    src/user_admission.cpp
    src/verify.cpp
    src/verify_archive.cpp
    src/chunk_check.cpp
    src/quarantine_record.cpp
    src/durability_io.cpp
    src/file_permissions.cpp
    src/audit_log.cpp
    src/engine.cpp
    src/engine_cql.cpp
    src/engine_sessions.cpp
    src/eviction.cpp
    src/expiry.cpp
    src/chunk_vars.cpp
    src/feature_flags.cpp
    src/feature_activation_records.cpp
    src/replication_group.cpp
    src/replication_metrics.cpp
    src/replication_election.cpp
    src/file_layout.cpp
    src/geometry.cpp
    src/lifecycle_log.cpp
    src/logging.cpp
    src/maintenance.cpp
    src/maintenance_pool.cpp
    src/metrics.cpp
    src/process_lock.cpp
    src/protocol.cpp
    src/server_phase.cpp
    src/request_framing.cpp
    src/reply_stream.cpp
    src/replication_push.cpp
    src/returning.cpp
    src/snapshot_generation.cpp
    src/shared_file_input.cpp
    src/store_manifest.cpp
    src/statement_control.cpp
    src/chunk_layout.cpp
    src/chunk_columns.cpp
    src/cql.cpp
    src/expr.cpp
    src/expr_eval.cpp
    src/schema.cpp
    src/store_resources.cpp
    src/table_catalog.cpp
    src/table_expiry.cpp
    src/catalog_txn_snapshot.cpp
    src/table_chunk_columns.cpp
    src/table_follower_schema.cpp
    src/table_tombstones.cpp
    src/table_catalog_group_migrations.cpp
    src/table_catalog_migrations.cpp
    src/table_catalog_restore.cpp
    src/table_catalog_features.cpp
    src/table_catalog_slots.cpp
    src/table_catalog_ranges.cpp
    src/table_swap_guard.cpp
    src/migrations_records.cpp
    src/migrations_apply.cpp
    src/uri.cpp
    src/txn_commit.cpp
    src/commit_txn.cpp
    src/txn_group.cpp
    src/txn_requests.cpp
    src/txn_block_rows.cpp
    src/txn_block_memory.cpp
    src/txn_block_deltas.cpp
    src/chunk_storage_allocator.cpp
    src/txn_original_variables.cpp
    src/txn_retained_state.cpp
    src/txn_block_stage.cpp
    src/txn_history.cpp
    src/txn_intent.cpp
    src/version_clock.cpp
    src/wal_replay.cpp
    src/wal_stream_replay.cpp
    src/wal_prefix.cpp
    src/wal_stream_pool.cpp
    src/wal_durability_pin.cpp
    src/wal_writer.cpp
    src/shared_durability_log.cpp
    src/world_read.cpp
    src/world_read_3d.cpp
    src/zrle.cpp
    src/secondary_index.cpp
    src/table_disk_guard.cpp
    src/wal_archive.cpp
    src/table_indexes.cpp
    src/table_stats.cpp
    src/replication_directory_log.cpp
    src/replication_indexes.cpp
    src/replication_log_segments.cpp
    src/replication_write_entry.cpp
    src/replication_writes.cpp
    src/replication_reads.cpp
    src/managed_commit.cpp
    src/replication_genesis.cpp
    src/replication_catalog_replay.cpp
    src/replication_members.cpp
    src/range_map.cpp
    src/range_records.cpp
    src/range_change.cpp
    src/range_route.cpp
    src/cluster_report.cpp
    src/shared_definition.cpp
    src/table_catalog_definitions.cpp
    src/range_store.cpp
    src/table_part.cpp
    src/replication_peer_secret.cpp
    src/replication_snapshot.cpp
    src/replication_startup.cpp
    src/replication_tree.cpp
    src/replication_transfer.cpp
)

target_include_directories(chunkdb_core
    PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
)

# Keep the mutex type consistent between the core and consumers, including
# test targets that undefine NDEBUG even in release configurations.
set(CHUNKDB_SHARED_MUTEX_CHECK_CONFIG "$<OR:$<CONFIG:Debug>,$<STREQUAL:$<CONFIG>,>>")
target_compile_definitions(chunkdb_core
    PUBLIC "$<${CHUNKDB_SHARED_MUTEX_CHECK_CONFIG}:CHUNKDB_CHECK_SHARED_MUTEX_OWNERS>"
)

if(WIN32)
    # Auth-failure source bucketing uses inet_pton/inet_ntop (ws2_32).
    target_link_libraries(chunkdb_core PUBLIC ws2_32 bcrypt advapi32)
endif()

if(MINGW)
    target_compile_definitions(
        chunkdb_core
        PUBLIC CHUNKDB_MINGW_SERIAL_CHUNK_LOCKS=$<IF:$<BOOL:${CHUNKDB_MINGW_SERIAL_CHUNK_LOCKS}>,1,0>
    )
elseif(CHUNKDB_MINGW_SERIAL_CHUNK_LOCKS)
    message(STATUS "CHUNKDB_MINGW_SERIAL_CHUNK_LOCKS is ignored on non-MinGW platforms")
endif()

add_executable(chunkdb_server
    src/main.cpp
    src/chunk_connection.cpp
    src/cluster_link.cpp
    src/replication_receiver.cpp
    src/server.cpp
    src/server_socket.cpp
    src/server_tls.cpp
    src/server_poller.cpp
    src/server_idle.cpp
    src/server_feed.cpp
    src/server_connection.cpp src/proxy_protocol.cpp
)

target_link_libraries(chunkdb_server PRIVATE chunkdb_core)
target_compile_definitions(
    chunkdb_server
    PRIVATE
        CHUNKDB_VERSION_STR="${PROJECT_VERSION}"
        CHUNKDB_BUILD_TYPE_STR="$<IF:$<BOOL:${CMAKE_BUILD_TYPE}>,${CMAKE_BUILD_TYPE},unknown>"
)

add_library(chunkdb_bench_data_dir STATIC bench/bench_data_dir.cpp)
target_include_directories(chunkdb_bench_data_dir PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(chunkdb_bench_data_dir PRIVATE chunkdb_core)

add_executable(chunkdb_bench
    bench/chunkdb_bench.cpp
)
target_link_libraries(chunkdb_bench PRIVATE chunkdb_core chunkdb_bench_data_dir)

add_executable(chunkdb_large_world_bench
    bench/large_world_bench.cpp
    bench/server_bench_system.cpp
)
add_executable(chunkdb_maintenance_bench bench/maintenance_bench.cpp)
target_link_libraries(chunkdb_maintenance_bench PRIVATE chunkdb_core)
target_link_libraries(chunkdb_large_world_bench PRIVATE chunkdb_core chunkdb_bench_data_dir)
target_include_directories(chunkdb_large_world_bench PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)

# Keep the global allocator replacement out of the stock timing benchmark.
# Compile the tagged WAL allocation sites here so server objects have no probes.
add_executable(chunkdb_large_world_heap_bench
    bench/large_world_bench.cpp
    bench/heap_accounting.cpp
    bench/server_bench_system.cpp
    src/file_layout.cpp
    src/wal_stream_pool.cpp
)
target_compile_definitions(chunkdb_large_world_heap_bench PRIVATE CHUNKDB_BENCH_HEAP_ACCOUNTING=1)
target_include_directories(chunkdb_large_world_heap_bench PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/bench
    ${CMAKE_CURRENT_SOURCE_DIR}/src)
target_link_libraries(chunkdb_large_world_heap_bench PRIVATE chunkdb_core chunkdb_bench_data_dir)
if(MINGW)
    # Keep filesystem allocations and frees on the executable's matched new/delete.
    target_link_options(chunkdb_large_world_heap_bench PRIVATE -static-libstdc++ -static-libgcc)
endif()

add_executable(chunkdb_compression_bench
    bench/compression_bench.cpp
)
target_link_libraries(chunkdb_compression_bench PRIVATE chunkdb_core)

add_executable(chunkdb_crc32_bench
    bench/crc32_bench.cpp
)
target_link_libraries(chunkdb_crc32_bench PRIVATE chunkdb_core)
target_include_directories(chunkdb_crc32_bench PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)

# Offline tools.
add_library(chunkdb_tools ${CHUNKDB_LIBRARY_TYPE}
    src/admin.cpp
)
target_link_libraries(chunkdb_tools PUBLIC chunkdb_core)
target_include_directories(chunkdb_tools PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/src)

add_executable(chunkdb_verify src/verify_main.cpp)
target_link_libraries(chunkdb_verify PRIVATE chunkdb_tools)

add_executable(chunkdb_restore src/restore_main.cpp)
target_link_libraries(chunkdb_restore PRIVATE chunkdb_tools)

add_executable(chunkdb_admin src/admin_main.cpp)
target_link_libraries(chunkdb_admin PRIVATE chunkdb_tools)

add_executable(chunkdb_exporter
    src/exporter_main.cpp
    src/exporter_client.cpp
    src/chunk_connection.cpp
    src/metrics_http.cpp
    src/server_socket.cpp
    src/server_poller.cpp
)
target_link_libraries(chunkdb_exporter PRIVATE chunkdb_core)
target_include_directories(chunkdb_exporter PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)

add_library(chunkdb_server_bench_lib STATIC
    bench/server_bench_lib.cpp
    bench/server_bench_system.cpp
    src/server.cpp
    src/server_socket.cpp
    src/server_tls.cpp
    src/server_poller.cpp
    src/server_idle.cpp
    src/server_feed.cpp
    src/server_connection.cpp src/proxy_protocol.cpp
)
target_link_libraries(chunkdb_server_bench_lib PUBLIC chunkdb_core PRIVATE chunkdb_bench_data_dir)
target_include_directories(chunkdb_server_bench_lib PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
# Refresh source provenance at build time, including incremental builds after a commit.
add_custom_target(chunkdb_bench_metadata
    COMMAND ${CMAKE_COMMAND}
        "-DCHUNKDB_SOURCE_DIR=${CMAKE_CURRENT_SOURCE_DIR}"
        "-DCHUNKDB_OUTPUT_DIR=${CMAKE_CURRENT_BINARY_DIR}/generated/chunkdb"
        -P "${CMAKE_CURRENT_SOURCE_DIR}/cmake/bench_metadata.cmake"
    BYPRODUCTS "${CMAKE_CURRENT_BINARY_DIR}/generated/chunkdb/bench_build.hpp"
    VERBATIM)
add_dependencies(chunkdb_server_bench_lib chunkdb_bench_metadata)
target_include_directories(chunkdb_server_bench_lib PRIVATE "${CMAKE_CURRENT_BINARY_DIR}/generated")
target_compile_definitions(chunkdb_server_bench_lib PRIVATE
    CHUNKDB_BENCH_BUILD_TYPE="$<IF:$<BOOL:$<CONFIG>>,$<CONFIG>,unknown>")

# Prices the chunk-level map lookups of point reads and writes
# (docs/design/COLUMNS_DESIGN.md, "Positions instead of keys").
add_executable(chunkdb_chunk_map_bench bench/chunk_map_bench.cpp)
target_link_libraries(chunkdb_chunk_map_bench PRIVATE chunkdb_core chunkdb_bench_data_dir)
add_dependencies(chunkdb_chunk_map_bench chunkdb_bench_metadata)
target_include_directories(chunkdb_chunk_map_bench PRIVATE
    "${CMAKE_CURRENT_BINARY_DIR}/generated"
    "${CMAKE_CURRENT_SOURCE_DIR}/src")
target_compile_definitions(chunkdb_chunk_map_bench PRIVATE
    CHUNKDB_BENCH_BUILD_TYPE="$<IF:$<BOOL:$<CONFIG>>,$<CONFIG>,unknown>")


add_executable(chunkdb_server_bench
    bench/chunkdb_server_bench.cpp
)
target_link_libraries(chunkdb_server_bench PRIVATE chunkdb_server_bench_lib)

# Compares two chunkdb_server_bench builds on the hot-path budgets
# (CONTRIBUTING.md, "Hot-path budgets").
add_library(chunkdb_budget_compare_lib STATIC
    bench/budget_compare_lib.cpp
    bench/budget_compare_system.cpp
    bench/budget_compare_value.cpp
)
target_link_libraries(chunkdb_budget_compare_lib PUBLIC chunkdb_core)
target_include_directories(chunkdb_budget_compare_lib
    PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/bench
    PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
# The paired statistics reproduce the earlier comparator bit for bit: no fused
# multiply-add contraction.
if(NOT MSVC)
    target_compile_options(chunkdb_budget_compare_lib PRIVATE -ffp-contract=off)
endif()
add_executable(chunkdb_budget_compare bench/chunkdb_budget_compare.cpp)
target_link_libraries(chunkdb_budget_compare PRIVATE chunkdb_budget_compare_lib)

if(WIN32)
    target_link_libraries(chunkdb_server PRIVATE ws2_32)
    target_link_libraries(chunkdb_server_bench_lib PUBLIC ws2_32)
    target_link_libraries(chunkdb_budget_compare_lib PUBLIC ws2_32 shell32)
    target_link_libraries(chunkdb_large_world_bench PRIVATE psapi)
    target_link_libraries(chunkdb_large_world_heap_bench PRIVATE psapi)
endif()

if(CHUNKDB_WITH_TLS)
    find_package(OpenSSL)
    if(OpenSSL_FOUND)
        target_link_libraries(chunkdb_server PRIVATE OpenSSL::SSL OpenSSL::Crypto)
        target_compile_definitions(chunkdb_server PRIVATE CHUNKDB_WITH_OPENSSL=1)
        target_link_libraries(chunkdb_exporter PRIVATE OpenSSL::SSL OpenSSL::Crypto)
        target_compile_definitions(chunkdb_exporter PRIVATE CHUNKDB_WITH_OPENSSL=1)

        target_link_libraries(chunkdb_server_bench_lib PUBLIC OpenSSL::SSL OpenSSL::Crypto)
        target_compile_definitions(chunkdb_server_bench_lib PRIVATE CHUNKDB_WITH_OPENSSL=1)

        target_link_libraries(chunkdb_budget_compare_lib PUBLIC OpenSSL::Crypto)
        target_compile_definitions(chunkdb_budget_compare_lib PRIVATE CHUNKDB_WITH_OPENSSL=1)
    else()
        message(WARNING "OpenSSL not found; server targets will build without TLS support")
    endif()
endif()

if(CHUNKDB_BUILD_TESTS)
    enable_testing()

    # A crash registration also supplies its executable target to the CI build.
    function(chunkdb_add_crash_test name target)
        add_test(NAME ${name} COMMAND ${target} ${ARGN})
        set_tests_properties(${name} PROPERTIES LABELS "crash")
        set_property(GLOBAL PROPERTY "CHUNKDB_CRASH_TARGET_${name}" "${target}")
    endfunction()

    add_executable(chunkdb_backup_test tests/backup_tests.cpp)
    target_link_libraries(chunkdb_backup_test PRIVATE chunkdb_tools)
    add_test(NAME backup COMMAND chunkdb_backup_test)
    set_tests_properties(backup PROPERTIES TIMEOUT 300 LABELS "smoke")

    add_executable(chunkdb_backup_crash_test tests/backup_crash_tests.cpp)
    target_link_libraries(chunkdb_backup_crash_test PRIVATE chunkdb_tools)
    chunkdb_add_crash_test(backup_crash chunkdb_backup_crash_test)
    set_tests_properties(backup_crash PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_backup_migrations_test tests/backup_migrations_tests.cpp)
    target_link_libraries(chunkdb_backup_migrations_test PRIVATE chunkdb_tools)
    target_include_directories(chunkdb_backup_migrations_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME backup_migrations COMMAND chunkdb_backup_migrations_test)
    set_tests_properties(backup_migrations PROPERTIES TIMEOUT 120 LABELS "smoke")

    add_executable(chunkdb_backup_restore_test tests/backup_restore_tests.cpp)
    target_link_libraries(chunkdb_backup_restore_test PRIVATE chunkdb_tools)
    add_test(NAME backup_restore COMMAND chunkdb_backup_restore_test)
    set_tests_properties(backup_restore PROPERTIES TIMEOUT 180 LABELS "smoke")
    if(WIN32)
        add_test(NAME backup_staging_owner_reparse COMMAND chunkdb_backup_test --staging-owner-regression)
        add_test(NAME backup_restore_root_reparse COMMAND chunkdb_backup_restore_test roots)
        add_test(NAME backup_restore_inventory_reparse COMMAND chunkdb_backup_restore_test reparse)
        add_test(NAME backup_restore_extended_roots COMMAND chunkdb_backup_restore_test extended)
        add_test(NAME backup_configured_root_reparse COMMAND chunkdb_backup_restore_test configured-roots)
        add_test(NAME backup_source_reparse_race COMMAND chunkdb_backup_restore_test source-reparse)
        add_test(NAME backup_directory_ancestor_race COMMAND chunkdb_backup_restore_test ancestor-reparse)
        add_test(NAME backup_staging_cleanup_reparse COMMAND chunkdb_backup_test --staging-cleanup-alias)
        add_test(NAME backup_staging_cleanup_root_reparse COMMAND chunkdb_backup_test --staging-cleanup-root)
        set_tests_properties(backup_staging_owner_reparse backup_restore_root_reparse backup_restore_inventory_reparse backup_restore_extended_roots backup_configured_root_reparse backup_source_reparse_race backup_directory_ancestor_race backup_staging_cleanup_reparse backup_staging_cleanup_root_reparse
            PROPERTIES TIMEOUT 60 LABELS "smoke")
    endif()

    add_executable(chunkdb_restore_crash_test tests/restore_crash_tests.cpp)
    target_link_libraries(chunkdb_restore_crash_test PRIVATE chunkdb_tools)
    add_dependencies(chunkdb_restore_crash_test chunkdb_restore)
    chunkdb_add_crash_test(restore_crash chunkdb_restore_crash_test)
    set_tests_properties(restore_crash PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_restore_table_test tests/restore_table_tests.cpp)
    target_link_libraries(chunkdb_restore_table_test PRIVATE chunkdb_tools)
    add_test(NAME restore_table COMMAND chunkdb_restore_table_test)
    set_tests_properties(restore_table PROPERTIES TIMEOUT 300 LABELS "smoke")

    add_executable(chunkdb_restore_table_crash_test tests/restore_table_crash_tests.cpp)
    target_link_libraries(chunkdb_restore_table_crash_test PRIVATE chunkdb_tools)
    chunkdb_add_crash_test(restore_table_crash chunkdb_restore_table_crash_test)
    set_tests_properties(restore_table_crash PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_restore_table_area_test tests/restore_table_area_tests.cpp)
    target_link_libraries(chunkdb_restore_table_area_test PRIVATE chunkdb_tools)
    target_include_directories(chunkdb_restore_table_area_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_dependencies(chunkdb_restore_table_area_test chunkdb_restore)
    chunkdb_add_crash_test(restore_table_area chunkdb_restore_table_area_test $<TARGET_FILE:chunkdb_restore>)
    set_tests_properties(restore_table_area PROPERTIES TIMEOUT 180)

    add_executable(chunkdb_check_table_test tests/check_table_tests.cpp)
    target_link_libraries(chunkdb_check_table_test PRIVATE chunkdb_tools)
    target_include_directories(chunkdb_check_table_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME check_table COMMAND chunkdb_check_table_test)
    set_tests_properties(check_table PROPERTIES TIMEOUT 120 LABELS "smoke")

    add_executable(chunkdb_backup_skip_damaged_test tests/backup_skip_damaged_tests.cpp)
    target_link_libraries(chunkdb_backup_skip_damaged_test PRIVATE chunkdb_tools)
    target_include_directories(chunkdb_backup_skip_damaged_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME backup_skip_damaged COMMAND chunkdb_backup_skip_damaged_test)
    set_tests_properties(backup_skip_damaged PROPERTIES TIMEOUT 120 LABELS "smoke")

    add_executable(chunkdb_geometry_bit_test tests/geometry_bit_tests.cpp)
    target_link_libraries(chunkdb_geometry_bit_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_geometry_bit_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME geometry_bit COMMAND chunkdb_geometry_bit_test)

    foreach(cache IN ITEMS
        coordinate_hash
        coordinate_hash_seed
        large_chunk_cache
    )
        add_executable(chunkdb_${cache}_test tests/${cache}_tests.cpp)
        target_link_libraries(chunkdb_${cache}_test PRIVATE chunkdb_core)
        target_include_directories(chunkdb_${cache}_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        add_test(NAME ${cache} COMMAND chunkdb_${cache}_test)
        set_tests_properties(${cache} PROPERTIES TIMEOUT 60 LABELS "smoke")
    endforeach()
    add_test(NAME coordinate_hash_seed_failure COMMAND chunkdb_coordinate_hash_seed_test --failure)
    set_tests_properties(coordinate_hash_seed_failure PROPERTIES TIMEOUT 60 LABELS "smoke")

    foreach(format IN ITEMS
        archive_base_format
        area_clip
        area_copy
        area_cursor
        atomic_stream
        block_coordinates
        byte_budgets
        catalog_txn_snapshot
        chunk_column_expressions
        chunk_columns
        chunk_coordinate_index
        chunk_file_header
        chunk_identity
        chunk_identity_scan
        chunk_metadata_runtime
        chunk_mutation_model
        chunk_schema
        chunk_storage_format
        commit_group_coordinator
        commit_group_format
        commit_group_identity
        commit_group_journal
        commit_group_owner_format
        commit_owner_artifact_io
        commit_owner_bootstrap
        commit_owner_value_format
        commit_request_fingerprint
        cql_chunk_model
        feed_alias_recovery
        feed_archive_base
        feed_chunk_model
        feed_chunk_protocol
        feed_replication
        ordinary_write_failure
        populated_index_format
        read_only_index_refresh
        rollback_preflight
        sectioned_chunk_form
        shared_file_input
        table_chunk_columns
        table_tombstones
        txn_intent_format
        txn_requests
        typed_chunk_form
        wal_barrier_memory
        wal_durability_pin
        wal_group_frame
        wal_prefix
        wal_stream_replay
        world_coordinates_3d
        commit_group_wal
        commit_group_wal_discovery
    )
        add_executable(chunkdb_${format}_test tests/${format}_tests.cpp)
        target_link_libraries(chunkdb_${format}_test PRIVATE chunkdb_core)
        target_include_directories(chunkdb_${format}_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        add_test(NAME ${format} COMMAND chunkdb_${format}_test)
        set_tests_properties(${format} PROPERTIES TIMEOUT 60 LABELS "smoke")
    endforeach()
    # Many commits, each with its syncs.
    set_tests_properties(area_clip area_copy PROPERTIES TIMEOUT 180)
    # Several archives and restores beside the format checks.
    set_tests_properties(txn_requests PROPERTIES TIMEOUT 180)

    target_link_libraries(chunkdb_commit_owner_bootstrap_test PRIVATE chunkdb_tools)
    if(MINGW)
        target_link_options(chunkdb_commit_owner_artifact_io_test PRIVATE -static-libstdc++ -static-libgcc)
        target_link_options(chunkdb_commit_group_journal_test PRIVATE -static-libstdc++ -static-libgcc)
        target_link_options(chunkdb_commit_owner_bootstrap_test PRIVATE -static-libstdc++ -static-libgcc)
        target_link_options(chunkdb_commit_owner_value_format_test PRIVATE -static-libstdc++ -static-libgcc)
        target_link_options(chunkdb_commit_group_wal_test PRIVATE -static-libstdc++ -static-libgcc)
    endif()
    # The crash children of the owner artifacts and the coordinator run in the crash label.
    chunkdb_add_crash_test(commit_owner_artifact_io_crash chunkdb_commit_owner_artifact_io_test --case crash)
    set_tests_properties(commit_owner_artifact_io_crash PROPERTIES TIMEOUT 300)
    chunkdb_add_crash_test(commit_group_coordinator_crash chunkdb_commit_group_coordinator_test --case crash)
    set_tests_properties(commit_group_coordinator_crash PROPERTIES TIMEOUT 300)
    chunkdb_add_crash_test(commit_group_journal_append_crash chunkdb_commit_owner_artifact_io_test --case journal-append-crash)
    set_tests_properties(commit_group_journal_append_crash PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_area_paging_test tests/area_paging_tests.cpp)
    target_link_libraries(chunkdb_area_paging_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_area_paging_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME area_paging COMMAND chunkdb_area_paging_test)
    set_tests_properties(area_paging PROPERTIES TIMEOUT 60 LABELS "smoke")
    add_executable(chunkdb_area_scale_test tests/area_scale_tests.cpp)
    target_link_libraries(chunkdb_area_scale_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_area_scale_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME area_scale COMMAND chunkdb_area_scale_test)
    set_tests_properties(area_scale PROPERTIES TIMEOUT 60 LABELS "smoke")

    chunkdb_add_crash_test(commit_group_recovery_inputs_crash chunkdb_commit_group_coordinator_test --case recovery-input-crash)
    chunkdb_add_crash_test(commit_group_native_proofs_crash chunkdb_commit_group_coordinator_test --case native-proof-crash)
    set_tests_properties(commit_group_recovery_inputs_crash commit_group_native_proofs_crash PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_aggregate_test tests/aggregate_tests.cpp)
    target_link_libraries(chunkdb_aggregate_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_aggregate_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME aggregate COMMAND chunkdb_aggregate_test)
    set_tests_properties(aggregate PROPERTIES TIMEOUT 60 LABELS "smoke")

    add_executable(chunkdb_query_limits_test tests/query_limits_tests.cpp)
    target_link_libraries(chunkdb_query_limits_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_query_limits_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME query_limits COMMAND chunkdb_query_limits_test)
    set_tests_properties(query_limits PROPERTIES TIMEOUT 60 LABELS "smoke")

    add_executable(chunkdb_typed_chunk_form_size_test tests/typed_chunk_form_size_tests.cpp)
    target_link_libraries(chunkdb_typed_chunk_form_size_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_typed_chunk_form_size_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME typed_chunk_form_size COMMAND chunkdb_typed_chunk_form_size_test)
    set_tests_properties(typed_chunk_form_size PROPERTIES TIMEOUT 60 LABELS "smoke")
    if(MINGW)
        target_link_options(chunkdb_typed_chunk_form_size_test PRIVATE -static-libstdc++ -static-libgcc)
    endif()

    add_executable(chunkdb_secondary_index_test tests/secondary_index_tests.cpp)
    target_link_libraries(chunkdb_secondary_index_test PRIVATE chunkdb_core chunkdb_tools)
    target_include_directories(chunkdb_secondary_index_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    # Give the seeded layer models, large spill, and online cases separate smoke budgets.
    foreach(group IN ITEMS component layers_2d layers_3d lookup read_only read_only_cache writes spill online prepared)
        add_test(NAME secondary_index_${group} COMMAND chunkdb_secondary_index_test --group ${group})
        set_tests_properties(secondary_index_${group} PROPERTIES TIMEOUT 60 LABELS "smoke")
    endforeach()
    # Index changes from the log of a replication group.
    add_test(NAME secondary_index_replicated COMMAND chunkdb_secondary_index_test --group replicated)
    set_tests_properties(secondary_index_replicated PROPERTIES TIMEOUT 300 LABELS "smoke")

    # Its crash children verify the recovered directory.
    target_link_libraries(chunkdb_table_tombstones_test PRIVATE chunkdb_tools)

    # Crash children of the coordinate index and tombstone compaction run in the crash label.
    chunkdb_add_crash_test(chunk_coordinate_index_crash chunkdb_chunk_coordinate_index_test --crash-boundaries)
    chunkdb_add_crash_test(table_tombstones_crash chunkdb_table_tombstones_test --crash-children)
    chunkdb_add_crash_test(secondary_index_crash chunkdb_secondary_index_test --crash-boundaries)
    chunkdb_add_crash_test(secondary_index_replicated_crash chunkdb_secondary_index_test --replicated-crash-boundaries)
    set_tests_properties(chunk_coordinate_index_crash table_tombstones_crash secondary_index_crash
        secondary_index_replicated_crash PROPERTIES TIMEOUT 300)

    add_test(NAME cql_chunk_model_3d COMMAND chunkdb_cql_chunk_model_test --3d)
    add_test(NAME feed_chunk_model_3d COMMAND chunkdb_feed_chunk_model_test --3d)
    set_tests_properties(cql_chunk_model_3d feed_chunk_model_3d PROPERTIES TIMEOUT 60 LABELS "smoke")

    foreach(verifier IN ITEMS
        chunk_model_persistence_3d
        commit_group_verify
        verify_index
        verify_memory
    )
        add_executable(chunkdb_${verifier}_test tests/${verifier}_tests.cpp)
        target_link_libraries(chunkdb_${verifier}_test PRIVATE chunkdb_tools)
        target_include_directories(chunkdb_${verifier}_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        add_test(NAME ${verifier} COMMAND chunkdb_${verifier}_test)
        set_tests_properties(${verifier} PROPERTIES TIMEOUT 60 LABELS "smoke")
    endforeach()
    if(MINGW)
        # The allocation counter replaces new/delete as one matched family.
        # A shared C++ runtime can free its prefixed pointers through DLL delete.
        target_link_options(chunkdb_verify_memory_test PRIVATE -static-libstdc++ -static-libgcc)
    endif()

    add_executable(chunkdb_storage_test tests/storage_tests.cpp)
    target_link_libraries(chunkdb_storage_test PRIVATE chunkdb_core)
    add_test(NAME storage COMMAND chunkdb_storage_test)

    add_executable(chunkdb_protocol_test tests/protocol_tests.cpp)
    target_link_libraries(chunkdb_protocol_test PRIVATE chunkdb_core)
    add_test(NAME protocol COMMAND chunkdb_protocol_test)

    add_executable(chunkdb_auth_test tests/auth_tests.cpp)
    target_link_libraries(chunkdb_auth_test PRIVATE chunkdb_core)
    add_test(NAME auth COMMAND chunkdb_auth_test)

    add_executable(chunkdb_audit_log_test tests/audit_log_tests.cpp)
    target_link_libraries(chunkdb_audit_log_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_audit_log_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME audit_log COMMAND chunkdb_audit_log_test)
    add_executable(chunkdb_crc32_test tests/crc32_tests.cpp)
    target_link_libraries(chunkdb_crc32_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_crc32_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME crc32 COMMAND chunkdb_crc32_test)

    add_executable(chunkdb_error_test tests/error_tests.cpp)
    target_link_libraries(chunkdb_error_test PRIVATE chunkdb_core)
    add_test(NAME error_handling COMMAND chunkdb_error_test)

    add_executable(chunkdb_concurrency_test tests/concurrency_tests.cpp)
    target_link_libraries(chunkdb_concurrency_test PRIVATE chunkdb_core)
    add_test(NAME concurrency COMMAND chunkdb_concurrency_test)

    add_executable(chunkdb_uri_test tests/uri_tests.cpp)
    target_link_libraries(chunkdb_uri_test PRIVATE chunkdb_core)
    add_test(NAME uri COMMAND chunkdb_uri_test)

    add_executable(chunkdb_server_defaults_test tests/server_defaults_tests.cpp)
    target_link_libraries(chunkdb_server_defaults_test PRIVATE chunkdb_core)
    add_test(NAME server_defaults COMMAND chunkdb_server_defaults_test)

    add_executable(chunkdb_process_lock_test tests/process_lock_tests.cpp)
    target_link_libraries(chunkdb_process_lock_test PRIVATE chunkdb_core)
    add_test(NAME process_lock COMMAND chunkdb_process_lock_test)

    add_executable(chunkdb_durability_test tests/durability_tests.cpp)
    target_link_libraries(chunkdb_durability_test PRIVATE chunkdb_core)
    add_test(NAME durability COMMAND chunkdb_durability_test)

    add_executable(chunkdb_cache_eviction_test tests/cache_eviction_tests.cpp)
    target_link_libraries(chunkdb_cache_eviction_test PRIVATE chunkdb_core)
    add_test(NAME cache_eviction COMMAND chunkdb_cache_eviction_test)

    add_executable(chunkdb_concurrency_eviction_stress_test tests/concurrency_eviction_stress_test.cpp)
    target_link_libraries(chunkdb_concurrency_eviction_stress_test PRIVATE chunkdb_core)
    add_test(NAME concurrency_eviction_stress COMMAND chunkdb_concurrency_eviction_stress_test)

    add_executable(chunkdb_shared_mutex_first_use_test tests/shared_mutex_first_use_tests.cpp)
    target_link_libraries(chunkdb_shared_mutex_first_use_test PRIVATE chunkdb_core)
    add_test(NAME shared_mutex_native_init COMMAND chunkdb_shared_mutex_first_use_test --native)
    set_tests_properties(shared_mutex_native_init PROPERTIES SKIP_RETURN_CODE 77)
    add_test(NAME shared_mutex_first_use COMMAND chunkdb_shared_mutex_first_use_test --mutex)
    add_test(NAME store_eviction_first_use COMMAND chunkdb_shared_mutex_first_use_test --eviction)
    add_test(NAME wal_boundary_mutex_first_use COMMAND chunkdb_shared_mutex_first_use_test --wal-boundary)

    add_executable(chunkdb_durability_kill_recovery_test tests/durability_kill_recovery_test.cpp)
    target_link_libraries(chunkdb_durability_kill_recovery_test PRIVATE chunkdb_core)
    add_test(NAME durability_kill_recovery COMMAND chunkdb_durability_kill_recovery_test)
    set_tests_properties(durability_kill_recovery PROPERTIES SKIP_RETURN_CODE 77)

    add_executable(chunkdb_hot_contention_eviction_cycle_stress_test tests/hot_contention_eviction_cycle_stress_test.cpp)
    target_link_libraries(chunkdb_hot_contention_eviction_cycle_stress_test PRIVATE chunkdb_core)
    add_test(NAME hot_contention_eviction_cycle_stress COMMAND chunkdb_hot_contention_eviction_cycle_stress_test)

    add_executable(chunkdb_wal_recovery_scenarios_test tests/wal_recovery_scenarios_tests.cpp)
    target_link_libraries(chunkdb_wal_recovery_scenarios_test PRIVATE chunkdb_core)
    target_include_directories(
        chunkdb_wal_recovery_scenarios_test
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
    )
    add_test(NAME wal_recovery_scenarios COMMAND chunkdb_wal_recovery_scenarios_test)

    add_executable(chunkdb_wal_format_test tests/wal_format_tests.cpp)
    target_link_libraries(chunkdb_wal_format_test PRIVATE chunkdb_core)
    target_include_directories(
        chunkdb_wal_format_test
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
    )
    add_dependencies(chunkdb_wal_format_test chunkdb_verify)
    add_test(NAME wal_format COMMAND chunkdb_wal_format_test $<TARGET_FILE:chunkdb_verify>)

    add_executable(chunkdb_chunk_image_test tests/chunk_image_tests.cpp)
    target_link_libraries(chunkdb_chunk_image_test PRIVATE chunkdb_core)
    target_include_directories(
        chunkdb_chunk_image_test
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
    )
    add_test(NAME chunk_image COMMAND chunkdb_chunk_image_test)

    add_executable(chunkdb_schema_test tests/schema_tests.cpp)
    target_link_libraries(chunkdb_schema_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_schema_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME schema COMMAND chunkdb_schema_test)

    add_executable(chunkdb_schema_versions_test tests/schema_versions_tests.cpp)
    target_link_libraries(chunkdb_schema_versions_test PRIVATE chunkdb_tools)
    target_include_directories(chunkdb_schema_versions_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME schema_versions COMMAND chunkdb_schema_versions_test)

    add_executable(chunkdb_column_types_test tests/column_types_tests.cpp)
    target_link_libraries(chunkdb_column_types_test PRIVATE chunkdb_core)
    add_test(NAME column_types COMMAND chunkdb_column_types_test)

    add_executable(chunkdb_narrowing_test tests/narrowing_tests.cpp)
    target_link_libraries(chunkdb_narrowing_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_narrowing_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME narrowing COMMAND chunkdb_narrowing_test)

    add_executable(chunkdb_alter_column_test tests/alter_column_tests.cpp)
    target_link_libraries(chunkdb_alter_column_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_alter_column_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME alter_column COMMAND chunkdb_alter_column_test)

    add_executable(chunkdb_expiry_test tests/expiry_tests.cpp)
    target_link_libraries(chunkdb_expiry_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_expiry_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src ${CMAKE_CURRENT_SOURCE_DIR}/tests)
    add_test(NAME expiry COMMAND chunkdb_expiry_test)
    if(NOT WIN32)
        chunkdb_add_crash_test(expiry_crash chunkdb_expiry_test --crash)
        set_tests_properties(expiry_crash PROPERTIES TIMEOUT 60)
    endif()
    set_tests_properties(expiry PROPERTIES TIMEOUT 60)
    add_executable(chunkdb_check_constraint_test tests/check_constraint_tests.cpp)
    target_link_libraries(chunkdb_check_constraint_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_check_constraint_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME schema_check COMMAND chunkdb_check_constraint_test)

    add_executable(chunkdb_cql_test tests/cql_tests.cpp)
    target_link_libraries(chunkdb_cql_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_cql_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME cql COMMAND chunkdb_cql_test)

    add_executable(chunkdb_expr_test tests/expr_tests.cpp)
    target_link_libraries(chunkdb_expr_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_expr_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME expr COMMAND chunkdb_expr_test)

    add_executable(chunkdb_crypto_test tests/crypto_tests.cpp)
    target_link_libraries(chunkdb_crypto_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_crypto_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME crypto COMMAND chunkdb_crypto_test)

    add_executable(chunkdb_scram_test tests/scram_tests.cpp)
    target_link_libraries(chunkdb_scram_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_scram_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME scram COMMAND chunkdb_scram_test)

    add_executable(chunkdb_file_permissions_test tests/file_permissions_tests.cpp)
    target_link_libraries(chunkdb_file_permissions_test PRIVATE chunkdb_tools)
    target_include_directories(chunkdb_file_permissions_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME file_permissions COMMAND chunkdb_file_permissions_test)
    set_tests_properties(file_permissions PROPERTIES TIMEOUT 120)

    add_executable(chunkdb_secret_file_test tests/secret_file_tests.cpp)
    target_link_libraries(chunkdb_secret_file_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_secret_file_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME secret_file COMMAND chunkdb_secret_file_test)

    add_executable(chunkdb_users_file_test tests/users_file_tests.cpp)
    target_link_libraries(chunkdb_users_file_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_users_file_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME users_file COMMAND chunkdb_users_file_test)

    add_executable(chunkdb_user_registry_test tests/user_registry_tests.cpp)
    target_link_libraries(chunkdb_user_registry_test PRIVATE chunkdb_tools)
    target_include_directories(chunkdb_user_registry_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME user_registry COMMAND chunkdb_user_registry_test)

    add_executable(chunkdb_admin_rebuild_version_clock_test tests/admin_rebuild_version_clock_tests.cpp)
    target_link_libraries(chunkdb_admin_rebuild_version_clock_test PRIVATE chunkdb_tools)
    target_include_directories(chunkdb_admin_rebuild_version_clock_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    # Runs the admin binary as a child process.
    add_dependencies(chunkdb_admin_rebuild_version_clock_test chunkdb_admin)
    add_test(NAME admin_rebuild_version_clock COMMAND chunkdb_admin_rebuild_version_clock_test $<TARGET_FILE:chunkdb_admin>)

    add_executable(chunkdb_admin_set_administrator_test tests/admin_set_administrator_tests.cpp)
    target_link_libraries(chunkdb_admin_set_administrator_test PRIVATE chunkdb_tools)
    target_include_directories(chunkdb_admin_set_administrator_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_dependencies(chunkdb_admin_set_administrator_test chunkdb_admin)
    add_test(NAME admin_set_administrator COMMAND chunkdb_admin_set_administrator_test $<TARGET_FILE:chunkdb_admin>)
    set_tests_properties(admin_set_administrator PROPERTIES TIMEOUT 120 LABELS "smoke")

    add_executable(chunkdb_admin_quarantine_test tests/admin_quarantine_tests.cpp)
    target_link_libraries(chunkdb_admin_quarantine_test PRIVATE chunkdb_tools)
    target_include_directories(chunkdb_admin_quarantine_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_dependencies(chunkdb_admin_quarantine_test chunkdb_admin)
    chunkdb_add_crash_test(admin_quarantine chunkdb_admin_quarantine_test $<TARGET_FILE:chunkdb_admin>)
    set_tests_properties(admin_quarantine PROPERTIES TIMEOUT 120)

    add_executable(chunkdb_user_admission_test tests/user_admission_tests.cpp)
    target_link_libraries(chunkdb_user_admission_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_user_admission_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME user_admission COMMAND chunkdb_user_admission_test)
    set_tests_properties(user_admission PROPERTIES TIMEOUT 60)

    add_executable(chunkdb_users_engine_test tests/users_engine_tests.cpp)
    target_link_libraries(chunkdb_users_engine_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_users_engine_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME users_engine COMMAND chunkdb_users_engine_test)

    add_executable(chunkdb_migrations_records_test tests/migrations_records_tests.cpp)
    target_link_libraries(chunkdb_migrations_records_test PRIVATE chunkdb_tools)
    target_include_directories(chunkdb_migrations_records_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME migrations_records COMMAND chunkdb_migrations_records_test)

    add_executable(chunkdb_feature_activation_records_test tests/feature_activation_records_tests.cpp)
    target_link_libraries(chunkdb_feature_activation_records_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_feature_activation_records_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME feature_activation_records COMMAND chunkdb_feature_activation_records_test)
    set_tests_properties(feature_activation_records PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_entry_test tests/replication_entry_tests.cpp)
    target_link_libraries(chunkdb_replication_entry_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_entry_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_entry COMMAND chunkdb_replication_entry_test)
    set_tests_properties(replication_entry PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_group_test tests/replication_group_tests.cpp)
    target_link_libraries(chunkdb_replication_group_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_group_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_group COMMAND chunkdb_replication_group_test)
    chunkdb_add_crash_test(replication_group_crash chunkdb_replication_group_test --crash)
    set_tests_properties(replication_group replication_group_crash PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_election_test tests/replication_election_tests.cpp)
    target_link_libraries(chunkdb_replication_election_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_election_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_election COMMAND chunkdb_replication_election_test)
    set_tests_properties(replication_election PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_members_test tests/replication_members_tests.cpp)
    target_link_libraries(chunkdb_replication_members_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_members_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_members COMMAND chunkdb_replication_members_test)

    add_executable(chunkdb_range_map_test tests/range_map_tests.cpp)
    target_link_libraries(chunkdb_range_map_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_range_map_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME range_map COMMAND chunkdb_range_map_test)
    add_executable(chunkdb_range_route_test tests/range_route_tests.cpp)
    target_link_libraries(chunkdb_range_route_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_range_route_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME range_route COMMAND chunkdb_range_route_test)
    set_tests_properties(range_route PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_sharded_definitions_test tests/sharded_definitions_tests.cpp)
    target_link_libraries(chunkdb_sharded_definitions_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_sharded_definitions_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME sharded_definitions COMMAND chunkdb_sharded_definitions_test)
    set_tests_properties(sharded_definitions PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_cluster_statements_test tests/cluster_statements_tests.cpp)
    target_link_libraries(chunkdb_cluster_statements_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_cluster_statements_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME cluster_statements COMMAND chunkdb_cluster_statements_test)
    set_tests_properties(cluster_statements PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_range_records_test tests/range_records_tests.cpp)
    target_link_libraries(chunkdb_range_records_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_range_records_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME range_records COMMAND chunkdb_range_records_test)

    add_executable(chunkdb_range_change_test tests/range_change_tests.cpp)
    target_link_libraries(chunkdb_range_change_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_range_change_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME range_change COMMAND chunkdb_range_change_test)

    add_executable(chunkdb_range_change_model_test tests/range_change_model_tests.cpp)
    target_link_libraries(chunkdb_range_change_model_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_range_change_model_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME range_change_model COMMAND chunkdb_range_change_model_test)
    set_tests_properties(range_change_model PROPERTIES TIMEOUT 120)

    add_executable(chunkdb_replication_member_list_test tests/replication_member_list_tests.cpp
        src/chunk_connection.cpp src/replication_receiver.cpp src/server_socket.cpp)
    target_link_libraries(chunkdb_replication_member_list_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_member_list_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_member_list COMMAND chunkdb_replication_member_list_test)
    set_tests_properties(replication_member_list PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_peers_test tests/replication_peers_tests.cpp)
    target_link_libraries(chunkdb_replication_peers_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_peers_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_peers COMMAND chunkdb_replication_peers_test)
    set_tests_properties(replication_peers PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_startup_test tests/replication_startup_tests.cpp)
    target_link_libraries(chunkdb_replication_startup_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_startup_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_startup COMMAND chunkdb_replication_startup_test)
    chunkdb_add_crash_test(replication_startup_crash chunkdb_replication_startup_test --crash)
    set_tests_properties(replication_startup replication_startup_crash PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_server_phase_test tests/server_phase_tests.cpp)
    target_link_libraries(chunkdb_server_phase_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_server_phase_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME server_phase COMMAND chunkdb_server_phase_test)
    set_tests_properties(server_phase PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_join_test tests/replication_join_tests.cpp)
    target_link_libraries(chunkdb_replication_join_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_join_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_join COMMAND chunkdb_replication_join_test)
    set_tests_properties(replication_join PROPERTIES TIMEOUT 300)
    chunkdb_add_crash_test(replication_join_crash chunkdb_replication_join_test --crash)
    set_tests_properties(replication_join_crash PROPERTIES TIMEOUT 600)

    add_executable(chunkdb_replication_votes_test tests/replication_votes_tests.cpp)
    target_link_libraries(chunkdb_replication_votes_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_votes_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_votes COMMAND chunkdb_replication_votes_test)
    set_tests_properties(replication_votes PROPERTIES TIMEOUT 300)
    # Two changes with seven steps each, for a new leader and for a restart, and a
    # few partitions. Every case opens a group of four or five.
    chunkdb_add_crash_test(replication_votes_crash chunkdb_replication_votes_test --crash)
    set_tests_properties(replication_votes_crash PROPERTIES TIMEOUT 600)

    add_executable(chunkdb_replication_copy_progress_test tests/replication_copy_progress_tests.cpp)
    target_link_libraries(chunkdb_replication_copy_progress_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_copy_progress_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_copy_progress COMMAND chunkdb_replication_copy_progress_test)
    set_tests_properties(replication_copy_progress PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_report_test tests/replication_report_tests.cpp)
    target_link_libraries(chunkdb_replication_report_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_report_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_report COMMAND chunkdb_replication_report_test)
    set_tests_properties(replication_report PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_handover_test tests/replication_handover_tests.cpp)
    target_link_libraries(chunkdb_replication_handover_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_handover_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_handover COMMAND chunkdb_replication_handover_test)
    set_tests_properties(replication_handover PROPERTIES TIMEOUT 300)
    # Every message of a handover gets lost once, and its members die.
    chunkdb_add_crash_test(replication_handover_crash chunkdb_replication_handover_test --crash)
    set_tests_properties(replication_handover_crash PROPERTIES TIMEOUT 600)

    add_executable(chunkdb_replication_writes_test tests/replication_writes_tests.cpp)
    target_link_libraries(chunkdb_replication_writes_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_writes_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_writes COMMAND chunkdb_replication_writes_test)
    chunkdb_add_crash_test(replication_writes_crash chunkdb_replication_writes_test --crash)
    set_tests_properties(replication_writes replication_writes_crash PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_changes_test tests/replication_changes_tests.cpp)
    target_link_libraries(chunkdb_replication_changes_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_changes_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_changes COMMAND chunkdb_replication_changes_test)
    chunkdb_add_crash_test(replication_changes_crash chunkdb_replication_changes_test --crash)
    set_tests_properties(replication_changes replication_changes_crash PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_backup_test tests/replication_backup_tests.cpp)
    target_link_libraries(chunkdb_replication_backup_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_backup_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_backup COMMAND chunkdb_replication_backup_test)
    set_tests_properties(replication_backup PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_restore_test tests/replication_restore_tests.cpp)
    target_link_libraries(chunkdb_replication_restore_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_restore_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_dependencies(chunkdb_replication_restore_test chunkdb_restore)
    add_test(NAME replication_restore COMMAND chunkdb_replication_restore_test $<TARGET_FILE:chunkdb_restore>)
    set_tests_properties(replication_restore PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_group_monitoring_test tests/group_monitoring_tests.cpp
        src/exporter_client.cpp src/chunk_connection.cpp src/replication_receiver.cpp src/server_socket.cpp)
    target_link_libraries(chunkdb_group_monitoring_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_group_monitoring_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME group_monitoring COMMAND chunkdb_group_monitoring_test ${CMAKE_CURRENT_SOURCE_DIR})
    set_tests_properties(group_monitoring PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_copy_test tests/replication_copy_tests.cpp)
    target_link_libraries(chunkdb_replication_copy_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_copy_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_copy COMMAND chunkdb_replication_copy_test)
    set_tests_properties(replication_copy PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_reads_test tests/replication_reads_tests.cpp)
    target_link_libraries(chunkdb_replication_reads_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_reads_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_reads COMMAND chunkdb_replication_reads_test)
    set_tests_properties(replication_reads PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_users_test tests/replication_users_tests.cpp)
    target_link_libraries(chunkdb_replication_users_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_users_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_users COMMAND chunkdb_replication_users_test)
    chunkdb_add_crash_test(replication_users_crash chunkdb_replication_users_test --crash)
    set_tests_properties(replication_users replication_users_crash PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_replication_features_test tests/replication_features_tests.cpp)
    target_link_libraries(chunkdb_replication_features_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_features_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_features COMMAND chunkdb_replication_features_test)
    chunkdb_add_crash_test(replication_features_crash chunkdb_replication_features_test --crash)
    set_tests_properties(replication_features PROPERTIES TIMEOUT 300)
    # About 40 children, 10 of them with a group of three.
    set_tests_properties(replication_features_crash PROPERTIES TIMEOUT 600)

    add_executable(chunkdb_replication_renames_test tests/replication_renames_tests.cpp)
    target_link_libraries(chunkdb_replication_renames_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_renames_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_renames COMMAND chunkdb_replication_renames_test)
    chunkdb_add_crash_test(replication_renames_crash chunkdb_replication_renames_test --crash)
    set_tests_properties(replication_renames PROPERTIES TIMEOUT 300)
    # About 60 children, 21 of them with a group of three.
    set_tests_properties(replication_renames_crash PROPERTIES TIMEOUT 600)

    add_executable(chunkdb_replication_slots_test tests/replication_slots_tests.cpp)
    target_link_libraries(chunkdb_replication_slots_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_slots_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_slots COMMAND chunkdb_replication_slots_test)
    chunkdb_add_crash_test(replication_slots_crash chunkdb_replication_slots_test --crash)
    set_tests_properties(replication_slots PROPERTIES TIMEOUT 300)
    set_tests_properties(replication_slots_crash PROPERTIES TIMEOUT 600)

    add_executable(chunkdb_replication_indexes_test tests/replication_indexes_tests.cpp)
    target_link_libraries(chunkdb_replication_indexes_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_indexes_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_indexes COMMAND chunkdb_replication_indexes_test)
    chunkdb_add_crash_test(replication_indexes_crash chunkdb_replication_indexes_test --crash)
    set_tests_properties(replication_indexes PROPERTIES TIMEOUT 300)
    set_tests_properties(replication_indexes_crash PROPERTIES TIMEOUT 600)

    add_executable(chunkdb_replication_migrations_test tests/replication_migrations_tests.cpp)
    target_link_libraries(chunkdb_replication_migrations_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_migrations_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_migrations COMMAND chunkdb_replication_migrations_test)
    chunkdb_add_crash_test(replication_migrations_crash chunkdb_replication_migrations_test --crash)
    chunkdb_add_crash_test(replication_migrations_follower_crash chunkdb_replication_migrations_test --follower-crash)
    set_tests_properties(replication_migrations PROPERTIES TIMEOUT 300)
    # About 30 children on the leader. On the follower about 50, 26 of them with a group of three.
    set_tests_properties(replication_migrations_crash replication_migrations_follower_crash PROPERTIES TIMEOUT 600)

    add_executable(chunkdb_replication_ranges_test tests/replication_ranges_tests.cpp)
    target_link_libraries(chunkdb_replication_ranges_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_ranges_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_ranges COMMAND chunkdb_replication_ranges_test)
    chunkdb_add_crash_test(replication_ranges_crash chunkdb_replication_ranges_test --crash)
    chunkdb_add_crash_test(replication_ranges_follower_crash chunkdb_replication_ranges_test --follower-crash)
    set_tests_properties(replication_ranges PROPERTIES TIMEOUT 300)
    # About 30 children on the leader. On the follower about 50, 30 of them with a group of three.
    set_tests_properties(replication_ranges_crash replication_ranges_follower_crash PROPERTIES TIMEOUT 900)

    add_executable(chunkdb_replication_failure_matrix_test tests/replication_failure_matrix_tests.cpp)
    target_link_libraries(chunkdb_replication_failure_matrix_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_failure_matrix_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_failure_matrix COMMAND chunkdb_replication_failure_matrix_test)
    set_tests_properties(replication_failure_matrix PROPERTIES TIMEOUT 300)
    # Every change of a definition once for each step or each sync that can fail, and a
    # restart of one member or of all after each.
    chunkdb_add_crash_test(replication_failure_matrix_all_servers chunkdb_replication_failure_matrix_test --all-servers)
    chunkdb_add_crash_test(replication_failure_matrix_leader_syncs chunkdb_replication_failure_matrix_test --leader-syncs)
    chunkdb_add_crash_test(replication_failure_matrix_follower_syncs chunkdb_replication_failure_matrix_test --follower-syncs)
    set_tests_properties(replication_failure_matrix_all_servers replication_failure_matrix_leader_syncs
        replication_failure_matrix_follower_syncs PROPERTIES TIMEOUT 600)

    add_executable(chunkdb_migrations_crash_test tests/migrations_crash_tests.cpp)
    target_link_libraries(chunkdb_migrations_crash_test PRIVATE chunkdb_core)
    chunkdb_add_crash_test(migrations_crash chunkdb_migrations_crash_test)
    chunkdb_add_crash_test(migrations_unit_boundaries_crash chunkdb_migrations_crash_test --unit-boundaries)
    set_tests_properties(migrations_crash migrations_unit_boundaries_crash PROPERTIES TIMEOUT 600)

    add_executable(chunkdb_catalog_revision_crash_test tests/catalog_revision_crash_tests.cpp)
    target_link_libraries(chunkdb_catalog_revision_crash_test PRIVATE chunkdb_core)
    chunkdb_add_crash_test(catalog_revision_crash chunkdb_catalog_revision_crash_test)
    set_tests_properties(catalog_revision_crash PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_migrations_engine_test tests/migrations_engine_tests.cpp)
    target_link_libraries(chunkdb_migrations_engine_test PRIVATE chunkdb_core)
    add_test(NAME migrations_engine COMMAND chunkdb_migrations_engine_test)

    add_executable(chunkdb_recover_table_test tests/recover_table_tests.cpp)
    target_link_libraries(chunkdb_recover_table_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_recover_table_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    chunkdb_add_crash_test(recover_table chunkdb_recover_table_test)
    set_tests_properties(recover_table PROPERTIES TIMEOUT 600)

    add_executable(chunkdb_cql_engine_test tests/cql_engine_tests.cpp)
    target_link_libraries(chunkdb_cql_engine_test PRIVATE chunkdb_core)
    add_test(NAME cql_engine COMMAND chunkdb_cql_engine_test)
    set_tests_properties(cql_engine PROPERTIES TIMEOUT 120)
    add_executable(chunkdb_conditional_writes_test tests/conditional_writes_tests.cpp)
    target_link_libraries(chunkdb_conditional_writes_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_conditional_writes_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME conditional_writes COMMAND chunkdb_conditional_writes_test)
    add_executable(chunkdb_returning_test tests/returning_tests.cpp)
    target_link_libraries(chunkdb_returning_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_returning_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME returning_writes COMMAND chunkdb_returning_test)
    add_executable(chunkdb_txn_engine_test tests/txn_engine_tests.cpp)
    target_link_libraries(chunkdb_txn_engine_test PRIVATE chunkdb_core)
    add_test(NAME txn_engine COMMAND chunkdb_txn_engine_test)
    add_executable(chunkdb_txn_read_only_test tests/txn_read_only_tests.cpp)
    target_link_libraries(chunkdb_txn_read_only_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_txn_read_only_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME txn_read_only COMMAND chunkdb_txn_read_only_test)

    add_executable(chunkdb_chunk_write_memory_test tests/chunk_write_memory_tests.cpp)
    target_link_libraries(chunkdb_chunk_write_memory_test PRIVATE chunkdb_core)
    add_test(NAME chunk_write_memory COMMAND chunkdb_chunk_write_memory_test)
    # 77: skipped where the counting allocator cannot see every allocation.
    set_tests_properties(chunk_write_memory PROPERTIES SKIP_RETURN_CODE 77)

    add_executable(chunkdb_typed_columns_test tests/typed_columns_tests.cpp)
    target_link_libraries(chunkdb_typed_columns_test PRIVATE chunkdb_core)
    add_test(NAME typed_columns COMMAND chunkdb_typed_columns_test)

    add_executable(chunkdb_table_catalog_test tests/table_catalog_tests.cpp)
    target_link_libraries(chunkdb_table_catalog_test PRIVATE chunkdb_core)
    target_include_directories(
        chunkdb_table_catalog_test
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
    )
    add_test(NAME table_catalog COMMAND chunkdb_table_catalog_test)

    add_executable(chunkdb_maintenance_pool_test tests/maintenance_pool_tests.cpp)
    target_link_libraries(chunkdb_maintenance_pool_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_maintenance_pool_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME maintenance_pool COMMAND chunkdb_maintenance_pool_test)
    set_tests_properties(maintenance_pool PROPERTIES TIMEOUT 30)

    add_executable(chunkdb_chunk_vars_test tests/chunk_vars_tests.cpp)
    target_link_libraries(chunkdb_chunk_vars_test PRIVATE chunkdb_tools)
    target_include_directories(
        chunkdb_chunk_vars_test
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
    )
    add_test(NAME chunk_vars COMMAND chunkdb_chunk_vars_test)
    set_tests_properties(chunk_vars PROPERTIES TIMEOUT 600)

    add_executable(chunkdb_server_process_test tests/server_process_tests.cpp)
    target_link_libraries(chunkdb_server_process_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_server_process_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_dependencies(chunkdb_server_process_test chunkdb_server)
    if(CHUNKDB_WITH_TLS AND OpenSSL_FOUND)
        # The server under test then supports chunks:// listeners.
        target_compile_definitions(chunkdb_server_process_test PRIVATE CHUNKDB_WITH_OPENSSL=1)
    endif()
    add_test(
        NAME server_process
        COMMAND chunkdb_server_process_test $<TARGET_FILE:chunkdb_server>
    )
    set_tests_properties(server_process PROPERTIES TIMEOUT 300)
    if(NOT WIN32)
        target_sources(chunkdb_server_process_test PRIVATE src/server_socket.cpp)
        add_dependencies(chunkdb_server_process_test chunkdb_restore)
        add_test(NAME server_started_process COMMAND chunkdb_server_process_test --started
            $<TARGET_FILE:chunkdb_server> ${CMAKE_CURRENT_SOURCE_DIR}/scripts/docker/healthcheck.sh)
        set_tests_properties(server_started_process PROPERTIES TIMEOUT 240)
        if(CHUNKDB_WITH_TLS AND OpenSSL_FOUND)
            target_link_libraries(chunkdb_server_process_test PRIVATE OpenSSL::SSL OpenSSL::Crypto)
            add_test(NAME replication_failover_process COMMAND chunkdb_server_process_test --replication-failover
                $<TARGET_FILE:chunkdb_server>)
            set_tests_properties(replication_failover_process PROPERTIES TIMEOUT 240)
            add_test(NAME replication_writes_process COMMAND chunkdb_server_process_test --replication-writes
                $<TARGET_FILE:chunkdb_server>)
            set_tests_properties(replication_writes_process PROPERTIES TIMEOUT 180)
            add_test(NAME replication_create_process COMMAND chunkdb_server_process_test --replication-create
                $<TARGET_FILE:chunkdb_server>)
            set_tests_properties(replication_create_process PROPERTIES TIMEOUT 240)
            add_test(NAME replication_join_process COMMAND chunkdb_server_process_test --replication-join
                $<TARGET_FILE:chunkdb_server>)
            set_tests_properties(replication_join_process PROPERTIES TIMEOUT 240)
            add_test(NAME replication_slots_process COMMAND chunkdb_server_process_test --replication-slots
                $<TARGET_FILE:chunkdb_server>)
            set_tests_properties(replication_slots_process PROPERTIES TIMEOUT 240)
            # Each part makes two groups of real servers, one after the other.
            add_test(NAME replication_restore_process COMMAND chunkdb_server_process_test --replication-restore
                $<TARGET_FILE:chunkdb_server> $<TARGET_FILE:chunkdb_restore>)
            set_tests_properties(replication_restore_process PROPERTIES TIMEOUT 480)
            add_test(NAME replication_votes_process COMMAND chunkdb_server_process_test --replication-votes
                $<TARGET_FILE:chunkdb_server>)
            set_tests_properties(replication_votes_process PROPERTIES TIMEOUT 420)
            add_test(NAME replication_handover_process COMMAND chunkdb_server_process_test --replication-handover
                $<TARGET_FILE:chunkdb_server>)
            set_tests_properties(replication_handover_process PROPERTIES TIMEOUT 420)
            add_test(NAME replication_history_process COMMAND chunkdb_server_process_test --replication-history
                $<TARGET_FILE:chunkdb_server>)
            set_tests_properties(replication_history_process PROPERTIES TIMEOUT 600)
        endif()
        chunkdb_add_crash_test(replication_failures chunkdb_server_process_test --replication-failures
            $<TARGET_FILE:chunkdb_server> $<TARGET_FILE:chunkdb_restore>)
        set_tests_properties(replication_failures PROPERTIES TIMEOUT 180)
    endif()

    add_executable(chunkdb_store_manifest_test tests/store_manifest_tests.cpp)
    target_link_libraries(chunkdb_store_manifest_test PRIVATE chunkdb_core)
    target_include_directories(
        chunkdb_store_manifest_test
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
    )
    # Runs the server and verify binaries as child processes.
    add_dependencies(chunkdb_store_manifest_test chunkdb_server chunkdb_verify)
    add_test(
        NAME store_manifest
        COMMAND chunkdb_store_manifest_test
            $<TARGET_FILE:chunkdb_server>
            $<TARGET_FILE:chunkdb_verify>
    )
    set_tests_properties(store_manifest PROPERTIES TIMEOUT 300)
    add_test(NAME store_manifest_unreadable_directory
        COMMAND chunkdb_store_manifest_test --unreadable-directory $<TARGET_FILE:chunkdb_verify>)
    set_tests_properties(store_manifest_unreadable_directory PROPERTIES LABELS "smoke" SKIP_RETURN_CODE 77)

    add_executable(chunkdb_wal_checkpoint_cycle_test tests/wal_checkpoint_cycle_tests.cpp)
    target_link_libraries(chunkdb_wal_checkpoint_cycle_test PRIVATE chunkdb_core)
    add_test(NAME wal_checkpoint_cycle COMMAND chunkdb_wal_checkpoint_cycle_test)

    add_executable(chunkdb_world_ops_test tests/world_ops_tests.cpp)
    target_link_libraries(chunkdb_world_ops_test PRIVATE chunkdb_core)
    add_test(NAME world_ops COMMAND chunkdb_world_ops_test)

    add_executable(chunkdb_world_ops_regression_test tests/world_ops_regression_tests.cpp)
    target_link_libraries(chunkdb_world_ops_regression_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_world_ops_regression_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME world_ops_regression COMMAND chunkdb_world_ops_regression_test)

    add_executable(chunkdb_version_clock_test tests/version_clock_tests.cpp)
    target_link_libraries(chunkdb_version_clock_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_version_clock_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME version_clock COMMAND chunkdb_version_clock_test)
    chunkdb_add_crash_test(version_clock_crash chunkdb_version_clock_test --crash-boundaries)
    set_tests_properties(version_clock_crash PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_block_selection_test tests/block_selection_tests.cpp)
    target_link_libraries(chunkdb_block_selection_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_block_selection_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME block_selection COMMAND chunkdb_block_selection_test)

    add_executable(chunkdb_read_plan_test tests/read_plan_tests.cpp)
    target_link_libraries(chunkdb_read_plan_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_read_plan_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME read_plan COMMAND chunkdb_read_plan_test)

    add_executable(
        chunkdb_read_only_intent_replay_test
        tests/read_only_intent_replay_tests.cpp
    )
    target_link_libraries(chunkdb_read_only_intent_replay_test PRIVATE chunkdb_core)
    target_include_directories(
        chunkdb_read_only_intent_replay_test
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
    )
    add_test(
        NAME read_only_intent_replay
        COMMAND chunkdb_read_only_intent_replay_test
    )

    add_executable(chunkdb_wal_group_commit_test tests/wal_group_commit_tests.cpp)
    target_link_libraries(chunkdb_wal_group_commit_test PRIVATE chunkdb_core)
    add_test(NAME wal_group_commit COMMAND chunkdb_wal_group_commit_test)

    add_executable(chunkdb_shared_durability_log_test tests/shared_durability_log_tests.cpp)
    target_link_libraries(chunkdb_shared_durability_log_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_shared_durability_log_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME shared_durability_log COMMAND chunkdb_shared_durability_log_test)
    chunkdb_add_crash_test(shared_durability_log_crash chunkdb_shared_durability_log_test --crash)
    set_tests_properties(shared_durability_log_crash PROPERTIES TIMEOUT 300)

    add_executable(
        chunkdb_security_regression_test
        tests/security_regression_tests.cpp
    )
    target_link_libraries(chunkdb_security_regression_test PRIVATE chunkdb_core)
    target_include_directories(
        chunkdb_security_regression_test
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
    )
    add_test(
        NAME security_regression
        COMMAND chunkdb_security_regression_test
    )

    add_executable(chunkdb_statement_control_test tests/statement_control_tests.cpp)
    target_link_libraries(chunkdb_statement_control_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_statement_control_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME statement_control COMMAND chunkdb_statement_control_test)
    set_tests_properties(statement_control PROPERTIES TIMEOUT 30 LABELS "smoke")

    add_executable(chunkdb_statement_store_test tests/statement_store_tests.cpp)
    target_link_libraries(chunkdb_statement_store_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_statement_store_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME statement_store COMMAND chunkdb_statement_store_test)
    set_tests_properties(statement_store PROPERTIES TIMEOUT 120 LABELS "smoke")

    add_executable(chunkdb_reply_stream_test tests/reply_stream_tests.cpp)
    target_link_libraries(chunkdb_reply_stream_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_reply_stream_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME reply_stream COMMAND chunkdb_reply_stream_test)
    set_tests_properties(reply_stream PROPERTIES TIMEOUT 30 LABELS "smoke")

    add_executable(chunkdb_server_framing_test tests/server_framing_tests.cpp)
    target_link_libraries(chunkdb_server_framing_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_server_framing_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME server_framing COMMAND chunkdb_server_framing_test)
    set_tests_properties(server_framing PROPERTIES TIMEOUT 30 LABELS "smoke")

    add_executable(chunkdb_server_poller_test tests/server_poller_tests.cpp src/server_poller.cpp src/server_socket.cpp)
    target_link_libraries(chunkdb_server_poller_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_server_poller_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME server_poller COMMAND chunkdb_server_poller_test)
    set_tests_properties(server_poller PROPERTIES TIMEOUT 30 LABELS "smoke")

    add_executable(chunkdb_server_socket_test tests/server_socket_tests.cpp src/server_socket.cpp)
    target_link_libraries(chunkdb_server_socket_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_server_socket_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME server_socket COMMAND chunkdb_server_socket_test)
    set_tests_properties(server_socket PROPERTIES TIMEOUT 30 LABELS "smoke")

    add_executable(chunkdb_metrics_http_test tests/metrics_http_tests.cpp src/metrics_http.cpp src/server_socket.cpp src/server_poller.cpp)
    target_link_libraries(chunkdb_metrics_http_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_metrics_http_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME metrics_http COMMAND chunkdb_metrics_http_test)
    set_tests_properties(metrics_http PROPERTIES TIMEOUT 60 LABELS "smoke")

    add_executable(chunkdb_exporter_test tests/exporter_tests.cpp src/exporter_client.cpp src/chunk_connection.cpp src/metrics_http.cpp
        src/server_socket.cpp src/server_poller.cpp)
    target_link_libraries(chunkdb_exporter_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_exporter_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    set(CHUNKDB_EXPORTER_TESTS exporter)
    if(CHUNKDB_WITH_TLS AND OpenSSL_FOUND)
        target_link_libraries(chunkdb_exporter_test PRIVATE OpenSSL::SSL OpenSSL::Crypto)
        target_compile_definitions(chunkdb_exporter_test PRIVATE CHUNKDB_WITH_OPENSSL=1)
        list(APPEND CHUNKDB_EXPORTER_TESTS exporter_tls server_tls_smoke)
    endif()
    add_dependencies(chunkdb_exporter_test chunkdb_exporter chunkdb_server)
    foreach(suite IN LISTS CHUNKDB_EXPORTER_TESTS)
        add_test(NAME ${suite} COMMAND chunkdb_exporter_test $<TARGET_FILE:chunkdb_exporter> $<TARGET_FILE:chunkdb_server> ${suite})
        # It counts on an idle timeout of half a second.
        set_tests_properties(${suite} PROPERTIES TIMEOUT 300 LABELS "smoke" RUN_SERIAL ON)
    endforeach()

    if(CHUNKDB_WITH_TLS AND OpenSSL_FOUND)
        add_executable(chunkdb_server_tls_error_queue_test tests/server_tls_error_queue_tests.cpp
            src/server.cpp src/server_socket.cpp src/server_tls.cpp src/server_poller.cpp
            src/server_idle.cpp src/server_feed.cpp src/server_connection.cpp src/proxy_protocol.cpp)
        target_link_libraries(chunkdb_server_tls_error_queue_test PRIVATE chunkdb_core OpenSSL::SSL OpenSSL::Crypto)
        target_include_directories(chunkdb_server_tls_error_queue_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        target_compile_definitions(chunkdb_server_tls_error_queue_test PRIVATE CHUNKDB_WITH_OPENSSL=1)
        add_test(NAME server_tls_error_queue COMMAND chunkdb_server_tls_error_queue_test)
        set_tests_properties(server_tls_error_queue PROPERTIES TIMEOUT 60 LABELS "smoke")
    endif()

    add_executable(chunkdb_server_integration_test
        tests/server_integration_tests.cpp
        src/server.cpp
        src/server_socket.cpp
        src/server_tls.cpp
        src/server_poller.cpp
        src/server_idle.cpp
        src/server_feed.cpp
        src/server_connection.cpp src/proxy_protocol.cpp
    )
    target_link_libraries(chunkdb_server_integration_test PRIVATE chunkdb_core)
    if(WIN32)
        target_link_libraries(chunkdb_server_integration_test PRIVATE ws2_32)
    endif()
    if(CHUNKDB_WITH_TLS AND OpenSSL_FOUND)
        target_link_libraries(chunkdb_server_integration_test PRIVATE OpenSSL::SSL OpenSSL::Crypto)
        target_compile_definitions(chunkdb_server_integration_test PRIVATE CHUNKDB_WITH_OPENSSL=1)
    endif()
    add_test(NAME server_integration COMMAND chunkdb_server_integration_test)
    add_test(NAME feed_watch COMMAND chunkdb_server_integration_test --feed-watch)
    # Each group has a 60-second phase guard. Software SCRAM under
    # instrumentation can make the progressing full suite exceed 180 seconds.
    set_tests_properties(feed_watch PROPERTIES TIMEOUT 300 LABELS "smoke")
    # A listen that unexpectedly succeeds would otherwise wait forever.
    # It counts on short server deadlines, so no other test runs beside it.
    set_tests_properties(server_integration PROPERTIES TIMEOUT 300 RUN_SERIAL ON)

    add_executable(chunkdb_feed_completed_prefix_reader_test tests/feed_completed_prefix_reader_tests.cpp)
    target_link_libraries(chunkdb_feed_completed_prefix_reader_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_feed_completed_prefix_reader_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME feed_completed_prefix_reader COMMAND chunkdb_feed_completed_prefix_reader_test)
    set_tests_properties(feed_completed_prefix_reader PROPERTIES TIMEOUT 60 LABELS "smoke")

    add_executable(chunkdb_server_slots_protocol_test
        tests/server_slots_protocol_tests.cpp
        src/server.cpp src/server_socket.cpp src/server_tls.cpp
        src/server_poller.cpp
        src/server_idle.cpp src/server_feed.cpp src/server_connection.cpp src/proxy_protocol.cpp
    )
    target_link_libraries(chunkdb_server_slots_protocol_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_server_slots_protocol_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    if(WIN32)
        target_link_libraries(chunkdb_server_slots_protocol_test PRIVATE ws2_32)
    endif()
    if(CHUNKDB_WITH_TLS AND OpenSSL_FOUND)
        target_link_libraries(chunkdb_server_slots_protocol_test PRIVATE OpenSSL::SSL OpenSSL::Crypto)
        target_compile_definitions(chunkdb_server_slots_protocol_test PRIVATE CHUNKDB_WITH_OPENSSL=1)
    endif()
    add_test(NAME feed_slots_protocol COMMAND chunkdb_server_slots_protocol_test)
    set_tests_properties(feed_slots_protocol PROPERTIES TIMEOUT 180 LABELS "smoke" RUN_SERIAL ON)
    add_test(NAME feed_migrations_fence COMMAND chunkdb_server_slots_protocol_test --migration-fence-only)
    set_tests_properties(feed_migrations_fence PROPERTIES TIMEOUT 90)
    add_test(NAME feed_slots_shares COMMAND chunkdb_server_slots_protocol_test --shares-only)
    set_tests_properties(feed_slots_shares PROPERTIES TIMEOUT 120 LABELS "smoke")

    add_executable(chunkdb_server_chunk_model_protocol_test
        tests/server_chunk_model_protocol_tests.cpp
        src/server.cpp src/server_socket.cpp src/server_tls.cpp
        src/server_poller.cpp
        src/server_idle.cpp src/server_feed.cpp src/server_connection.cpp src/proxy_protocol.cpp
    )
    target_link_libraries(chunkdb_server_chunk_model_protocol_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_server_chunk_model_protocol_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    if(WIN32)
        target_link_libraries(chunkdb_server_chunk_model_protocol_test PRIVATE ws2_32)
    endif()
    if(CHUNKDB_WITH_TLS AND OpenSSL_FOUND)
        target_link_libraries(chunkdb_server_chunk_model_protocol_test PRIVATE OpenSSL::SSL OpenSSL::Crypto)
        target_compile_definitions(chunkdb_server_chunk_model_protocol_test PRIVATE CHUNKDB_WITH_OPENSSL=1)
    endif()
    add_test(NAME server_chunk_model_protocol COMMAND chunkdb_server_chunk_model_protocol_test)
    set_tests_properties(server_chunk_model_protocol PROPERTIES TIMEOUT 120 LABELS "smoke")

    if(CHUNKDB_WITH_TLS AND OpenSSL_FOUND)
        add_executable(chunkdb_server_channel_binding_test
            tests/server_channel_binding_tests.cpp
            src/server.cpp src/server_socket.cpp src/server_tls.cpp
            src/server_poller.cpp
            src/server_idle.cpp src/server_feed.cpp src/server_connection.cpp src/proxy_protocol.cpp
        )
        target_link_libraries(chunkdb_server_channel_binding_test PRIVATE chunkdb_core)
        target_include_directories(chunkdb_server_channel_binding_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        if(WIN32)
            target_link_libraries(chunkdb_server_channel_binding_test PRIVATE ws2_32)
        endif()
        target_link_libraries(chunkdb_server_channel_binding_test PRIVATE OpenSSL::SSL OpenSSL::Crypto)
        target_compile_definitions(chunkdb_server_channel_binding_test PRIVATE CHUNKDB_WITH_OPENSSL=1)
        add_test(NAME server_channel_binding COMMAND chunkdb_server_channel_binding_test)
        set_tests_properties(server_channel_binding PROPERTIES TIMEOUT 120 LABELS "smoke")

        add_executable(chunkdb_replication_reads_server_test
            tests/replication_reads_server_tests.cpp
            src/chunk_connection.cpp src/replication_receiver.cpp
            src/server.cpp src/server_socket.cpp src/server_tls.cpp
            src/server_poller.cpp
            src/server_idle.cpp src/server_feed.cpp src/server_connection.cpp src/proxy_protocol.cpp
        )
        target_link_libraries(chunkdb_replication_reads_server_test PRIVATE chunkdb_core)
        target_include_directories(chunkdb_replication_reads_server_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        if(WIN32)
            target_link_libraries(chunkdb_replication_reads_server_test PRIVATE ws2_32)
        endif()
        target_link_libraries(chunkdb_replication_reads_server_test PRIVATE OpenSSL::SSL OpenSSL::Crypto)
        target_compile_definitions(chunkdb_replication_reads_server_test PRIVATE CHUNKDB_WITH_OPENSSL=1)
        add_test(NAME replication_reads_server COMMAND chunkdb_replication_reads_server_test)
        set_tests_properties(replication_reads_server PROPERTIES TIMEOUT 300)

        add_executable(chunkdb_cluster_link_test
            tests/cluster_link_tests.cpp
            src/cluster_link.cpp src/chunk_connection.cpp
            src/server.cpp src/server_socket.cpp src/server_tls.cpp
            src/server_poller.cpp
            src/server_idle.cpp src/server_feed.cpp src/server_connection.cpp src/proxy_protocol.cpp
        )
        target_link_libraries(chunkdb_cluster_link_test PRIVATE chunkdb_core)
        target_include_directories(chunkdb_cluster_link_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        if(WIN32)
            target_link_libraries(chunkdb_cluster_link_test PRIVATE ws2_32)
        endif()
        target_link_libraries(chunkdb_cluster_link_test PRIVATE OpenSSL::SSL OpenSSL::Crypto)
        target_compile_definitions(chunkdb_cluster_link_test PRIVATE CHUNKDB_WITH_OPENSSL=1)
        add_test(NAME cluster_link COMMAND chunkdb_cluster_link_test)
        set_tests_properties(cluster_link PROPERTIES TIMEOUT 300 LABELS "smoke")

        add_executable(chunkdb_group_server_test
            tests/group_server_tests.cpp
            src/server.cpp src/server_socket.cpp src/server_tls.cpp
            src/server_poller.cpp
            src/server_idle.cpp src/server_feed.cpp src/server_connection.cpp src/proxy_protocol.cpp
        )
        target_link_libraries(chunkdb_group_server_test PRIVATE chunkdb_core)
        target_include_directories(chunkdb_group_server_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        if(WIN32)
            target_link_libraries(chunkdb_group_server_test PRIVATE ws2_32)
        endif()
        target_link_libraries(chunkdb_group_server_test PRIVATE OpenSSL::SSL OpenSSL::Crypto)
        target_compile_definitions(chunkdb_group_server_test PRIVATE CHUNKDB_WITH_OPENSSL=1)
        add_test(NAME group_server COMMAND chunkdb_group_server_test)
        set_tests_properties(group_server PROPERTIES TIMEOUT 120 LABELS "smoke")
    endif()

    add_executable(chunkdb_server_migrations_protocol_test
        tests/server_migrations_protocol_tests.cpp
        src/server.cpp src/server_socket.cpp src/server_tls.cpp
        src/server_poller.cpp
        src/server_idle.cpp src/server_feed.cpp src/server_connection.cpp src/proxy_protocol.cpp
    )
    target_link_libraries(chunkdb_server_migrations_protocol_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_server_migrations_protocol_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    if(WIN32)
        target_link_libraries(chunkdb_server_migrations_protocol_test PRIVATE ws2_32)
    endif()
    if(CHUNKDB_WITH_TLS AND OpenSSL_FOUND)
        target_link_libraries(chunkdb_server_migrations_protocol_test PRIVATE OpenSSL::SSL OpenSSL::Crypto)
        target_compile_definitions(chunkdb_server_migrations_protocol_test PRIVATE CHUNKDB_WITH_OPENSSL=1)
    endif()
    add_test(NAME migrations_protocol COMMAND chunkdb_server_migrations_protocol_test)
    set_tests_properties(migrations_protocol PROPERTIES TIMEOUT 180 LABELS "smoke")

    add_executable(chunkdb_server_backup_protocol_test
        tests/server_backup_protocol_tests.cpp
        src/server.cpp src/server_socket.cpp src/server_tls.cpp
        src/server_poller.cpp
        src/server_idle.cpp src/server_feed.cpp src/server_connection.cpp src/proxy_protocol.cpp
    )
    target_link_libraries(chunkdb_server_backup_protocol_test PRIVATE chunkdb_tools)
    target_include_directories(chunkdb_server_backup_protocol_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    if(WIN32)
        target_link_libraries(chunkdb_server_backup_protocol_test PRIVATE ws2_32)
    endif()
    if(CHUNKDB_WITH_TLS AND OpenSSL_FOUND)
        target_link_libraries(chunkdb_server_backup_protocol_test PRIVATE OpenSSL::SSL OpenSSL::Crypto)
        target_compile_definitions(chunkdb_server_backup_protocol_test PRIVATE CHUNKDB_WITH_OPENSSL=1)
    endif()
    add_test(NAME backup_protocol COMMAND chunkdb_server_backup_protocol_test)
    set_tests_properties(backup_protocol PROPERTIES TIMEOUT 180 LABELS "smoke")

    add_executable(chunkdb_server_slots_process_test tests/server_slots_process_tests.cpp src/server_socket.cpp)
    target_link_libraries(chunkdb_server_slots_process_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_server_slots_process_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    if(WIN32)
        target_link_libraries(chunkdb_server_slots_process_test PRIVATE ws2_32)
    endif()
    add_dependencies(chunkdb_server_slots_process_test chunkdb_server)
    add_test(NAME feed_slots_process COMMAND chunkdb_server_slots_process_test $<TARGET_FILE:chunkdb_server>)
    set_tests_properties(feed_slots_process PROPERTIES TIMEOUT 120 LABELS "smoke")

    add_executable(chunkdb_server_bench_test tests/server_bench_tests.cpp)
    target_link_libraries(chunkdb_server_bench_test PRIVATE chunkdb_server_bench_lib)
    target_include_directories(chunkdb_server_bench_test PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/src
        ${CMAKE_CURRENT_SOURCE_DIR}/bench)
    if(WIN32)
        target_link_libraries(chunkdb_server_bench_test PRIVATE ws2_32)
    endif()
    if(CHUNKDB_WITH_TLS AND OpenSSL_FOUND)
        target_compile_definitions(chunkdb_server_bench_test PRIVATE CHUNKDB_WITH_OPENSSL=1)
    endif()
    add_test(NAME server_bench COMMAND chunkdb_server_bench_test)
    if(UNIX)
        find_program(CHUNKDB_BENCH_BASH bash)
        find_program(CHUNKDB_BENCH_JQ jq)
        if(CHUNKDB_BENCH_BASH)
            add_test(NAME docker_scripts COMMAND "${CHUNKDB_BENCH_BASH}"
                "${CMAKE_CURRENT_SOURCE_DIR}/tests/docker_scripts_test.sh" "${CMAKE_CURRENT_SOURCE_DIR}/scripts/docker")
        endif()
        if(CHUNKDB_BENCH_BASH AND CHUNKDB_BENCH_JQ)
            add_test(NAME watch_lag_gate COMMAND "${CHUNKDB_BENCH_BASH}"
                "${CMAKE_CURRENT_SOURCE_DIR}/tests/watch_lag_gate_test.sh"
                "${CMAKE_CURRENT_SOURCE_DIR}/scripts/bench/check_watch_lag.sh" "${CHUNKDB_BENCH_JQ}")
        endif()
    endif()

    add_executable(chunkdb_chunk_map_bench_test tests/chunk_map_bench_tests.cpp)
    target_link_libraries(chunkdb_chunk_map_bench_test PRIVATE chunkdb_bench_data_dir)
    target_include_directories(chunkdb_chunk_map_bench_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/bench)
    add_test(NAME chunk_map_bench_args COMMAND chunkdb_chunk_map_bench_test)

    add_executable(chunkdb_large_world_bench_test
        tests/large_world_bench_tests.cpp
        bench/server_bench_system.cpp
    )
    target_link_libraries(chunkdb_large_world_bench_test PRIVATE chunkdb_core chunkdb_bench_data_dir)
    target_include_directories(chunkdb_large_world_bench_test PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}/bench
        ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME large_world_bench_workers COMMAND chunkdb_large_world_bench_test)
    set_tests_properties(large_world_bench_workers PROPERTIES TIMEOUT 60)

    target_sources(chunkdb_large_world_heap_bench PRIVATE tests/heap_accounting_tests.cpp)
    target_compile_definitions(chunkdb_large_world_heap_bench PRIVATE CHUNKDB_BENCH_HEAP_ACCOUNTING_TESTS=1)
    add_test(NAME heap_accounting COMMAND chunkdb_large_world_heap_bench --check-heap-accounting)
    set_tests_properties(heap_accounting PROPERTIES TIMEOUT 30)

    add_test(NAME chunk_map_bench_smoke COMMAND chunkdb_chunk_map_bench --chunks 256 --ops 2048 --runs 2)
    add_test(NAME chunk_map_bench_lookup_breakdown
        COMMAND "${CMAKE_COMMAND}"
            "-DCHUNK_MAP_BENCH=$<TARGET_FILE:chunkdb_chunk_map_bench>"
            -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/chunk_map_bench_lookup_breakdown.cmake")
    add_test(NAME local_bench_cli
        COMMAND "${CMAKE_COMMAND}"
            "-DSMALL_BENCH=$<TARGET_FILE:chunkdb_bench>"
            "-DLARGE_BENCH=$<TARGET_FILE:chunkdb_large_world_bench>"
            "-DLARGE_HEAP_BENCH=$<TARGET_FILE:chunkdb_large_world_heap_bench>"
            "-DMINGW=$<BOOL:${MINGW}>"
            "-DOBJDUMP=${CMAKE_OBJDUMP}"
            "-DCOMPRESSION_BENCH=$<TARGET_FILE:chunkdb_compression_bench>"
            "-DCRC32_BENCH=$<TARGET_FILE:chunkdb_crc32_bench>"
            -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/local_bench_tests.cmake")
    set_tests_properties(local_bench_cli PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_budget_compare_test tests/budget_compare_tests.cpp)
    target_link_libraries(chunkdb_budget_compare_test PRIVATE chunkdb_budget_compare_lib)
    add_test(NAME budget_compare COMMAND chunkdb_budget_compare_test)
    set_tests_properties(budget_compare PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_durability_crash_hardening_test tests/durability_crash_hardening_tests.cpp)
    target_link_libraries(chunkdb_durability_crash_hardening_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_durability_crash_hardening_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    chunkdb_add_crash_test(durability_crash_hardening chunkdb_durability_crash_hardening_test)

    add_executable(
        chunkdb_snapshot_generation_linger_test
        tests/snapshot_generation_linger_tests.cpp
    )
    target_link_libraries(chunkdb_snapshot_generation_linger_test PRIVATE chunkdb_core)
    chunkdb_add_crash_test(snapshot_generation_linger chunkdb_snapshot_generation_linger_test)

    add_executable(chunkdb_txn_history_test tests/txn_history_tests.cpp)
    target_link_libraries(chunkdb_txn_history_test PRIVATE chunkdb_core)
    target_include_directories(
        chunkdb_txn_history_test
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
    )
    add_test(NAME txn_history COMMAND chunkdb_txn_history_test)

    add_executable(chunkdb_txn_snapshot_test tests/txn_snapshot_tests.cpp)
    target_link_libraries(chunkdb_txn_snapshot_test PRIVATE chunkdb_core)
    target_include_directories(
        chunkdb_txn_snapshot_test
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
    )
    add_test(NAME txn_snapshot COMMAND chunkdb_txn_snapshot_test)

    add_executable(chunkdb_txn_block_deltas_test tests/txn_block_deltas_tests.cpp)
    target_link_libraries(chunkdb_txn_block_deltas_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_txn_block_deltas_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME txn_block_deltas COMMAND chunkdb_txn_block_deltas_test)
    add_executable(chunkdb_txn_block_snapshot_test tests/txn_block_snapshot_tests.cpp)
    target_link_libraries(chunkdb_txn_block_snapshot_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_txn_block_snapshot_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME txn_block_snapshot COMMAND chunkdb_txn_block_snapshot_test)
    add_executable(chunkdb_chunk_storage_allocator_test tests/chunk_storage_allocator_tests.cpp)
    target_link_libraries(chunkdb_chunk_storage_allocator_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_chunk_storage_allocator_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME chunk_storage_allocator COMMAND chunkdb_chunk_storage_allocator_test)
    set_tests_properties(chunk_storage_allocator PROPERTIES TIMEOUT 60 LABELS "smoke")
    add_executable(chunkdb_txn_block_stage_test tests/txn_block_stage_tests.cpp)
    target_link_libraries(chunkdb_txn_block_stage_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_txn_block_stage_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME txn_block_stage COMMAND chunkdb_txn_block_stage_test)
    set_tests_properties(txn_block_stage PROPERTIES TIMEOUT 60 LABELS "smoke")
    if(MINGW)
        # PMR allocation calls and the test's aligned replacements must share one runtime.
        foreach(guard IN ITEMS
            commit_group_format
            feed_alias_recovery
            table_tombstones
            wal_group_frame
        )
            target_link_options(chunkdb_${guard}_test PRIVATE -static-libgcc -static-libstdc++)
        endforeach()
    endif()
    if(MINGW)
        # Allocation guard replacements share the C++ runtime with the library.
        target_link_options(chunkdb_txn_block_deltas_test PRIVATE -static-libgcc -static-libstdc++)
        target_link_options(chunkdb_txn_block_snapshot_test PRIVATE -static-libgcc -static-libstdc++)
        target_link_options(chunkdb_txn_block_stage_test PRIVATE -static-libgcc -static-libstdc++)
    endif()

    add_executable(chunkdb_txn_commit_test tests/txn_commit_tests.cpp)
    target_link_libraries(chunkdb_txn_commit_test PRIVATE chunkdb_tools)
    target_include_directories(
        chunkdb_txn_commit_test
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
    )
    add_test(NAME txn_commit COMMAND chunkdb_txn_commit_test)

    add_executable(chunkdb_txn_crash_test tests/txn_crash_tests.cpp)
    target_link_libraries(chunkdb_txn_crash_test PRIVATE chunkdb_core)
    target_include_directories(
        chunkdb_txn_crash_test
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
    )
    chunkdb_add_crash_test(txn_crash chunkdb_txn_crash_test)

    add_executable(chunkdb_txn_kill_test tests/txn_kill_tests.cpp)
    target_link_libraries(chunkdb_txn_kill_test PRIVATE chunkdb_core)
    target_include_directories(
        chunkdb_txn_kill_test
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
    )
    add_test(NAME txn_kill COMMAND chunkdb_txn_kill_test)

    add_executable(chunkdb_txn_concurrency_test tests/txn_concurrency_tests.cpp)
    target_link_libraries(chunkdb_txn_concurrency_test PRIVATE chunkdb_core)
    target_include_directories(
        chunkdb_txn_concurrency_test
        PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src
    )
    set(txn_concurrency_gdb_probe_args)
    if(CHUNKDB_TXN_CONCURRENCY_GDB)
        find_program(CHUNKDB_TXN_GDB_EXECUTABLE NAMES gdb REQUIRED)
        set(txn_concurrency_gdb_commands "${CMAKE_CURRENT_SOURCE_DIR}/scripts/ci/txn-concurrency.gdb")
        add_test(NAME txn_concurrency
            COMMAND "${CHUNKDB_TXN_GDB_EXECUTABLE}" --nx --batch --quiet -x "${txn_concurrency_gdb_commands}"
                --args "$<TARGET_FILE:chunkdb_txn_concurrency_test>")
        set(txn_concurrency_gdb_probe_args
            "-DGDB_EXECUTABLE=${CHUNKDB_TXN_GDB_EXECUTABLE}"
            "-DGDB_COMMANDS=${txn_concurrency_gdb_commands}")
    else()
        add_test(NAME txn_concurrency COMMAND chunkdb_txn_concurrency_test)
    endif()
    add_test(NAME txn_shared_mutex_reentry
        COMMAND "${CMAKE_COMMAND}"
            "-DTEST_EXECUTABLE=$<TARGET_FILE:chunkdb_txn_concurrency_test>"
            "-DCHECKED=${CHUNKDB_SHARED_MUTEX_CHECK_CONFIG}"
            ${txn_concurrency_gdb_probe_args}
            -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/txn_shared_mutex_reentry.cmake")
    set_tests_properties(txn_shared_mutex_reentry PROPERTIES TIMEOUT 60
        SKIP_REGULAR_EXPRESSION "Shared-mutex owner checks are disabled")

    add_executable(chunkdb_feed_order_test tests/feed_order_tests.cpp)
    target_link_libraries(chunkdb_feed_order_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_feed_order_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME feed_order COMMAND chunkdb_feed_order_test)

    add_executable(chunkdb_catalog_feed_test tests/catalog_feed_tests.cpp)
    target_link_libraries(chunkdb_catalog_feed_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_catalog_feed_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME catalog_feed COMMAND chunkdb_catalog_feed_test)

    add_executable(chunkdb_feed_slot_records_test tests/feed_slot_records_tests.cpp)
    target_link_libraries(chunkdb_feed_slot_records_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_feed_slot_records_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME feed_slot_records COMMAND chunkdb_feed_slot_records_test)

    add_executable(chunkdb_feed_archive_reader_test tests/feed_archive_reader_tests.cpp)
    target_link_libraries(chunkdb_feed_archive_reader_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_feed_archive_reader_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME feed_archive_reader COMMAND chunkdb_feed_archive_reader_test)

    add_executable(chunkdb_feed_slots_test tests/feed_slots_tests.cpp)
    target_link_libraries(chunkdb_feed_slots_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_feed_slots_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME feed_slots COMMAND chunkdb_feed_slots_test)

    add_executable(chunkdb_feed_slots_verify_test tests/feed_slots_verify_tests.cpp)
    target_link_libraries(chunkdb_feed_slots_verify_test PRIVATE chunkdb_tools)
    target_include_directories(chunkdb_feed_slots_verify_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME feed_slots_verify COMMAND chunkdb_feed_slots_verify_test)

    add_executable(chunkdb_feed_slots_crash_test tests/feed_slots_crash_tests.cpp)
    target_link_libraries(chunkdb_feed_slots_crash_test PRIVATE chunkdb_core chunkdb_tools)
    target_include_directories(chunkdb_feed_slots_crash_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    chunkdb_add_crash_test(feed_slots_crash chunkdb_feed_slots_crash_test)
    set_tests_properties(feed_slots_crash PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_wal_archive_test tests/wal_archive_tests.cpp)
    target_link_libraries(chunkdb_wal_archive_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_wal_archive_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME wal_archive COMMAND chunkdb_wal_archive_test)
    set_tests_properties(wal_archive PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_archive_txn_cuts_test tests/archive_txn_cuts_tests.cpp)
    target_link_libraries(chunkdb_archive_txn_cuts_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_archive_txn_cuts_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_dependencies(chunkdb_archive_txn_cuts_test chunkdb_restore)
    chunkdb_add_crash_test(archive_txn_cuts chunkdb_archive_txn_cuts_test $<TARGET_FILE:chunkdb_restore>)
    set_tests_properties(archive_txn_cuts PROPERTIES TIMEOUT 600)

    add_executable(chunkdb_wal_archive_crash_test tests/wal_archive_crash_tests.cpp)
    target_link_libraries(chunkdb_wal_archive_crash_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_wal_archive_crash_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    chunkdb_add_crash_test(wal_archive_crash chunkdb_wal_archive_crash_test)
    set_tests_properties(wal_archive_crash PROPERTIES TIMEOUT 300)

    add_executable(chunkdb_feed_slots_durability_test tests/feed_slots_durability_tests.cpp)
    target_link_libraries(chunkdb_feed_slots_durability_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_feed_slots_durability_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME feed_slots_durability COMMAND chunkdb_feed_slots_durability_test)

    add_executable(chunkdb_feed_watermark_test tests/feed_watermark_tests.cpp)
    target_link_libraries(chunkdb_feed_watermark_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_feed_watermark_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME feed_watermark COMMAND chunkdb_feed_watermark_test)

    add_executable(chunkdb_feed_lifecycle_test tests/feed_lifecycle_tests.cpp)
    target_link_libraries(chunkdb_feed_lifecycle_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_feed_lifecycle_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME feed_lifecycle COMMAND chunkdb_feed_lifecycle_test)

    add_executable(chunkdb_table_feed_limits_test tests/table_feed_limits_tests.cpp)
    target_link_libraries(chunkdb_table_feed_limits_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_table_feed_limits_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME table_feed_limits COMMAND chunkdb_table_feed_limits_test)

    add_executable(chunkdb_replication_apply_test tests/replication_apply_tests.cpp)
    target_link_libraries(chunkdb_replication_apply_test PRIVATE chunkdb_core)
    target_include_directories(chunkdb_replication_apply_test PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
    add_test(NAME replication_apply COMMAND chunkdb_replication_apply_test)
    chunkdb_add_crash_test(replication_apply_crash chunkdb_replication_apply_test --crash)
    chunkdb_add_crash_test(table_promotion_crash chunkdb_replication_apply_test --promote-crash)
    set_tests_properties(table_promotion_crash PROPERTIES TIMEOUT 300)

    # Documentation checks (scripts/test/docker-quickstart.sh and the CI docs job).
    add_library(chunkdb_docs_check_lib STATIC tests/docs_check.cpp)
    target_include_directories(chunkdb_docs_check_lib PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/tests)
    add_executable(chunkdb_docs_check tests/docs_check_main.cpp)
    target_link_libraries(chunkdb_docs_check PRIVATE chunkdb_docs_check_lib)
    add_executable(chunkdb_docs_check_test tests/docs_check_tests.cpp)
    target_link_libraries(chunkdb_docs_check_test PRIVATE chunkdb_docs_check_lib)
    add_test(NAME docs_check COMMAND chunkdb_docs_check_test ${CMAKE_CURRENT_SOURCE_DIR})
    if(CHUNKDB_ENABLE_PACKAGING AND NOT IS_ABSOLUTE "${CMAKE_INSTALL_DOCDIR}")
        add_test(NAME docs_check_release_docs
            COMMAND "${CMAKE_COMMAND}" "-DBUILD_DIR=${CMAKE_CURRENT_BINARY_DIR}" "-DDOC_DIR=${CMAKE_INSTALL_DOCDIR}"
                -P "${CMAKE_CURRENT_SOURCE_DIR}/tests/check_release_docs.cmake")
    endif()

    set(CHUNKDB_TEST_TARGETS
        chunkdb_admin_quarantine_test
        chunkdb_admin_rebuild_version_clock_test
        chunkdb_admin_set_administrator_test
        chunkdb_aggregate_test
        chunkdb_alter_column_test
        chunkdb_archive_base_format_test
        chunkdb_archive_txn_cuts_test
        chunkdb_area_clip_test
        chunkdb_area_copy_test
        chunkdb_area_cursor_test
        chunkdb_area_paging_test
        chunkdb_area_scale_test
        chunkdb_atomic_stream_test
        chunkdb_audit_log_test
        chunkdb_auth_test
        chunkdb_backup_crash_test
        chunkdb_backup_migrations_test
        chunkdb_backup_restore_test
        chunkdb_backup_skip_damaged_test
        chunkdb_backup_test
        chunkdb_block_coordinates_test
        chunkdb_block_selection_test
        chunkdb_read_plan_test
        chunkdb_budget_compare_test
        chunkdb_byte_budgets_test
        chunkdb_cache_eviction_test
        chunkdb_catalog_feed_test
        chunkdb_catalog_revision_crash_test
        chunkdb_catalog_txn_snapshot_test
        chunkdb_check_constraint_test
        chunkdb_check_table_test
        chunkdb_chunk_column_expressions_test
        chunkdb_chunk_columns_test
        chunkdb_chunk_coordinate_index_test
        chunkdb_chunk_file_header_test
        chunkdb_chunk_identity_scan_test
        chunkdb_chunk_identity_test
        chunkdb_chunk_image_test
        chunkdb_chunk_map_bench_test
        chunkdb_chunk_metadata_runtime_test
        chunkdb_chunk_model_persistence_3d_test
        chunkdb_chunk_mutation_model_test
        chunkdb_chunk_schema_test
        chunkdb_chunk_storage_allocator_test
        chunkdb_chunk_storage_format_test
        chunkdb_chunk_vars_test
        chunkdb_chunk_write_memory_test
        chunkdb_column_types_test
        chunkdb_commit_group_coordinator_test
        chunkdb_commit_group_format_test
        chunkdb_commit_group_identity_test
        chunkdb_commit_group_journal_test
        chunkdb_commit_group_owner_format_test
        chunkdb_commit_group_verify_test
        chunkdb_commit_owner_artifact_io_test
        chunkdb_commit_owner_bootstrap_test
        chunkdb_commit_owner_value_format_test
        chunkdb_commit_request_fingerprint_test
        chunkdb_concurrency_eviction_stress_test
        chunkdb_concurrency_test
        chunkdb_conditional_writes_test
        chunkdb_coordinate_hash_seed_test
        chunkdb_coordinate_hash_test
        chunkdb_cql_chunk_model_test
        chunkdb_cql_engine_test
        chunkdb_cql_test
        chunkdb_crc32_test
        chunkdb_crypto_test
        chunkdb_docs_check_test
        chunkdb_durability_crash_hardening_test
        chunkdb_durability_kill_recovery_test
        chunkdb_durability_test
        chunkdb_error_test
        chunkdb_expiry_test
        chunkdb_exporter_test
        chunkdb_expr_test
        chunkdb_feature_activation_records_test
        chunkdb_replication_entry_test
        chunkdb_replication_group_test
        chunkdb_replication_election_test
        chunkdb_replication_members_test
        chunkdb_range_map_test
        chunkdb_range_route_test
        chunkdb_sharded_definitions_test
        chunkdb_cluster_statements_test
        chunkdb_range_records_test
        chunkdb_range_change_test
        chunkdb_range_change_model_test
        chunkdb_replication_member_list_test
        chunkdb_replication_peers_test
        chunkdb_replication_startup_test
        chunkdb_replication_join_test
        chunkdb_replication_votes_test
        chunkdb_replication_report_test
        chunkdb_replication_copy_progress_test
        chunkdb_replication_handover_test
        chunkdb_replication_writes_test
        chunkdb_replication_changes_test
        chunkdb_replication_backup_test
        chunkdb_replication_restore_test
        chunkdb_replication_copy_test
        chunkdb_replication_reads_test
        chunkdb_group_monitoring_test
        chunkdb_server_phase_test
        chunkdb_replication_users_test
        chunkdb_replication_features_test
        chunkdb_replication_renames_test
        chunkdb_replication_slots_test
        chunkdb_replication_indexes_test
        chunkdb_replication_migrations_test
        chunkdb_replication_ranges_test
        chunkdb_replication_failure_matrix_test
        chunkdb_feed_alias_recovery_test
        chunkdb_feed_archive_base_test
        chunkdb_feed_archive_reader_test
        chunkdb_feed_chunk_model_test
        chunkdb_feed_chunk_protocol_test
        chunkdb_feed_completed_prefix_reader_test
        chunkdb_feed_lifecycle_test
        chunkdb_feed_order_test
        chunkdb_feed_replication_test
        chunkdb_feed_slot_records_test
        chunkdb_feed_slots_crash_test
        chunkdb_feed_slots_durability_test
        chunkdb_feed_slots_test
        chunkdb_feed_slots_verify_test
        chunkdb_feed_watermark_test
        chunkdb_file_permissions_test
        chunkdb_geometry_bit_test
        chunkdb_hot_contention_eviction_cycle_stress_test
        chunkdb_large_chunk_cache_test
        chunkdb_maintenance_pool_test
        chunkdb_metrics_http_test
        chunkdb_migrations_crash_test
        chunkdb_migrations_engine_test
        chunkdb_migrations_records_test
        chunkdb_narrowing_test
        chunkdb_ordinary_write_failure_test
        chunkdb_populated_index_format_test
        chunkdb_process_lock_test
        chunkdb_protocol_test
        chunkdb_query_limits_test
        chunkdb_read_only_index_refresh_test
        chunkdb_read_only_intent_replay_test
        chunkdb_recover_table_test
        chunkdb_replication_apply_test
        chunkdb_reply_stream_test
        chunkdb_restore_crash_test
        chunkdb_restore_table_area_test
        chunkdb_restore_table_crash_test
        chunkdb_restore_table_test
        chunkdb_returning_test
        chunkdb_rollback_preflight_test
        chunkdb_schema_test
        chunkdb_schema_versions_test
        chunkdb_scram_test
        chunkdb_secondary_index_test
        chunkdb_secret_file_test
        chunkdb_sectioned_chunk_form_test
        chunkdb_security_regression_test
        chunkdb_server_backup_protocol_test
        chunkdb_server_bench_test
        chunkdb_server_chunk_model_protocol_test
        chunkdb_server_defaults_test
        chunkdb_server_framing_test
        chunkdb_server_integration_test
        chunkdb_server_migrations_protocol_test
        chunkdb_server_poller_test
        chunkdb_server_process_test
        chunkdb_server_slots_process_test
        chunkdb_server_slots_protocol_test
        chunkdb_server_socket_test
        chunkdb_shared_durability_log_test
        chunkdb_shared_file_input_test
        chunkdb_shared_mutex_first_use_test
        chunkdb_snapshot_generation_linger_test
        chunkdb_statement_control_test
        chunkdb_statement_store_test
        chunkdb_storage_test
        chunkdb_store_manifest_test
        chunkdb_table_catalog_test
        chunkdb_table_chunk_columns_test
        chunkdb_table_feed_limits_test
        chunkdb_table_tombstones_test
        chunkdb_txn_block_deltas_test
        chunkdb_txn_block_snapshot_test
        chunkdb_txn_block_stage_test
        chunkdb_txn_commit_test
        chunkdb_txn_concurrency_test
        chunkdb_txn_crash_test
        chunkdb_txn_engine_test
        chunkdb_txn_history_test
        chunkdb_txn_intent_format_test
        chunkdb_txn_kill_test
        chunkdb_txn_read_only_test
        chunkdb_txn_requests_test
        chunkdb_txn_snapshot_test
        chunkdb_typed_chunk_form_size_test
        chunkdb_typed_chunk_form_test
        chunkdb_typed_columns_test
        chunkdb_uri_test
        chunkdb_user_admission_test
        chunkdb_user_registry_test
        chunkdb_users_engine_test
        chunkdb_users_file_test
        chunkdb_verify_index_test
        chunkdb_verify_memory_test
        chunkdb_version_clock_test
        chunkdb_wal_archive_crash_test
        chunkdb_wal_archive_test
        chunkdb_wal_barrier_memory_test
        chunkdb_wal_checkpoint_cycle_test
        chunkdb_wal_durability_pin_test
        chunkdb_wal_format_test
        chunkdb_wal_group_commit_test
        chunkdb_wal_group_frame_test
        chunkdb_wal_prefix_test
        chunkdb_wal_recovery_scenarios_test
        chunkdb_wal_stream_replay_test
        chunkdb_world_coordinates_3d_test
        chunkdb_world_ops_regression_test
        chunkdb_world_ops_test
        chunkdb_commit_group_wal_test
        chunkdb_commit_group_wal_discovery_test
        chunkdb_large_world_bench_test
    )
    if(TARGET chunkdb_server_tls_error_queue_test)
        list(APPEND CHUNKDB_TEST_TARGETS chunkdb_server_tls_error_queue_test chunkdb_server_channel_binding_test
            chunkdb_replication_reads_server_test chunkdb_cluster_link_test chunkdb_group_server_test)
    endif()
    list(SORT CHUNKDB_TEST_TARGETS)
    if(MSVC)
        set(CHUNKDB_TEST_UNDEBUG_OPTION /UNDEBUG)
    else()
        set(CHUNKDB_TEST_UNDEBUG_OPTION -UNDEBUG)
    endif()
    foreach(CHUNKDB_TEST_TARGET IN LISTS CHUNKDB_TEST_TARGETS)
        target_compile_options(${CHUNKDB_TEST_TARGET} PRIVATE ${CHUNKDB_TEST_UNDEBUG_OPTION})
    endforeach()

    # Automated guard: every test executable (named chunkdb_*_test) must be in
    # CHUNKDB_TEST_TARGETS so it keeps assertions enabled (-UNDEBUG) in every
    # build configuration, including Release. Without this a new assertion-based
    # test target could be added and silently run with asserts compiled out,
    # and a warning-as-error Release build could fail on now-unused variables.
    get_property(CHUNKDB_ALL_BUILDSYSTEM_TARGETS
        DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR} PROPERTY BUILDSYSTEM_TARGETS)
    foreach(CHUNKDB_CANDIDATE_TARGET IN LISTS CHUNKDB_ALL_BUILDSYSTEM_TARGETS)
        if(CHUNKDB_CANDIDATE_TARGET MATCHES "^chunkdb_.*_test$")
            if(NOT CHUNKDB_CANDIDATE_TARGET IN_LIST CHUNKDB_TEST_TARGETS)
                message(FATAL_ERROR
                    "Test target '${CHUNKDB_CANDIDATE_TARGET}' is not listed in "
                    "CHUNKDB_TEST_TARGETS. Add it there so assertions stay enabled "
                    "(-UNDEBUG) in every build configuration.")
            endif()
        endif()
    endforeach()

    set(CHUNKDB_SMOKE_TESTS
        statement_control
        statement_store
        reply_stream
        server_framing
        server_poller
        server_socket
        feed_migrations_fence
        migrations_records
        feature_activation_records
        replication_entry
        replication_group
        replication_election
        replication_members
        range_map
        range_route
        sharded_definitions
        cluster_statements
        range_records
        range_change
        range_change_model
        replication_member_list
        replication_peers
        replication_startup
        replication_join
        replication_votes
        replication_report
        replication_copy_progress
        replication_handover
        replication_writes
        replication_changes
        replication_backup
        replication_restore
        replication_copy
        replication_reads
        group_monitoring
        server_phase
        replication_users
        replication_features
        replication_renames
        replication_slots
        replication_indexes
        replication_migrations
        replication_ranges
        replication_failure_matrix
        migrations_engine
        feed_slot_records
        feed_archive_reader
        feed_slots
        feed_slots_verify
        feed_slots_durability
        feed_order
        catalog_feed
        feed_watermark
        feed_lifecycle
        table_feed_limits
        geometry_bit
        sectioned_chunk_form
        txn_intent_format
        populated_index_format
        archive_base_format
        commit_owner_value_format
        chunk_file_header
        chunk_identity
        chunk_schema
        chunk_storage_format
        chunk_columns
        chunk_metadata_runtime
        chunk_column_expressions
        typed_chunk_form
        atomic_stream
        block_coordinates
        wal_prefix
        wal_stream_replay
        shared_file_input
        wal_durability_pin
        chunk_coordinate_index
        read_only_index_refresh
        table_chunk_columns
        world_coordinates_3d
        feed_archive_base
        feed_alias_recovery
        chunk_mutation_model
        chunk_identity_scan
        rollback_preflight
        table_tombstones
        cql_chunk_model
        area_copy
        feed_chunk_model
        feed_chunk_protocol
        chunk_model_persistence_3d
        verify_index
        verify_memory
        storage
        store_manifest
        chunk_vars
        server_process
        table_catalog
        schema
        typed_columns
        schema_versions
        column_types
        narrowing
        cql
        expr
        cql_engine
        conditional_writes
        returning_writes
        txn_engine
        chunk_write_memory
        crypto
        scram
        secret_file
        users_file
        file_permissions
        user_registry
        users_engine
        chunk_image
        wal_format
        protocol
        auth
        audit_log
        crc32
        error_handling
        concurrency
        uri
        server_defaults
        process_lock
        durability
        cache_eviction
        store_eviction_first_use
        durability_kill_recovery
        wal_recovery_scenarios
        wal_checkpoint_cycle
        wal_group_commit
        shared_durability_log
        world_ops
        world_ops_regression
        version_clock
        block_selection
        read_plan
        read_only_intent_replay
        security_regression
        server_integration
        server_bench
        chunk_map_bench_smoke
        chunk_map_bench_lookup_breakdown
        chunk_map_bench_args
        budget_compare
        txn_history
        txn_snapshot
        txn_block_deltas
        txn_block_snapshot
        chunk_storage_allocator
        txn_block_stage
        txn_commit
        txn_kill
        txn_concurrency
        txn_shared_mutex_reentry
        shared_mutex_native_init
        shared_mutex_first_use
        wal_boundary_mutex_first_use
        docs_check
        alter_column
        schema_check
        txn_read_only
        user_admission
        maintenance_pool
        admin_rebuild_version_clock
        replication_apply
        expiry
        wal_archive
        feed_replication
        large_world_bench_workers
        heap_accounting
        local_bench_cli
    )
    if(WIN32)
        add_test(
            NAME server_bench_cleanup_smoke
            COMMAND chunkdb_server_bench --server-mode spawn --requests 200 --tests ping --clients 2 --port 0
        )
        list(APPEND CHUNKDB_SMOKE_TESTS server_bench_cleanup_smoke)
    endif()
    set(CHUNKDB_STRESS_TESTS
        concurrency_eviction_stress
        hot_contention_eviction_cycle_stress
    )
    if(TARGET chunkdb_server_tls_error_queue_test)
        list(APPEND CHUNKDB_SMOKE_TESTS server_tls_error_queue)
    endif()
    if(TEST docs_check_release_docs)
        list(APPEND CHUNKDB_SMOKE_TESTS docs_check_release_docs)
    endif()
    set_tests_properties(${CHUNKDB_SMOKE_TESTS} PROPERTIES LABELS "smoke")
    set_tests_properties(${CHUNKDB_STRESS_TESTS} PROPERTIES LABELS "stress")

    set(CHUNKDB_CRASH_TARGETS "")
    get_property(CHUNKDB_REGISTERED_TESTS DIRECTORY PROPERTY TESTS)
    foreach(CHUNKDB_TEST IN LISTS CHUNKDB_REGISTERED_TESTS)
        get_property(CHUNKDB_TEST_LABELS TEST "${CHUNKDB_TEST}" PROPERTY LABELS)
        # Bound smoke tests on every platform, leaving suite-specific limits in place.
        if("smoke" IN_LIST CHUNKDB_TEST_LABELS)
            get_property(CHUNKDB_HAS_TIMEOUT TEST "${CHUNKDB_TEST}" PROPERTY TIMEOUT SET)
            if(NOT CHUNKDB_HAS_TIMEOUT)
                set_tests_properties("${CHUNKDB_TEST}" PROPERTIES TIMEOUT 300)
            endif()
        endif()
        # Every crash-labelled test must have a build target in the workflow.
        if("crash" IN_LIST CHUNKDB_TEST_LABELS)
            get_property(CHUNKDB_CRASH_TARGET GLOBAL PROPERTY "CHUNKDB_CRASH_TARGET_${CHUNKDB_TEST}")
            if(NOT TARGET "${CHUNKDB_CRASH_TARGET}")
                message(FATAL_ERROR "Register crash test '${CHUNKDB_TEST}' with chunkdb_add_crash_test.")
            endif()
            list(APPEND CHUNKDB_CRASH_TARGETS "${CHUNKDB_CRASH_TARGET}")
        endif()
    endforeach()
    list(REMOVE_DUPLICATES CHUNKDB_CRASH_TARGETS)
    list(SORT CHUNKDB_CRASH_TARGETS)
    string(JOIN " " CHUNKDB_CRASH_COMMAND_TARGETS ${CHUNKDB_CRASH_TARGETS})
    file(GENERATE OUTPUT "${CMAKE_CURRENT_BINARY_DIR}/crash-test-targets.txt"
        CONTENT "${CHUNKDB_CRASH_COMMAND_TARGETS}\n" NEWLINE_STYLE UNIX)
endif()

if(CHUNKDB_ENABLE_PACKAGING)
    install(
        TARGETS
            chunkdb_server
            chunkdb_bench
            chunkdb_server_bench
            chunkdb_verify
            chunkdb_restore
            chunkdb_admin
            chunkdb_exporter
        RUNTIME DESTINATION ${CMAKE_INSTALL_BINDIR}
    )

    install(
        FILES
            README.md
            LICENSE
            docs/DURABILITY_CONTRACT.md
            docs/KNOWN_LIMITATIONS.md
        DESTINATION ${CMAKE_INSTALL_DOCDIR}
        COMPONENT release_docs
    )
    install(
        DIRECTORY docs
        DESTINATION ${CMAKE_INSTALL_DOCDIR}
        COMPONENT release_docs
    )
    configure_file(cmake/package_doc_links.cmake.in package_doc_links.cmake @ONLY)
    install(SCRIPT "${CMAKE_CURRENT_BINARY_DIR}/package_doc_links.cmake" COMPONENT release_docs)

    set(CPACK_PACKAGE_NAME "chunkdb")
    set(CPACK_PACKAGE_VENDOR "chunkdb")
    set(CPACK_PACKAGE_VERSION "${PROJECT_VERSION}")
    set(CPACK_PACKAGE_FILE_NAME "${CPACK_PACKAGE_NAME}-${CPACK_PACKAGE_VERSION}-${CMAKE_SYSTEM_NAME}-${CMAKE_SYSTEM_PROCESSOR}")
    set(CPACK_RESOURCE_FILE_LICENSE "${CMAKE_CURRENT_SOURCE_DIR}/LICENSE")
    set(CPACK_RESOURCE_FILE_README "${CMAKE_CURRENT_SOURCE_DIR}/README.md")
    set(CPACK_STRIP_FILES OFF)
    set(CPACK_GENERATOR "TGZ;ZIP")
    include(CPack)
endif()

if(CHUNKDB_FUZZ OR CHUNKDB_BUILD_TESTS)
    add_subdirectory(fuzz)
endif()
