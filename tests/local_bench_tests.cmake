# Exercise the real CLI paths with a private fixture. CTest bounds the entire suite.
cmake_minimum_required(VERSION 3.20)

string(RANDOM LENGTH 20 ALPHABET 0123456789abcdef suffix)
set(fixture "${CMAKE_CURRENT_BINARY_DIR}/local-bench-test-${suffix}")
if(EXISTS "${fixture}")
    message(FATAL_ERROR "Benchmark test fixture already exists")
endif()
file(MAKE_DIRECTORY "${fixture}")

function(run_small parent description)
    message(NOTICE "local_bench_cli: chunkdb_bench ${description}")
    execute_process(COMMAND "${SMALL_BENCH}" --ops 4 --data-dir "${parent}" ${ARGN}
        RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
    if(NOT status STREQUAL "0")
        message(FATAL_ERROR "chunkdb_bench failed (${status}): ${error}\n${output}")
    endif()
endfunction()

set(small "${fixture}/small")
file(MAKE_DIRECTORY "${small}" "${small}-typed")
file(WRITE "${small}/other.txt" "parent contents\n")
file(WRITE "${small}-typed/other.txt" "sibling contents\n")
run_small("${small}" "workspace cleanup")
file(READ "${small}/other.txt" parent_contents)
file(READ "${small}-typed/other.txt" sibling_contents)
file(GLOB small_contents RELATIVE "${small}" "${small}/*")
if(NOT small_contents STREQUAL "other.txt" OR
   NOT parent_contents STREQUAL "parent contents\n" OR NOT sibling_contents STREQUAL "sibling contents\n")
    message(FATAL_ERROR "chunkdb_bench modified paths it does not own or left its workspace")
endif()
run_small("${small}" "retained workspace" --keep-data)
file(GLOB workspaces LIST_DIRECTORIES true "${small}/chunkdb-bench-*")
list(LENGTH workspaces count)
if(NOT count EQUAL 1)
    message(FATAL_ERROR "Expected one retained chunkdb_bench workspace")
endif()
list(GET workspaces 0 workspace)
if(NOT IS_DIRECTORY "${workspace}/raw" OR NOT IS_DIRECTORY "${workspace}/typed")
    message(FATAL_ERROR "Both stores must be inside the retained workspace")
endif()

set(large "${fixture}/large")
file(MAKE_DIRECTORY "${large}/run-1-t1")
file(WRITE "${large}/run-1-t1/other.txt" "run contents\n")
file(WRITE "${large}/chunkdb-sync-probe.tmp" "probe contents\n")
message(NOTICE "local_bench_cli: chunkdb_large_world_bench relaxed CSV")
execute_process(COMMAND "${LARGE_BENCH}" --data-dir "${large}" --cache 16 --chunks 1 --repeats 1 --output csv
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
if(NOT status STREQUAL "0")
    message(FATAL_ERROR "chunkdb_large_world_bench failed (${status}): ${error}\n${output}")
endif()
if(error MATCHES "sparse_system ")
    message(FATAL_ERROR "Large-world system stats must be opt-in")
endif()
string(REGEX MATCH "^[^\n]+" csv_header "${output}")
if(NOT output MATCHES "^run,threads,cache,[^\r\n]*,wal_streams_after_warmup\r?\n1,[^\r\n]*,0\r?\n$")
    message(FATAL_ERROR "Relaxed sparse warm-up must report clean CSV with zero open streams: ${output}")
endif()

message(NOTICE "local_bench_cli: chunkdb_large_world_bench CSV with system stats")
execute_process(COMMAND "${LARGE_BENCH}" --data-dir "${large}" --cache 16 --chunks 2
    --threads 2 --repeats 2 --output csv --system-stats
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
string(REGEX MATCH "^[^\n]+" stats_csv_header "${output}")
string(REGEX MATCHALL "\n[0-9]+,[^\n]*" stats_csv_rows "${output}")
list(LENGTH stats_csv_rows count)
if(NOT status STREQUAL "0" OR NOT stats_csv_header STREQUAL csv_header
   OR NOT count EQUAL 2 OR output MATCHES "sparse_system ")
    message(FATAL_ERROR "Large-world system stats changed CSV output (${status}): ${error}\n${output}")
endif()
foreach(run RANGE 1 2)
    string(REGEX MATCHALL "\n${run},2,16,2,relaxed,[^\n]*" csv_run_rows "${output}")
    list(LENGTH csv_run_rows count)
    if(NOT count EQUAL 1)
        message(FATAL_ERROR "Expected exactly one CSV row for repeat ${run}: ${output}")
    endif()
    foreach(phase IN ITEMS warmup write)
        string(REGEX MATCHALL "(^|\n)sparse_system run=${run} phase=${phase} [^\n]*" phase_lines "${error}")
        list(LENGTH phase_lines count)
        if(NOT count EQUAL 1)
            message(FATAL_ERROR "Expected exactly one ${phase} diagnostic for repeat ${run}: ${error}")
        endif()
        list(GET phase_lines 0 phase_line)
        if(phase STREQUAL "warmup")
            set(writers 1)
            set(clock_extensions 1)
            set(eviction_probes "0")
        else()
            set(writers 2)
            set(clock_extensions 0)
            set(eviction_probes "[1-9][0-9]*")
        endif()
        if(NOT phase_line MATCHES " engine_version_clock_extensions=${clock_extensions} "
           OR NOT phase_line MATCHES " eviction_probes=${eviction_probes} ")
            message(FATAL_ERROR "Unexpected counter deltas for repeat ${run} ${phase}: ${phase_line}")
        endif()
        if(CMAKE_HOST_SYSTEM_NAME STREQUAL "Linux")
            if(NOT phase_line MATCHES " writers_measured=${writers} writer_cpu_s=[0-9]+[.][0-9]+ writer_sampling_skew_ms=[0-9]+[.][0-9]+")
                message(FATAL_ERROR "Expected CPU and sample skew for all writers: ${phase_line}")
            endif()
            # Availability is sampled at the writer boundaries. Check the
            # pair if supplied, regardless of the host's current setting.
            if(phase_line MATCHES " writer_(runqueue|off_cpu)_s=" AND
               NOT phase_line MATCHES " writer_runqueue_s=[0-9]+[.][0-9]+ writer_off_cpu_s=[0-9]+[.][0-9]+( |$)")
                message(FATAL_ERROR "Expected both writer delay fields when available: ${phase_line}")
            endif()
        endif()
    endforeach()
endforeach()

message(NOTICE "local_bench_cli: chunkdb_large_world_bench system stats scenario validation")
execute_process(COMMAND "${LARGE_BENCH}" --scenario flush --system-stats
    RESULT_VARIABLE status OUTPUT_QUIET ERROR_VARIABLE error)
if(NOT status STREQUAL "1" OR NOT error MATCHES "--system-stats requires the sparse-writes scenario")
    message(FATAL_ERROR "Expected --system-stats to reject other large-world scenarios (${status}): ${error}")
endif()

# Use a file as the parent so a broken argument check cannot start the workload.
message(NOTICE "local_bench_cli: chunkdb_large_world_bench system stats writer limit")
execute_process(COMMAND "${LARGE_BENCH}" --data-dir "${large}/chunkdb-sync-probe.tmp"
    --threads 4294967294 --cache 1 --chunks 1 --system-stats
    RESULT_VARIABLE status OUTPUT_QUIET ERROR_VARIABLE error)
if(NOT status STREQUAL "1" OR NOT error MATCHES "--system-stats supports at most 1024 writers")
    message(FATAL_ERROR "Expected oversized system-stats request to fail during parsing (${status}): ${error}")
endif()

file(READ "${large}/run-1-t1/other.txt" run_contents)
file(READ "${large}/chunkdb-sync-probe.tmp" probe_contents)
file(GLOB large_contents RELATIVE "${large}" "${large}/*")
if(NOT large_contents STREQUAL "chunkdb-sync-probe.tmp;run-1-t1" OR
   NOT run_contents STREQUAL "run contents\n" OR NOT probe_contents STREQUAL "probe contents\n")
    message(FATAL_ERROR "chunkdb_large_world_bench modified paths it does not own or left its workspace")
endif()

if(CMAKE_HOST_SYSTEM_NAME STREQUAL "Linux")
    function(run_large_csv expected_streams)
        message(NOTICE "local_bench_cli: chunkdb_large_world_bench descriptor cap with ${expected_streams} warm streams")
        execute_process(COMMAND sh -c [=[ulimit -S -n 64 && exec "$@"]=] sh
            "${LARGE_BENCH}" --data-dir "${large}" --cache 16 --chunks 1 --repeats 1
            --durability fsync-wal --output csv ${ARGN}
            RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error)
        if(NOT status STREQUAL "0" OR
           NOT output MATCHES "^run,threads,cache,[^\n]*,wal_streams_after_warmup\n1,[^\n]*,${expected_streams}\n$")
            message(FATAL_ERROR "Expected clean CSV and ${expected_streams} warm streams (${status}): ${error}\n${output}")
        endif()
        set(large_diagnostics "${error}" PARENT_SCOPE)
    endfunction()

    run_large_csv(1 --max-open-wal-streams 1)
    run_large_csv(2 --max-open-wal-streams 2)
    run_large_csv(16 --warmup-memory-details)
    if(NOT large_diagnostics MATCHES "max_open_wal_streams clamped by RLIMIT_NOFILE reserve")
        message(FATAL_ERROR "Expected a descriptor clamp warning on stderr: ${large_diagnostics}")
    endif()
    foreach(phase baseline warm)
        if(NOT large_diagnostics MATCHES "phase=${phase} rss_anon_bytes=[0-9]+ rss_file_bytes=[0-9]+ rss_shmem_bytes=[0-9]+")
            message(FATAL_ERROR "Missing ${phase} RSS breakdown on stderr: ${large_diagnostics}")
        endif()
    endforeach()

    message(NOTICE "local_bench_cli: chunkdb_large_world_bench warm-up trim")
    execute_process(COMMAND "${CMAKE_COMMAND}" -E env --unset=LD_PRELOAD
        "${LARGE_BENCH}" --data-dir "${large}" --cache 16 --chunks 1 --repeats 1 --trim-warmup
        RESULT_VARIABLE status OUTPUT_QUIET ERROR_VARIABLE error)
    if(status STREQUAL "0")
        if(NOT error MATCHES "phase=post-trim rss_anon_bytes=[0-9]+ rss_file_bytes=[0-9]+ rss_shmem_bytes=[0-9]+" OR
           NOT error MATCHES "warmup_trim run=1 released=[01]")
            message(FATAL_ERROR "Missing post-trim RSS breakdown: ${error}")
        endif()
    elseif(NOT status STREQUAL "1" OR NOT error MATCHES "--trim-warmup requires Linux with glibc")
        message(FATAL_ERROR "Trim diagnostic failed (${status}): ${error}")
    endif()
endif()

message(NOTICE "local_bench_cli: chunkdb_large_world_bench missing heap profiler")
execute_process(COMMAND "${CMAKE_COMMAND}" -E env --unset=HEAPPROFILE "${LARGE_BENCH}"
    --data-dir "${fixture}/unprofiled" --profile-warmup
    RESULT_VARIABLE status OUTPUT_QUIET ERROR_VARIABLE error)
if(NOT status STREQUAL "1" OR NOT error MATCHES "--profile-warmup (requires|is supported)")
    message(FATAL_ERROR "Expected an error when requesting heap profiles without a running profiler (${status}): ${error}")
endif()

function(expect_bad_flag binary flag value expected_status)
    get_filename_component(name "${binary}" NAME)
    message(NOTICE "local_bench_cli: ${name} rejects ${flag} ${value}")
    execute_process(COMMAND "${binary}" "${flag}" "${value}" ${ARGN}
        RESULT_VARIABLE status OUTPUT_QUIET ERROR_VARIABLE error)
    if(NOT status STREQUAL expected_status OR NOT error MATCHES "invalid ${flag} value")
        message(FATAL_ERROR "${flag} ${value} did not give a flag-specific error (${status}): ${error}")
    endif()
endfunction()

expect_bad_flag("${SMALL_BENCH}" --ops -1 1 --data-dir "${fixture}/invalid-small")
expect_bad_flag("${LARGE_BENCH}" --threads 4294967296 1 --data-dir "${fixture}/invalid-large"
    --scenario flush --cache 1 --chunks 1 --repeats 1)
expect_bad_flag("${LARGE_BENCH}" --max-open-wal-streams 0 1 --data-dir "${fixture}/invalid-large")
expect_bad_flag("${COMPRESSION_BENCH}" --state-bytes 0 2)
expect_bad_flag("${COMPRESSION_BENCH}" --state-bytes 18446744073709551615 2)
expect_bad_flag("${COMPRESSION_BENCH}" --iterations 18446744073709551615 2)
expect_bad_flag("${COMPRESSION_BENCH}" --state-bytes 67108865 2)
expect_bad_flag("${COMPRESSION_BENCH}" --iterations 8388609 2)
expect_bad_flag("${CRC32_BENCH}" --runs 0 2 --bytes-per-run 1)

file(REMOVE_RECURSE "${fixture}")
