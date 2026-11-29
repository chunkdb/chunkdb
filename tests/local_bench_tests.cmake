# Exercise the real CLI paths with a private fixture.
cmake_minimum_required(VERSION 3.20)

string(RANDOM LENGTH 20 ALPHABET 0123456789abcdef suffix)
set(fixture "${CMAKE_CURRENT_BINARY_DIR}/local-bench-test-${suffix}")
if(EXISTS "${fixture}")
    message(FATAL_ERROR "Benchmark test fixture already exists")
endif()
file(MAKE_DIRECTORY "${fixture}")

function(run_small parent)
    execute_process(COMMAND "${SMALL_BENCH}" --ops 4 --data-dir "${parent}" ${ARGN}
        RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error TIMEOUT 30)
    if(NOT status STREQUAL "0")
        message(FATAL_ERROR "chunkdb_bench failed (${status}): ${error}\n${output}")
    endif()
endfunction()

set(small "${fixture}/small")
file(MAKE_DIRECTORY "${small}" "${small}-typed")
file(WRITE "${small}/other.txt" "parent contents\n")
file(WRITE "${small}-typed/other.txt" "sibling contents\n")
run_small("${small}")
file(READ "${small}/other.txt" parent_contents)
file(READ "${small}-typed/other.txt" sibling_contents)
file(GLOB small_contents RELATIVE "${small}" "${small}/*")
if(NOT small_contents STREQUAL "other.txt" OR
   NOT parent_contents STREQUAL "parent contents\n" OR NOT sibling_contents STREQUAL "sibling contents\n")
    message(FATAL_ERROR "chunkdb_bench modified paths it does not own or left its workspace")
endif()
run_small("${small}" --keep-data)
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
execute_process(COMMAND "${LARGE_BENCH}" --data-dir "${large}" --cache 16 --chunks 1 --repeats 1 --output csv
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error TIMEOUT 30)
if(NOT status STREQUAL "0")
    message(FATAL_ERROR "chunkdb_large_world_bench failed (${status}): ${error}\n${output}")
endif()
if(error MATCHES "sparse_system ")
    message(FATAL_ERROR "Large-world system stats must be opt-in")
endif()
string(REGEX MATCH "^[^\n]+" csv_header "${output}")

execute_process(COMMAND "${LARGE_BENCH}" --data-dir "${large}" --cache 16 --chunks 2
    --threads 2 --repeats 2 --output csv --system-stats
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error TIMEOUT 30)
string(REGEX MATCH "^[^\n]+" stats_csv_header "${output}")
string(REGEX MATCHALL "\n[12],2,16,2,relaxed," stats_csv_rows "${output}")
list(LENGTH stats_csv_rows count)
if(NOT status STREQUAL "0" OR NOT stats_csv_header STREQUAL csv_header
   OR NOT count EQUAL 2 OR output MATCHES "sparse_system ")
    message(FATAL_ERROR "Large-world system stats changed CSV output (${status}): ${error}\n${output}")
endif()
foreach(run RANGE 1 2)
    if(NOT error MATCHES "sparse_system run=${run} phase=warmup [^\n]*engine_version_clock_extensions=1 [^\n]*eviction_probes=0 "
       OR NOT error MATCHES "sparse_system run=${run} phase=write [^\n]*engine_version_clock_extensions=0 [^\n]*eviction_probes=[1-9][0-9]* ")
        message(FATAL_ERROR "Expected separate warm-up and measured counter deltas for repeat ${run}: ${error}")
    endif()
    if(EXISTS "/proc/thread-self/schedstat" AND EXISTS "/proc/thread-self/stat")
        if(NOT error MATCHES "sparse_system run=${run} phase=warmup [^\n]*writers_measured=1 writer_cpu_s="
           OR NOT error MATCHES "sparse_system run=${run} phase=write [^\n]*writers_measured=2 writer_cpu_s=")
            message(FATAL_ERROR "Expected all writer threads to be sampled in repeat ${run}: ${error}")
        endif()
    endif()
endforeach()

execute_process(COMMAND "${LARGE_BENCH}" --scenario flush --system-stats
    RESULT_VARIABLE status OUTPUT_QUIET ERROR_VARIABLE error TIMEOUT 5)
if(NOT status STREQUAL "1" OR NOT error MATCHES "--system-stats requires the sparse-writes scenario")
    message(FATAL_ERROR "Expected --system-stats to reject other large-world scenarios (${status}): ${error}")
endif()

file(READ "${large}/run-1-t1/other.txt" run_contents)
file(READ "${large}/chunkdb-sync-probe.tmp" probe_contents)
file(GLOB large_contents RELATIVE "${large}" "${large}/*")
if(NOT large_contents STREQUAL "chunkdb-sync-probe.tmp;run-1-t1" OR
   NOT run_contents STREQUAL "run contents\n" OR NOT probe_contents STREQUAL "probe contents\n")
    message(FATAL_ERROR "chunkdb_large_world_bench modified paths it does not own or left its workspace")
endif()

function(expect_bad_flag binary flag value expected_status)
    execute_process(COMMAND "${binary}" "${flag}" "${value}" ${ARGN}
        RESULT_VARIABLE status OUTPUT_QUIET ERROR_VARIABLE error TIMEOUT 5)
    if(NOT status STREQUAL expected_status OR NOT error MATCHES "invalid ${flag} value")
        message(FATAL_ERROR "${flag} ${value} did not give a flag-specific error (${status}): ${error}")
    endif()
endfunction()

expect_bad_flag("${SMALL_BENCH}" --ops -1 1 --data-dir "${fixture}/invalid-small")
expect_bad_flag("${LARGE_BENCH}" --threads 4294967296 1 --data-dir "${fixture}/invalid-large"
    --scenario flush --cache 1 --chunks 1 --repeats 1)
expect_bad_flag("${COMPRESSION_BENCH}" --state-bytes 0 2)
expect_bad_flag("${COMPRESSION_BENCH}" --state-bytes 18446744073709551615 2)
expect_bad_flag("${COMPRESSION_BENCH}" --iterations 18446744073709551615 2)
expect_bad_flag("${COMPRESSION_BENCH}" --state-bytes 67108865 2)
expect_bad_flag("${COMPRESSION_BENCH}" --iterations 8388609 2)
expect_bad_flag("${CRC32_BENCH}" --runs 0 2 --bytes-per-run 1)

file(REMOVE_RECURSE "${fixture}")
