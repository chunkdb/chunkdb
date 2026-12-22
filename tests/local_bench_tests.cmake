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

if(MINGW)
    message(NOTICE "local_bench_cli: chunkdb_large_world_heap_bench MinGW DLL imports")
    execute_process(COMMAND "${OBJDUMP}" -p "${LARGE_HEAP_BENCH}"
        RESULT_VARIABLE status OUTPUT_VARIABLE imports ERROR_VARIABLE error TIMEOUT 10)
    string(TOLOWER "${imports}" imports)
    if(NOT status STREQUAL "0" OR NOT imports MATCHES "dll name:"
       OR imports MATCHES "dll name:[^\r\n]*libstdc")
        message(FATAL_ERROR "Expected the counting benchmark to link libstdc++ statically (${status}): ${error}\n${imports}")
    endif()
endif()

function(check_heap_samples durability warm_streams cache result)
    message(NOTICE "local_bench_cli: chunkdb_large_world_heap_bench ${durability} heap samples with ${cache} chunks")
    execute_process(COMMAND "${LARGE_HEAP_BENCH}" --data-dir "${large}" --cache "${cache}" --repeats 2
        --durability "${durability}" --heap-accounting --max-open-wal-streams 1 --log-level info
        RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error TIMEOUT 30)
    string(REGEX MATCHALL "[^\r\n]+" rows "${output}")
    list(LENGTH rows count)
    if(NOT status STREQUAL "0" OR NOT count EQUAL 2)
        message(FATAL_ERROR "Expected two heap JSON rows for ${durability} (${status}): ${error}\n${output}")
    endif()

    set(expected_run 0)
    set(warm_only_path_bytes "")
    foreach(row IN LISTS rows)
        math(EXPR expected_run "${expected_run} + 1")
        string(JSON run GET "${row}" run)
        string(JSON mode GET "${row}" durability)
        if(NOT run EQUAL expected_run OR NOT mode STREQUAL durability)
            message(FATAL_ERROR "Wrong run or mode in heap sample: ${row}")
        endif()

        set(previous_total 0)
        foreach(phase IN ITEMS baseline after_load after_checkpoint)
            foreach(field IN ITEMS loaded_chunks open_wal_streams checkpoints live_heap_bytes
                    live_allocations total_allocations live_heap_bytes_per_chunk)
                string(JSON ${field} GET "${row}" ${phase} ${field})
            endforeach()
            if(live_heap_bytes LESS_EQUAL 0 OR live_allocations LESS_EQUAL 0
               OR live_allocations GREATER total_allocations OR total_allocations LESS_EQUAL previous_total)
                message(FATAL_ERROR "Invalid heap counters at ${phase}: ${row}")
            endif()
            set(previous_total "${total_allocations}")

            foreach(field IN ITEMS live_heap_bytes live_allocations total_allocations)
                set(sum 0)
                foreach(tag IN ITEMS other wal_path wal_stream_pool wal_parent_cache)
                    string(JSON value GET "${row}" ${phase} by_tag ${tag} ${field})
                    math(EXPR sum "${sum} + ${value}")
                endforeach()
                if(NOT sum EQUAL ${field})
                    message(FATAL_ERROR "Heap tags do not sum to ${field} at ${phase}: ${row}")
                endif()
            endforeach()
            string(JSON path_bytes GET "${row}" ${phase} by_tag wal_path live_heap_bytes)
            string(JSON pool_allocations GET "${row}" ${phase} by_tag wal_stream_pool live_allocations)
            string(JSON parent_bytes GET "${row}" ${phase} by_tag wal_parent_cache live_heap_bytes)
            if(phase STREQUAL "after_load")
                set(warm_path_bytes "${path_bytes}")
                if(open_wal_streams GREATER 0)
                    if(pool_allocations LESS 3 OR parent_bytes LESS_EQUAL 0)
                        message(FATAL_ERROR "Expected tagged WAL pool and parent allocations: ${row}")
                    endif()
                    # The stream object, map node and LRU node must all go away.
                    math(EXPR closed_pool_limit "${pool_allocations} - 3")
                endif()
            elseif(phase STREQUAL "after_checkpoint")
                if(warm_streams GREATER 0 AND pool_allocations GREATER closed_pool_limit)
                    message(FATAL_ERROR "Closed streams retained tagged WAL pool nodes: ${row}")
                endif()
                # Long roots may leave reusable per-thread scratch at both samples.
                math(EXPR warm_only "${warm_path_bytes} - ${path_bytes}")
                list(APPEND warm_only_path_bytes "${warm_only}")
            endif()

            if(phase STREQUAL "baseline")
                string(JSON per_chunk_type TYPE "${row}" ${phase} live_heap_bytes_per_chunk)
                if(NOT loaded_chunks EQUAL 0 OR NOT open_wal_streams EQUAL 0
                   OR NOT checkpoints EQUAL 0 OR NOT per_chunk_type STREQUAL "NULL")
                    message(FATAL_ERROR "Expected an empty-store heap baseline: ${row}")
                endif()
                set(baseline_bytes "${live_heap_bytes}")
                continue()
            endif()

            if(phase STREQUAL "after_load")
                set(expected_streams "${warm_streams}")
                set(expected_checkpoints 0)
            else()
                set(expected_streams 0)
                set(expected_checkpoints "${cache}")
            endif()
            if(NOT loaded_chunks EQUAL cache OR NOT checkpoints EQUAL expected_checkpoints
               OR NOT open_wal_streams EQUAL expected_streams OR live_heap_bytes LESS_EQUAL baseline_bytes)
                message(FATAL_ERROR "Unexpected resident chunks, checkpoints or streams at ${phase}: ${row}")
            endif()

            # The fixtures use one or eight chunks, so three decimal places suffice.
            math(EXPR thousandths "(${live_heap_bytes} - ${baseline_bytes}) * 1000 / ${cache}")
            math(EXPR whole "${thousandths} / 1000")
            math(EXPR remainder "${thousandths} % 1000")
            set(fraction "00${remainder}")
            string(LENGTH "${fraction}" fraction_length)
            math(EXPR fraction_start "${fraction_length} - 3")
            string(SUBSTRING "${fraction}" ${fraction_start} 3 fraction)
            if(NOT live_heap_bytes_per_chunk EQUAL "${whole}.${fraction}")
                message(FATAL_ERROR "Incorrect heap bytes per chunk at ${phase}: ${row}")
            endif()
        endforeach()
    endforeach()
    set(${result} "${warm_only_path_bytes}" PARENT_SCOPE)
endfunction()

check_heap_samples(relaxed 0 8 relaxed_paths)
check_heap_samples(fsync-wal 1 8 retired_paths)
check_heap_samples(fsync-wal 1 1 single_paths)
if(NOT single_paths STREQUAL retired_paths OR NOT single_paths STREQUAL relaxed_paths OR
   NOT single_paths STREQUAL "0;0")
    message(FATAL_ERROR "WAL streams or retired chunks retained paths: single=${single_paths}, retired=${retired_paths}")
endif()

set(failed_heap "${fixture}/failed-heap")
file(MAKE_DIRECTORY "${failed_heap}")
message(NOTICE "local_bench_cli: chunkdb_large_world_heap_bench failed checkpoint cleanup")
execute_process(COMMAND "${CMAKE_COMMAND}" -E env "CHUNKDB_FAILPOINT_CHECKPOINT_BEFORE_IMAGE_REPLACE_ONCE=1"
    "${LARGE_HEAP_BENCH}" --data-dir "${failed_heap}" --cache 1 --repeats 1 --durability fsync-wal --heap-accounting
    RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error TIMEOUT 30)
if(NOT status STREQUAL "1" OR NOT error MATCHES "large_world_bench error: injected checkpoint failure before image replacement"
   OR NOT output STREQUAL "")
    message(FATAL_ERROR "Expected a failed checkpoint and no heap JSON row (${status}): ${error}\n${output}")
endif()
file(GLOB failed_heap_contents "${failed_heap}/*")
if(NOT IS_DIRECTORY "${failed_heap}" OR failed_heap_contents)
    message(FATAL_ERROR "Heap benchmark failed to clean up its owned workspace: ${failed_heap_contents}")
endif()

message(NOTICE "local_bench_cli: chunkdb_large_world_bench rejects --heap-accounting")
execute_process(COMMAND "${LARGE_BENCH}" --heap-accounting
    RESULT_VARIABLE status OUTPUT_QUIET ERROR_VARIABLE error TIMEOUT 5)
if(NOT status STREQUAL "1" OR NOT error MATCHES "--heap-accounting requires chunkdb_large_world_heap_bench")
    message(FATAL_ERROR "Expected the stock benchmark to reject heap accounting (${status}): ${error}")
endif()

message(NOTICE "local_bench_cli: chunkdb_large_world_heap_bench requires --heap-accounting")
execute_process(COMMAND "${LARGE_HEAP_BENCH}"
    RESULT_VARIABLE status OUTPUT_QUIET ERROR_VARIABLE error TIMEOUT 5)
if(NOT status STREQUAL "1" OR NOT error MATCHES "chunkdb_large_world_heap_bench requires --heap-accounting")
    message(FATAL_ERROR "Expected the counting benchmark to require the heap flag (${status}): ${error}")
endif()

message(NOTICE "local_bench_cli: chunkdb_large_world_heap_bench scenario validation")
execute_process(COMMAND "${LARGE_HEAP_BENCH}" --scenario flush --heap-accounting
    RESULT_VARIABLE status OUTPUT_QUIET ERROR_VARIABLE error TIMEOUT 5)
if(NOT status STREQUAL "1" OR NOT error MATCHES "--heap-accounting requires the sparse-writes scenario")
    message(FATAL_ERROR "Expected heap accounting to reject other scenarios (${status}): ${error}")
endif()

message(NOTICE "local_bench_cli: chunkdb_large_world_heap_bench rejects CSV output")
execute_process(COMMAND "${LARGE_HEAP_BENCH}" --output csv --heap-accounting
    RESULT_VARIABLE status OUTPUT_QUIET ERROR_VARIABLE error TIMEOUT 5)
if(NOT status STREQUAL "1" OR NOT error MATCHES "--heap-accounting supplies its own JSON output")
    message(FATAL_ERROR "Expected heap accounting to reject CSV output (${status}): ${error}")
endif()

function(expect_heap_flag_rejected flag)
    # Use a file as the data parent so an ignored flag cannot start the workload.
    message(NOTICE "local_bench_cli: chunkdb_large_world_heap_bench rejects ${flag} with --heap-accounting")
    execute_process(COMMAND "${LARGE_HEAP_BENCH}" "${flag}" ${ARGN} --heap-accounting
        --data-dir "${large}/chunkdb-sync-probe.tmp"
        RESULT_VARIABLE status OUTPUT_VARIABLE output ERROR_VARIABLE error TIMEOUT 5)
    if(NOT status STREQUAL "1" OR NOT error MATCHES "--heap-accounting cannot be combined with ${flag}"
       OR NOT output STREQUAL "")
        message(FATAL_ERROR "Expected heap accounting to reject ${flag} (${status}): ${error}\n${output}")
    endif()
endfunction()

expect_heap_flag_rejected(--trim-warmup)
expect_heap_flag_rejected(--chunks 5000)
expect_heap_flag_rejected(--threads 1)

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
