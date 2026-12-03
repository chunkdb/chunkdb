if(NOT CHECKED)
    message(STATUS "Shared-mutex owner checks are disabled")
    return()
endif()

# CTest bounds the whole probe, including the optional debugger launch.
execute_process(
    COMMAND "${TEST_EXECUTABLE}" --shared-mutex-reentry-child
    RESULT_VARIABLE result ERROR_VARIABLE diagnostic)
# The child exits with 86 only when its SIGABRT handler runs.
if(NOT result STREQUAL "86" OR NOT diagnostic MATCHES
        "shared mutex txn_concurrency_test_mutex: lock_shared called by its exclusive owner")
    message(FATAL_ERROR "Expected a named shared-mutex diagnostic and SIGABRT. Result: ${result}\n${diagnostic}")
endif()

if(GDB_EXECUTABLE)
    # Exercise the same launcher with an abort that bypasses the owner check.
    execute_process(
        COMMAND "${GDB_EXECUTABLE}" --nx --batch --quiet -x "${GDB_COMMANDS}"
            --args "${TEST_EXECUTABLE}" --native-abort-child
        RESULT_VARIABLE result OUTPUT_VARIABLE trace ERROR_VARIABLE trace)
    if(NOT result STREQUAL "1" OR NOT trace MATCHES "#[0-9]+[^\n]*AbortWithoutOwnerCheck[^\n]*txn_concurrency_tests[.]cpp:")
        message(FATAL_ERROR "Expected a source-level caller stack for a native abort. Result: ${result}\n${trace}")
    endif()
endif()
