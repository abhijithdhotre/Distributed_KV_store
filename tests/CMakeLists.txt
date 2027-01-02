include(FetchContent)
FetchContent_Declare(
  googletest
  GIT_REPOSITORY https://github.com/google/googletest.git
  GIT_TAG        v1.15.2
)
set(gtest_force_shared_crt ON CACHE BOOL "" FORCE)
FetchContent_MakeAvailable(googletest)

add_executable(unit_tests
    unit/test_text_protocol.cpp
    unit/test_binary_protocol.cpp
    unit/test_storage_engine.cpp
    unit/test_persistent_engine.cpp
    unit/test_memtable.cpp
    unit/test_request_handler.cpp
    unit/test_wal.cpp
    unit/test_file_io.cpp
    unit/test_sstable.cpp
    unit/test_compaction.cpp
    unit/test_data_directory.cpp
)
target_include_directories(unit_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(unit_tests PRIVATE kvcore GTest::gtest_main)
add_test(NAME unit_tests COMMAND unit_tests)

add_executable(integration_tests
    integration/test_server.cpp
    integration/test_binary_server.cpp
    integration/test_crash_recovery.cpp
    integration/test_flush_crash.cpp
)
target_include_directories(integration_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(integration_tests PRIVATE kvcore GTest::gtest_main)
add_test(NAME integration_tests COMMAND integration_tests)
