
cmake_minimum_required(VERSION 3.20)
project(DistributedKV LANGUAGES CXX)

option(DKV_BUILD_TESTS "Build the standalone C++ test executable" ON)
option(DKV_ENABLE_SANITIZERS "Enable address/undefined sanitizers (GCC/Clang)" OFF)
option(DKV_ENABLE_TSAN "Enable ThreadSanitizer (GCC/Clang)" OFF)
option(DKV_WARNINGS_AS_ERRORS "Treat compiler warnings as errors" ON)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(DKV_ENABLE_SANITIZERS AND DKV_ENABLE_TSAN)
    message(FATAL_ERROR "Enable either ASan/UBSan or TSan, not both")
endif()

if((DKV_ENABLE_SANITIZERS OR DKV_ENABLE_TSAN) AND MSVC)
    message(FATAL_ERROR "Sanitizer options require GCC or Clang")
endif()

function(dkv_apply_warnings target)
    if(MSVC)
        target_compile_options(${target} PRIVATE /W4 /permissive- /EHsc /Zc:__cplusplus)
        if(DKV_WARNINGS_AS_ERRORS)
            target_compile_options(${target} PRIVATE /WX)
        endif()
        target_compile_definitions(${target} PRIVATE _CRT_SECURE_NO_WARNINGS NOMINMAX)
    else()
        target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic -Wconversion -Wshadow)
        if(DKV_WARNINGS_AS_ERRORS)
            target_compile_options(${target} PRIVATE -Werror)
        endif()
    endif()
endfunction()

add_library(dkv_core
    src/Config.cpp
    src/HashPartitioner.cpp
    src/RecordParser.cpp
    src/NodeStorage.cpp
    src/MockTransport.cpp
    src/DistributedLoader.cpp
    src/ProcessWire.cpp
    src/ProcessSupport.cpp
    src/ProcessLauncher.cpp
    src/ProcessVerifier.cpp
    src/NodePeerNetwork.cpp
    src/NodeProcess.cpp
    src/ClusterCoordinator.cpp
)

target_include_directories(dkv_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include)
dkv_apply_warnings(dkv_core)

find_package(Threads REQUIRED)
target_link_libraries(dkv_core PUBLIC Threads::Threads)

if(WIN32)
    target_link_libraries(dkv_core PUBLIC Psapi ws2_32)
endif()

if(DKV_ENABLE_TSAN)
    target_compile_options(dkv_core PUBLIC -fsanitize=thread -fno-omit-frame-pointer -g)
    target_link_options(dkv_core PUBLIC -fsanitize=thread)
elseif(DKV_ENABLE_SANITIZERS)
    target_compile_options(dkv_core PUBLIC -fsanitize=address,undefined -fno-omit-frame-pointer -g)
    target_link_options(dkv_core PUBLIC -fsanitize=address,undefined)
endif()

add_executable(dkv_node src/node_main.cpp)
target_link_libraries(dkv_node PRIVATE dkv_core)
dkv_apply_warnings(dkv_node)

add_executable(dkv_loader src/main.cpp)
target_link_libraries(dkv_loader PRIVATE dkv_core)
dkv_apply_warnings(dkv_loader)

if(DKV_BUILD_TESTS)
    enable_testing()

    add_executable(dkv_tests tests/test_main.cpp)
    target_link_libraries(dkv_tests PRIVATE dkv_core)
    dkv_apply_warnings(dkv_tests)

    add_test(NAME dkv_unit_tests COMMAND dkv_tests)
    set_tests_properties(dkv_unit_tests PROPERTIES TIMEOUT 180)

    if(NOT WIN32)
        add_executable(dkv_process_wire_tests tests/process_wire_tests.cpp)
        target_include_directories(dkv_process_wire_tests PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/src)
        target_link_libraries(dkv_process_wire_tests PRIVATE dkv_core)
        dkv_apply_warnings(dkv_process_wire_tests)
        add_test(NAME dkv_process_wire_tests COMMAND dkv_process_wire_tests)
        set_tests_properties(dkv_process_wire_tests PROPERTIES TIMEOUT 30)
    endif()

    add_test(NAME dkv_process_1_node COMMAND dkv_loader ${CMAKE_CURRENT_SOURCE_DIR}/tests/config/process_1.ini)
    add_test(NAME dkv_process_2_nodes COMMAND dkv_loader ${CMAKE_CURRENT_SOURCE_DIR}/tests/config/process_2.ini)
    add_test(NAME dkv_process_3_nodes COMMAND dkv_loader ${CMAKE_CURRENT_SOURCE_DIR}/tests/config/process_3.ini)
    add_test(NAME dkv_process_4_nodes COMMAND dkv_loader ${CMAKE_CURRENT_SOURCE_DIR}/tests/config/process_4.ini)
    add_test(NAME dkv_process_5_nodes COMMAND dkv_loader ${CMAKE_CURRENT_SOURCE_DIR}/tests/config/process_5.ini)
    add_test(NAME dkv_process_reject_duplicates COMMAND dkv_loader ${CMAKE_CURRENT_SOURCE_DIR}/tests/config/process_reject.ini)
    add_test(NAME dkv_process_missing_input_cleanup COMMAND dkv_loader ${CMAKE_CURRENT_SOURCE_DIR}/tests/config/process_missing_input.ini)
    set_tests_properties(dkv_process_missing_input_cleanup PROPERTIES
        WILL_FAIL TRUE TIMEOUT 30 WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR})
    set_tests_properties(dkv_process_1_node dkv_process_2_nodes dkv_process_3_nodes
        dkv_process_4_nodes dkv_process_5_nodes dkv_process_reject_duplicates
        PROPERTIES TIMEOUT 90 WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR})
endif()
