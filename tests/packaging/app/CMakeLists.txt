# Builds main.cpp against siesta, found the way USE says:
#   package  find_package from an install prefix (CMAKE_PREFIX_PATH)
#   fetch    FetchContent of the source tree (ROOT), as a subproject
cmake_minimum_required(VERSION 3.20)
project(consumer LANGUAGES CXX)

if(USE STREQUAL "package")
    find_package(siesta 0.1 REQUIRED)
elseif(USE STREQUAL "fetch")
    include(FetchContent)
    FetchContent_Declare(siesta SOURCE_DIR ${ROOT})
    FetchContent_MakeAvailable(siesta)
    if(TARGET siesta_core_test)
        message(FATAL_ERROR "a subproject build must not add tests")
    endif()
else()
    message(FATAL_ERROR "USE must be package or fetch")
endif()

add_executable(consumer main.cpp)
target_link_libraries(consumer PRIVATE siesta::siesta)
