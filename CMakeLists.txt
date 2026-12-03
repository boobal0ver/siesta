cmake_minimum_required(VERSION 3.20)
if(POLICY CMP0167)
    cmake_policy(SET CMP0167 NEW)
endif()
project(siesta VERSION 0.1.0 LANGUAGES CXX)

if(NOT CMAKE_SYSTEM_NAME STREQUAL "Linux")
    message(FATAL_ERROR "siesta supports Linux only for now")
endif()

if(PROJECT_IS_TOP_LEVEL)
    set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
    add_compile_options(-Wall -Wextra -Wpedantic)
endif()

# siesta          the library; its own runtime by default (no dependencies)
# siesta::asio    + Boost.Asio, for <siesta/asio/interop.hpp> (if Boost is found)
#
# -DSIESTA_ASIO_BACKEND=ON runs siesta on Boost.Asio instead of its own runtime.

option(SIESTA_ASIO_BACKEND "Run siesta on Boost.Asio instead of its own runtime" OFF)

find_package(Threads REQUIRED)
if(SIESTA_ASIO_BACKEND)
    find_package(Boost 1.80 REQUIRED)
else()
    find_package(Boost 1.80 QUIET)
endif()

add_library(siesta INTERFACE)
add_library(siesta::siesta ALIAS siesta)
target_include_directories(siesta INTERFACE
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<INSTALL_INTERFACE:include>)
target_compile_features(siesta INTERFACE cxx_std_20)
target_link_libraries(siesta INTERFACE Threads::Threads)
if(SIESTA_ASIO_BACKEND)
    target_compile_definitions(siesta INTERFACE SIESTA_ASIO_BACKEND)
    target_link_libraries(siesta INTERFACE Boost::headers)
endif()

# siesta::tls: TLS over siesta::net, with OpenSSL (if found)
find_package(OpenSSL 3 QUIET)
if(OpenSSL_FOUND)
    add_library(siesta_tls INTERFACE)
    add_library(siesta::tls ALIAS siesta_tls)
    set_target_properties(siesta_tls PROPERTIES EXPORT_NAME tls)
    target_link_libraries(siesta_tls INTERFACE siesta OpenSSL::SSL OpenSSL::Crypto)
endif()

if(Boost_FOUND)
    add_library(siesta_asio INTERFACE)
    add_library(siesta::asio ALIAS siesta_asio)
    set_target_properties(siesta_asio PROPERTIES EXPORT_NAME asio)
    target_link_libraries(siesta_asio INTERFACE siesta Boost::headers)
endif()

option(SIESTA_TESTS "Build siesta tests" ${PROJECT_IS_TOP_LEVEL})
option(SIESTA_EXAMPLES "Build siesta examples" ${PROJECT_IS_TOP_LEVEL})
option(SIESTA_BENCHMARKS "Build siesta benchmarks" ${PROJECT_IS_TOP_LEVEL})

if(SIESTA_TESTS)
    enable_testing()
    set(logical_tests core sync result stress runtime blocking net fs os)
    foreach(t ${logical_tests})
        add_executable(siesta_${t}_test tests/${t}.cpp)
        target_link_libraries(siesta_${t}_test PRIVATE siesta)
        add_test(NAME siesta.${t} COMMAND siesta_${t}_test)
    endforeach()
    # result tests again against std::expected (C++23)
    add_executable(siesta_result23_test tests/result.cpp)
    target_link_libraries(siesta_result23_test PRIVATE siesta)
    set_target_properties(siesta_result23_test PROPERTIES CXX_STANDARD 23 CXX_STANDARD_REQUIRED ON)
    add_test(NAME siesta.result23 COMMAND siesta_result23_test)
    add_test(NAME siesta.layering COMMAND ${CMAKE_COMMAND}
        -DROOT=${CMAKE_CURRENT_SOURCE_DIR} -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/layering.cmake)

    if(TARGET siesta_tls)
        add_executable(siesta_tls_test tests/tls.cpp)
        target_link_libraries(siesta_tls_test PRIVATE siesta_tls)
        add_test(NAME siesta.tls COMMAND siesta_tls_test)
        if(Boost_FOUND AND NOT SIESTA_ASIO_BACKEND)
            add_executable(siesta_tls_on_asio_test tests/tls.cpp)
            target_link_libraries(siesta_tls_on_asio_test PRIVATE siesta_tls siesta_asio)
            target_compile_definitions(siesta_tls_on_asio_test PRIVATE SIESTA_ASIO_BACKEND)
            add_test(NAME siesta.tls.on_asio COMMAND siesta_tls_on_asio_test)
        endif()
    endif()

    if(Boost_FOUND)
        # Asio interop: on the Asio backend (shared executors)...
        add_executable(siesta_asio_test tests/asio.cpp)
        target_link_libraries(siesta_asio_test PRIVATE siesta_asio)
        target_compile_definitions(siesta_asio_test PRIVATE SIESTA_ASIO_BACKEND)
        add_test(NAME siesta.asio COMMAND siesta_asio_test)
        if(NOT SIESTA_ASIO_BACKEND)
            # ...and on siesta's own runtime.
            add_executable(siesta_asio_native_test tests/asio_native.cpp)
            target_link_libraries(siesta_asio_native_test PRIVATE siesta_asio)
            add_test(NAME siesta.asio_native COMMAND siesta_asio_native_test)
            # The backend-independent suites once more, on the Asio backend.
            foreach(t ${logical_tests})
                add_executable(siesta_${t}_on_asio_test tests/${t}.cpp)
                target_link_libraries(siesta_${t}_on_asio_test PRIVATE siesta_asio)
                target_compile_definitions(siesta_${t}_on_asio_test PRIVATE SIESTA_ASIO_BACKEND)
                add_test(NAME siesta.${t}.on_asio COMMAND siesta_${t}_on_asio_test)
            endforeach()
        endif()
    endif()
endif()

if(SIESTA_EXAMPLES)
    add_executable(siesta_legacy examples/legacy.cpp)
    target_link_libraries(siesta_legacy PRIVATE siesta)
    add_executable(siesta_integration examples/integration.cpp)
    target_link_libraries(siesta_integration PRIVATE siesta)
endif()

if(SIESTA_BENCHMARKS)
    add_executable(siesta_bench benchmarks/bench.cpp)
    target_link_libraries(siesta_bench PRIVATE siesta)
    if(Boost_FOUND)
        target_link_libraries(siesta_bench PRIVATE Boost::headers)
        target_compile_definitions(siesta_bench PRIVATE SIESTA_BENCH_ASIO_BASELINES)
    endif()
endif()

# --- install: find_package(siesta) ----------------------------------------------
include(GNUInstallDirs)
include(CMakePackageConfigHelpers)
install(DIRECTORY include/ DESTINATION ${CMAKE_INSTALL_INCLUDEDIR})
install(TARGETS siesta EXPORT siesta-targets)
set(siesta_config "include(CMakeFindDependencyMacro)\nfind_dependency(Threads)\n")
if(SIESTA_ASIO_BACKEND)
    string(APPEND siesta_config "find_dependency(Boost 1.80 CONFIG)\n")
endif()
string(APPEND siesta_config "include(\${CMAKE_CURRENT_LIST_DIR}/siesta-targets.cmake)\n")
if(Boost_FOUND)
    # siesta::asio is exported separately: only consumers that use it need Boost.
    install(TARGETS siesta_asio EXPORT siesta-asio-targets)
    install(EXPORT siesta-asio-targets NAMESPACE siesta:: DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/siesta)
    string(APPEND siesta_config
        "find_package(Boost 1.80 CONFIG QUIET)\n"
        "if(Boost_FOUND AND EXISTS \${CMAKE_CURRENT_LIST_DIR}/siesta-asio-targets.cmake)\n"
        "    include(\${CMAKE_CURRENT_LIST_DIR}/siesta-asio-targets.cmake)\n"
        "endif()\n")
endif()
if(TARGET siesta_tls)
    # siesta::tls is exported separately: only consumers that use it need OpenSSL.
    install(TARGETS siesta_tls EXPORT siesta-tls-targets)
    install(EXPORT siesta-tls-targets NAMESPACE siesta:: DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/siesta)
    string(APPEND siesta_config
        "find_package(OpenSSL 3 QUIET)\n"
        "if(OpenSSL_FOUND AND EXISTS \${CMAKE_CURRENT_LIST_DIR}/siesta-tls-targets.cmake)\n"
        "    include(\${CMAKE_CURRENT_LIST_DIR}/siesta-tls-targets.cmake)\n"
        "endif()\n")
endif()
install(EXPORT siesta-targets NAMESPACE siesta:: DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/siesta)
file(WRITE ${CMAKE_CURRENT_BINARY_DIR}/siesta-config.cmake "${siesta_config}")
write_basic_package_version_file(${CMAKE_CURRENT_BINARY_DIR}/siesta-config-version.cmake COMPATIBILITY SameMinorVersion)
install(FILES ${CMAKE_CURRENT_BINARY_DIR}/siesta-config.cmake ${CMAKE_CURRENT_BINARY_DIR}/siesta-config-version.cmake
    DESTINATION ${CMAKE_INSTALL_LIBDIR}/cmake/siesta)

# --- install: pkg-config, one file per target ---------------------------------
# Relocatable: the prefix is found from the .pc file's own place.
file(RELATIVE_PATH siesta_pc_up /x/${CMAKE_INSTALL_LIBDIR}/pkgconfig /x)
function(siesta_pkg_config name description requires cflags libs)
    file(CONFIGURE OUTPUT ${CMAKE_CURRENT_BINARY_DIR}/pkgconfig/${name}.pc @ONLY CONTENT
"prefix=\${pcfiledir}/@siesta_pc_up@
includedir=\${prefix}/@CMAKE_INSTALL_INCLUDEDIR@

Name: ${name}
Description: ${description}
Version: @PROJECT_VERSION@
Requires: ${requires}
Cflags: ${cflags}
Libs: ${libs}
")
    install(FILES ${CMAKE_CURRENT_BINARY_DIR}/pkgconfig/${name}.pc DESTINATION ${CMAKE_INSTALL_LIBDIR}/pkgconfig)
endfunction()

# Boost has no .pc file; name its include directory unless the compiler already searches it.
set(siesta_pc_boost "")
if(Boost_FOUND AND NOT Boost_INCLUDE_DIRS IN_LIST CMAKE_CXX_IMPLICIT_INCLUDE_DIRECTORIES)
    set(siesta_pc_boost " -I${Boost_INCLUDE_DIRS}")
endif()
if(SIESTA_ASIO_BACKEND)
    siesta_pkg_config(siesta "C++20 coroutine framework (on Boost.Asio)" ""
        "-I\${includedir} -DSIESTA_ASIO_BACKEND${siesta_pc_boost}" "-pthread")
else()
    siesta_pkg_config(siesta "C++20 coroutine framework" "" "-I\${includedir}" "-pthread")
endif()
if(TARGET siesta_tls)
    siesta_pkg_config(siesta-tls "TLS for siesta (OpenSSL)" "siesta, openssl >= 3" "" "")
endif()
if(Boost_FOUND)
    siesta_pkg_config(siesta-asio "Boost.Asio interop for siesta" "siesta" "${siesta_pc_boost}" "")
endif()

# --- packaging: install, find_package, FetchContent, pkg-config -------------------
if(SIESTA_TESTS)
    add_test(NAME packaging COMMAND ${CMAKE_COMMAND}
        -DROOT=${CMAKE_CURRENT_SOURCE_DIR} -DWORK=${CMAKE_CURRENT_BINARY_DIR}/packaging
        -DCXX=${CMAKE_CXX_COMPILER}
        -P ${CMAKE_CURRENT_SOURCE_DIR}/tests/packaging/run.cmake)
    set_tests_properties(packaging PROPERTIES TIMEOUT 600)
endif()
