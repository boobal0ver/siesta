# Installs siesta, then builds and runs tests/packaging/app against it in
# every supported way:
#   1. installed, then find_package
#   2. FetchContent of the source tree
#   3. pkg-config, with no CMake at all
#
#   cmake -DROOT=<source> -DWORK=<scratch dir> [-DCXX=<compiler>] -P run.cmake
set(defs "")
set(pc_defines "")
if(NOT CXX)
    set(CXX c++)
endif()
file(REMOVE_RECURSE ${WORK})
set(app ${ROOT}/tests/packaging/app)

function(step)
    execute_process(COMMAND ${ARGN} RESULT_VARIABLE rc OUTPUT_VARIABLE out ERROR_VARIABLE out)
    if(NOT rc EQUAL 0)
        list(JOIN ARGN " " cmd)
        message(FATAL_ERROR "failed: ${cmd}\n${out}")
    endif()
endfunction()

# Configures, builds and runs the consumer.
function(consume name)
    message(STATUS "packaging: ${name}")
    step(${CMAKE_COMMAND} -S ${app} -B ${WORK}/app-${name} -DCMAKE_CXX_COMPILER=${CXX} ${defs} ${ARGN})
    step(${CMAKE_COMMAND} --build ${WORK}/app-${name})
    step(${WORK}/app-${name}/consumer)
endfunction()

# Runs the consumer built with pkg-config only, from an install that moved:
# the .pc files must be relocatable.
function(consume_pkg_config prefix)
    find_program(pkg_config NAMES pkg-config pkgconf REQUIRED)
    file(RENAME ${prefix} ${WORK}/moved)
    file(GLOB pc_dirs ${WORK}/moved/*/pkgconfig)
    message(STATUS "packaging: pkg-config")
    set(ENV{PKG_CONFIG_PATH} "${pc_dirs}")
    execute_process(COMMAND ${pkg_config} --cflags --libs ${ARGN}
        RESULT_VARIABLE rc OUTPUT_VARIABLE flags ERROR_VARIABLE flags OUTPUT_STRIP_TRAILING_WHITESPACE)
    if(NOT rc EQUAL 0)
        message(FATAL_ERROR "pkg-config failed: ${flags}")
    endif()
    separate_arguments(flags UNIX_COMMAND "${flags}")
    step(${CXX} -std=c++20 ${pc_defines} ${app}/main.cpp ${flags} -o ${WORK}/pkg-config-consumer)
    step(${WORK}/pkg-config-consumer)
endfunction()

# 1. installed
step(${CMAKE_COMMAND} -S ${ROOT} -B ${WORK}/build -DCMAKE_CXX_COMPILER=${CXX}
    -DSIESTA_TESTS=OFF -DSIESTA_EXAMPLES=OFF -DSIESTA_BENCHMARKS=OFF)
step(${CMAKE_COMMAND} --build ${WORK}/build)
step(${CMAKE_COMMAND} --install ${WORK}/build --prefix ${WORK}/installed)
consume(installed -DUSE=package -DCMAKE_PREFIX_PATH=${WORK}/installed)

# 2. FetchContent
consume(fetch -DUSE=fetch -DROOT=${ROOT})

# 3. pkg-config
consume_pkg_config(${WORK}/installed siesta)
message(STATUS "packaging: all ways work")
