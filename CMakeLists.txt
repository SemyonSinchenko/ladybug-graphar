# Template for building a Ladybug extension out of the LadybugDB/extensions
# repository, in your own repository.
#
# This file supports two modes:
#
# 1. Standalone (this directory is the top-level project, as in a repo
#    created from this template): Ladybug is taken from the `ladybug/`
#    submodule next to this file (override with -DLADYBUG_SOURCE_DIR=...),
#    using `git submodule update --init ladybug` to fetch it.
#
# 2. In-tree (this directory is built as part of a Ladybug checkout, e.g.
#    via BUILD_EXAMPLES=TRUE from the Ladybug root CMakeLists.txt): the
#    already-configured Ladybug build is reused and nothing is added twice.
cmake_minimum_required(VERSION 3.15)

project(ladybug_graphar VERSION 0.1.0 LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED TRUE)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
# Executables that dlopen() extensions (the test harness below, and the
# Ladybug shell / language bindings) must export the Ladybug symbols the
# extension resolves against at load time. This mirrors the setting in
# Ladybug's root CMakeLists.txt.
set(CMAKE_ENABLE_EXPORTS TRUE)

if(CMAKE_CURRENT_SOURCE_DIR STREQUAL CMAKE_SOURCE_DIR)
    set(LADYBUG_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/ladybug"
        CACHE PATH "Path to a LadybugDB/ladybug checkout")
    if(NOT EXISTS "${LADYBUG_SOURCE_DIR}/CMakeLists.txt")
        message(FATAL_ERROR
            "Ladybug sources not found at '${LADYBUG_SOURCE_DIR}'.\n"
            "Run 'git submodule update --init ladybug' in this directory, "
            "or pass -DLADYBUG_SOURCE_DIR=<path-to-a-ladybug-checkout>.")
    endif()
    # Keep the engine build minimal: language bindings are not needed to
    # build or test a loadable extension. The shell is built by default so
    # the extension can be tried interactively against the exact engine
    # version it was compiled for (pass -DLBUG_GRAPHAR_BUILD_SHELL=OFF to skip).
    option(LBUG_GRAPHAR_BUILD_SHELL "Build the Ladybug shell (lbug)" ON)
    set(BUILD_SHELL ${LBUG_GRAPHAR_BUILD_SHELL} CACHE BOOL "" FORCE)
    set(BUILD_SINGLE_FILE_HEADER FALSE CACHE BOOL "" FORCE)
    set(BUILD_TESTS FALSE CACHE BOOL "" FORCE)
    set(BUILD_EXAMPLES FALSE CACHE BOOL "" FORCE)
    set(BUILD_BENCHMARK FALSE CACHE BOOL "" FORCE)
    add_subdirectory("${LADYBUG_SOURCE_DIR}" "${CMAKE_BINARY_DIR}/ladybug")
    # The GraphAr v2 read-write storage (src/graphar_v2_storage.cpp) implements physical
    # operators and catalog hooks with Ladybug internals that are not all LBUG_API. Release
    # builds of Ladybug hide non-API symbols; export everything so the extension can resolve
    # them from the host process (POC shortcut).
    function(lbug_graphar_export_all dir)
        get_property(_targets DIRECTORY "${dir}" PROPERTY BUILDSYSTEM_TARGETS)
        foreach(_t IN LISTS _targets)
            get_target_property(_type ${_t} TYPE)
            if(NOT _type STREQUAL "INTERFACE_LIBRARY" AND NOT _type STREQUAL "UTILITY")
                set_target_properties(${_t} PROPERTIES CXX_VISIBILITY_PRESET default
                    C_VISIBILITY_PRESET default VISIBILITY_INLINES_HIDDEN OFF)
            endif()
        endforeach()
        get_property(_subdirs DIRECTORY "${dir}" PROPERTY SUBDIRECTORIES)
        foreach(_d IN LISTS _subdirs)
            lbug_graphar_export_all("${_d}")
        endforeach()
    endfunction()
    lbug_graphar_export_all("${LADYBUG_SOURCE_DIR}")
    set(LBUG_TEMPLATE_LADYBUG_SOURCE_DIR "${LADYBUG_SOURCE_DIR}")
    set(LBUG_TEMPLATE_LADYBUG_BINARY_DIR "${CMAKE_BINARY_DIR}/ladybug")
else()
    set(LBUG_TEMPLATE_LADYBUG_SOURCE_DIR "${CMAKE_SOURCE_DIR}")
    set(LBUG_TEMPLATE_LADYBUG_BINARY_DIR "${CMAKE_BINARY_DIR}")
endif()

# ---------------------------------------------------------------------------
# Apache Arrow (system packages, e.g. libarrow-dev/libparquet-dev/
# libarrow-dataset-dev/libarrow-acero-dev on Ubuntu) and Apache GraphAr C++
# (built from the incubator-graphar submodule).
# ---------------------------------------------------------------------------
find_package(Arrow REQUIRED)
find_package(Parquet REQUIRED)
find_package(ArrowDataset REQUIRED)
find_package(ArrowAcero REQUIRED)
find_package(ArrowCompute QUIET) # split out of libarrow since Arrow 21
message(STATUS "GraphAr extension: using Arrow ${Arrow_VERSION}")

set(GRAPHAR_SOURCE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/incubator-graphar"
    CACHE PATH "Path to an apache/incubator-graphar checkout")
if(NOT EXISTS "${GRAPHAR_SOURCE_DIR}/cpp/src/graphar/graph_info.h")
    message(FATAL_ERROR
        "GraphAr sources not found at '${GRAPHAR_SOURCE_DIR}'.\n"
        "Run 'git submodule update --init incubator-graphar' in this directory, "
        "or pass -DGRAPHAR_SOURCE_DIR=<path-to-an-incubator-graphar-checkout>.")
endif()
# GraphAr is embedded with add_subdirectory(): as a subproject it leaves the
# build type, -Werror, ASan and install rules to the parent project, and its
# `graphar` target carries its usage requirements (headers, C++ standard,
# Arrow). It is built as a static, position-independent library and linked
# into the extension's shared object. CMP0077 lets the plain variables below
# override GraphAr's option() defaults without touching the cache, so an
# in-tree Ladybug build keeps its own BUILD_TESTS/BUILD_EXAMPLES settings.
set(CMAKE_POLICY_DEFAULT_CMP0077 NEW)
set(GRAPHAR_BUILD_STATIC ON)
set(BUILD_TESTS OFF)
set(BUILD_EXAMPLES OFF)
set(BUILD_BENCHMARKS OFF)
add_subdirectory("${GRAPHAR_SOURCE_DIR}/cpp" "${CMAKE_BINARY_DIR}/graphar" EXCLUDE_FROM_ALL)
unset(BUILD_TESTS)
unset(BUILD_EXAMPLES)
unset(BUILD_BENCHMARKS)

# GraphAr v2 POC tools (incubator-graphar/cpp/tools): the graphar-v2 CLI and a
# smoke test of the v2 library.
foreach(_tool graphar-v2 graphar_v2_smoke)
    string(REPLACE "-" "_" _src "${_tool}")
    add_executable(${_tool} "${GRAPHAR_SOURCE_DIR}/cpp/tools/${_src}.cc")
    target_link_libraries(${_tool} PRIVATE graphar)
    if(TARGET ArrowCompute::arrow_compute_shared)
        target_link_libraries(${_tool} PRIVATE ArrowCompute::arrow_compute_shared)
    endif()
endforeach()

# ---------------------------------------------------------------------------
# The extension itself: a shared library named libgraphar.lbug_extension,
# loaded at runtime with LOAD EXTENSION '<path>'.
# On Linux/macOS it intentionally does not link liblbug: its Ladybug
# symbols are resolved from the host process that loads it (the same
# convention the official extensions in LadybugDB/extensions follow).
# GraphAr is linked statically and Arrow dynamically; everything except the
# `init`/`name` entry points is hidden so neither can clash with symbols of
# the host process or of other extensions.
# ---------------------------------------------------------------------------
add_library(graphar_extension SHARED
    src/graphar_extension.cpp
    src/graphar_utils.cpp
    src/graphar_node_table.cpp
    src/graphar_rel_table.cpp
    src/graphar_attach.cpp
    src/graphar_export.cpp
    src/graphar_v2_storage.cpp
)
target_include_directories(graphar_extension PRIVATE
    src/include
    "${LBUG_TEMPLATE_LADYBUG_SOURCE_DIR}/src/include"
    "${LBUG_TEMPLATE_LADYBUG_BINARY_DIR}/src/include"
)
# Ladybug headers used by the columnar table bases reach into its vendored
# third-party headers (parquet reader, thrift, ...); reuse the include
# directories Ladybug's own build declares for them.
get_directory_property(LBUG_INCLUDE_DIRS
    DIRECTORY "${LBUG_TEMPLATE_LADYBUG_SOURCE_DIR}" INCLUDE_DIRECTORIES)
target_include_directories(graphar_extension SYSTEM PRIVATE ${LBUG_INCLUDE_DIRS})
target_link_libraries(graphar_extension PRIVATE graphar)
# Arrow compute kernels (Cast, ...) live in libarrow_compute since Arrow 21.
if(TARGET ArrowCompute::arrow_compute_shared)
    target_link_libraries(graphar_extension PRIVATE ArrowCompute::arrow_compute_shared)
endif()
set_target_properties(graphar_extension PROPERTIES
    OUTPUT_NAME graphar
    PREFIX "lib"
    SUFFIX ".lbug_extension"
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON
)
if(APPLE)
    set_target_properties(graphar_extension PROPERTIES
        LINK_FLAGS "-undefined dynamic_lookup -exported_symbols_list ${CMAKE_CURRENT_SOURCE_DIR}/src/graphar_symbols.exp")
elseif(UNIX)
    target_link_options(graphar_extension PRIVATE
        "LINKER:--version-script=${CMAKE_CURRENT_SOURCE_DIR}/src/graphar_symbols.map"
        "LINKER:--exclude-libs,ALL")
endif()
if(WIN32)
    target_link_libraries(graphar_extension PRIVATE lbug)
endif()
if(SINGLE_THREADED)
    target_compile_definitions(graphar_extension PRIVATE __SINGLE_THREADED__)
endif()
if(CMAKE_SIZEOF_VOID_P EQUAL 8)
    target_compile_definitions(graphar_extension PRIVATE __64BIT__)
endif()

# ---------------------------------------------------------------------------
# Tests: `graphar_extension_test` loads the extension into fresh databases,
# exports a native graph to GraphAr, attaches it back and queries it. With a
# downloaded LDBC SNB SF0.1 (see README.md) it also round-trips the full LDBC
# graph and checks the Interactive Short/Complex queries of Ladybug's test
# suite against their expected results. Run with `make test` or `ctest`.
# ---------------------------------------------------------------------------
enable_testing()
add_executable(graphar_extension_test test/graphar_test.cpp)
target_link_libraries(graphar_extension_test PRIVATE lbug_shared)
add_dependencies(graphar_extension_test graphar_extension)
set(GRAPHAR_LDBC_DATA_DIR "${CMAKE_CURRENT_SOURCE_DIR}/data/ldbc-sf01"
    CACHE PATH "LDBC SNB SF0.1 CSV directory (Ladybug dataset layout)")
set(GRAPHAR_TESTING_DATA_DIR "${CMAKE_CURRENT_SOURCE_DIR}/data/graphar-testing"
    CACHE PATH "Checkout of apache/incubator-graphar-testing (ldbc_sample/parquet is used)")
add_test(NAME graphar_extension_test
    COMMAND graphar_extension_test
        --extension $<TARGET_FILE:graphar_extension>
        --work-dir ${CMAKE_BINARY_DIR}/graphar_test_work
        --ldbc-data ${GRAPHAR_LDBC_DATA_DIR}
        --ldbc-queries ${LBUG_TEMPLATE_LADYBUG_SOURCE_DIR}/test/test_files/ldbc/ldbc_interactive
        --graphar-testing ${GRAPHAR_TESTING_DATA_DIR})
set_tests_properties(graphar_extension_test PROPERTIES TIMEOUT 1800)
