# Builds Apache GraphAr C++ (from ${GRAPHAR_SOURCE_DIR}/cpp) as a static,
# position-independent library `graphar_static` that can be linked into the
# extension's shared object.
#
# GraphAr's own CMake project is not used through add_subdirectory(): it
# forces CMAKE_BUILD_TYPE into the cache, appends -Werror to the global
# CMAKE_CXX_FLAGS, enables ASan for Debug builds by default, does not set
# -fPIC for its static library, declares no usage requirements (include
# directories / Arrow) on its targets and always registers install rules.
# The library itself is a plain set of sources, so we compile it directly.

file(GLOB_RECURSE GRAPHAR_CORE_SOURCES CONFIGURE_DEPENDS
    "${GRAPHAR_SOURCE_DIR}/cpp/src/graphar/*.cc")
file(GLOB_RECURSE GRAPHAR_THIRDPARTY_SOURCES CONFIGURE_DEPENDS
    "${GRAPHAR_SOURCE_DIR}/cpp/thirdparty/mini-yaml/yaml/*.cpp")

add_library(graphar_static STATIC ${GRAPHAR_CORE_SOURCES} ${GRAPHAR_THIRDPARTY_SOURCES})
set_target_properties(graphar_static PROPERTIES
    POSITION_INDEPENDENT_CODE ON
    CXX_VISIBILITY_PRESET hidden
    VISIBILITY_INLINES_HIDDEN ON)
target_compile_features(graphar_static PUBLIC cxx_std_17)
target_include_directories(graphar_static SYSTEM PUBLIC
    "${GRAPHAR_SOURCE_DIR}/cpp/src"
    "${GRAPHAR_SOURCE_DIR}/cpp/thirdparty")
if(NOT MSVC)
    # Third-party GraphAr code: keep our build output focused on the extension.
    target_compile_options(graphar_static PRIVATE -w)
endif()

set(GRAPHAR_ARROW_LIBS
    Arrow::arrow_shared
    Parquet::parquet_shared
    ArrowDataset::arrow_dataset_shared
    ArrowAcero::arrow_acero_shared)
if(TARGET ArrowCompute::arrow_compute_shared)
    list(APPEND GRAPHAR_ARROW_LIBS ArrowCompute::arrow_compute_shared)
endif()
target_link_libraries(graphar_static PUBLIC ${GRAPHAR_ARROW_LIBS} ${CMAKE_DL_LIBS})

# GraphAr's WriterOptions layout depends on ARROW_ORC; keep it consistent
# between the library and its users.
if(ARROW_ORC)
    target_compile_definitions(graphar_static PUBLIC ARROW_ORC)
endif()
