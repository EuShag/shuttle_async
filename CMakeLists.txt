cmake_minimum_required(VERSION 3.21)

project(shuttle_async LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# ==============================================================================
# EXTERNAL DEPENDENCIES
# ==============================================================================
set(MI_BUILD_TESTS OFF CACHE BOOL "" FORCE)
add_subdirectory(external/mimalloc)

# ==============================================================================
# CORE LIBRARY TARGET
# ==============================================================================
add_library(async STATIC src/async.cpp)

add_library(async::async ALIAS async)

target_compile_features(async PUBLIC cxx_std_23)

target_include_directories(async
        PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/include
        ${PROJECT_SOURCE_DIR}/external/concurrentqueue
        PRIVATE
        ${PROJECT_SOURCE_DIR}/external/mimalloc/include
)

target_link_libraries(async PUBLIC mimalloc-static)
