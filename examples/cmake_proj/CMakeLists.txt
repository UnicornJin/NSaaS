cmake_minimum_required(VERSION 3.16)
project(nsaas_tu_fixture CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Ten independent translation units: the M2 acceptance edits exactly one of
# them and expects Ninja to rebuild that single object file.
add_library(tu_fixture STATIC
    src/mod_01.cpp
    src/mod_02.cpp
    src/mod_03.cpp
    src/mod_04.cpp
    src/mod_05.cpp
    src/mod_06.cpp
    src/mod_07.cpp
    src/mod_08.cpp
    src/mod_09.cpp
    src/mod_10.cpp
)

add_executable(simrun src/main.cpp)
target_link_libraries(simrun PRIVATE tu_fixture)
