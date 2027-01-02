# Build independently from the database server. No server headers are required.
cmake_minimum_required(VERSION 3.16)
project(oceanfs LANGUAGES CXX)
find_package(PkgConfig REQUIRED)
pkg_check_modules(FUSE REQUIRED IMPORTED_TARGET fuse3>=3.10)
pkg_check_modules(DB REQUIRED IMPORTED_TARGET libmariadb)
add_executable(oceanfs src/main.cpp src/sql.cpp src/catalog.cpp src/store.cpp src/import.cpp
                       src/mount.cpp src/session.cpp)
target_compile_features(oceanfs PRIVATE cxx_std_17)
target_compile_definitions(oceanfs PRIVATE _FILE_OFFSET_BITS=64 FUSE_USE_VERSION=31)
target_compile_options(oceanfs PRIVATE -Wall -Wextra -Wpedantic)
target_link_libraries(oceanfs PRIVATE PkgConfig::FUSE PkgConfig::DB)
install(TARGETS oceanfs RUNTIME DESTINATION bin)
