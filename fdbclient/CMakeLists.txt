fdb_find_sources(FDBCLIENT_SRCS)
list(REMOVE_ITEM FDBCLIENT_SRCS LinkTest.cpp)
list(REMOVE_ITEM FDBCLIENT_SRCS S3Client_cli.cpp)
list(REMOVE_ITEM FDBCLIENT_SRCS fdbclient_test.cpp)
list(APPEND FDBCLIENT_SRCS sha1/SHA1.cpp)

message(STATUS "FDB version is ${FDB_VERSION}")
message(STATUS "FDB package name is ${FDB_PACKAGE_NAME}")

if(NOT VEXILLOGRAPHER_COMMAND)
  message(FATAL_ERROR "VEXILLOGRAPHER_COMMAND is undefined; ensure CompileVexillographer.cmake is included")
endif()

file(MAKE_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}/include/fdbclient/)

set(FDBOPTIONS_GEN_BASE ${CMAKE_CURRENT_BINARY_DIR}/include/fdbclient/FDBOptions.g)
set(FDBOPTIONS_GEN_H    ${FDBOPTIONS_GEN_BASE}.h)
set(FDBOPTIONS_GEN_CPP  ${FDBOPTIONS_GEN_BASE}.cpp)

# Generate the C++ option bindings directly into the final include directory so
# the header and source exist before their consumers compile.
add_custom_command(
  OUTPUT ${FDBOPTIONS_GEN_H} ${FDBOPTIONS_GEN_CPP}
  COMMAND ${VEXILLOGRAPHER_COMMAND}
          ${CMAKE_SOURCE_DIR}/fdbclient/vexillographer/fdb.options
          cpp
          ${FDBOPTIONS_GEN_BASE}
  DEPENDS ${CMAKE_SOURCE_DIR}/fdbclient/vexillographer/fdb.options
          ${VEXILLOGRAPHER_DEPENDS}
  COMMENT "Generate FDBOptions (C++)"
  VERBATIM)

vexillographer_compile(
  TARGET fdboptions_c
  LANG c
  OUT ${CMAKE_CURRENT_BINARY_DIR}/include/fdbclient/fdb_c_options.g.h
  OUTPUT ${CMAKE_CURRENT_BINARY_DIR}/include/fdbclient/fdb_c_options.g.h)

set(FDB_OPTIONS_H ${FDBOPTIONS_GEN_H} CACHE INTERNAL "FDB options header")
set(options_srcs ${FDBOPTIONS_GEN_CPP})

add_custom_target(fdboptions ALL
  DEPENDS ${FDBOPTIONS_GEN_H}
          ${FDBOPTIONS_GEN_CPP}
          fdboptions_c)

# Builds without a C# toolchain fall back to vexillographer.py, so it must
# generate the same output as the C# vexillographer.
if(VEXILLOGRAPHER_USES_CSHARP AND Python3_EXECUTABLE)
  set(vexillographer_parity_langs c cpp)
  foreach(lang python ruby java)
    string(TOUPPER ${lang} lang_upper)
    if(WITH_${lang_upper}_BINDING)
      list(APPEND vexillographer_parity_langs ${lang})
    endif()
  endforeach()
  string(REPLACE ";" "," vexillographer_parity_langs "${vexillographer_parity_langs}")
  add_test(NAME vexillographer_python_parity
    COMMAND ${Python3_EXECUTABLE}
      ${CMAKE_CURRENT_SOURCE_DIR}/vexillographer/test_python_parity.py
      ${CMAKE_CURRENT_SOURCE_DIR}/vexillographer/fdb.options
      ${vexillographer_parity_langs}
      -- ${VEXILLOGRAPHER_COMMAND})
  set_tests_properties(vexillographer_python_parity PROPERTIES LABELS vexillographer TIMEOUT 120)
endif()

################################################################################
# Build information
################################################################################

configure_file(${CMAKE_CURRENT_SOURCE_DIR}/BuildFlags.h.in ${CMAKE_CURRENT_BINARY_DIR}/include/fdbclient/BuildFlags.h)


set(BUILD_AZURE_BACKUP OFF CACHE BOOL "Build Azure backup client")
if(BUILD_AZURE_BACKUP)
  message(FATAL_ERROR
    "BUILD_AZURE_BACKUP selected the retired azure:// backend. Use provider=azure without this flag.")
endif()


if(WITH_AWS_BACKUP)
  add_compile_definitions(WITH_AWS_BACKUP)
  include(awssdk)
endif()

add_flow_target(STATIC_LIBRARY NAME fdbclient SRCS ${FDBCLIENT_SRCS} ADDL_SRCS ${options_srcs})
target_include_directories(fdbclient
  PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}/include"
    "${CMAKE_CURRENT_BINARY_DIR}/include"
  PRIVATE
    "${CMAKE_CURRENT_SOURCE_DIR}")
configure_file(${CMAKE_CURRENT_SOURCE_DIR}/versions.h.cmake ${CMAKE_CURRENT_BINARY_DIR}/include/fdbclient/versions.h)
add_dependencies(fdbclient fdboptions)
target_link_libraries(fdbclient PUBLIC fdbrpc msgpack PRIVATE rapidxml)

add_flow_target(EXECUTABLE NAME s3client SRCS S3Client_cli.cpp)
target_include_directories(s3client PRIVATE
    "${CMAKE_CURRENT_SOURCE_DIR}/include"
    "${CMAKE_SOURCE_DIR}/flow/include"
    "${CMAKE_BINARY_DIR}/flow/include"
    "${CMAKE_SOURCE_DIR}/fdbrpc/include"
    "${CMAKE_BINARY_DIR}/fdbrpc/include"
    "${CMAKE_SOURCE_DIR}/contrib/md5/include"
    "${CMAKE_SOURCE_DIR}/contrib/libb64/include"
)

target_link_libraries(s3client PRIVATE
    fdbclient
    fdbrpc
    flow
    msgpack
    md5
    libb64
    stacktrace
    fmt
    crc32
    eio
    rapidxml
    boost_target
    boost_target_program_options
)

if(UNIX AND NOT APPLE)
    target_link_libraries(s3client PRIVATE folly_memcpy)
endif()

if(${COROUTINE_IMPL} STREQUAL libcoro)
    target_link_libraries(s3client PRIVATE coro)
endif()

add_dependencies(s3client fdboptions)

# Setup the Swift sources in FDBClient.
if(WITH_SWIFT)
  include(FindSwiftLibs)
  add_library(fdbclient_swift STATIC
          notified_support.swift
          )

  target_include_directories(fdbclient_swift PUBLIC
          "${CMAKE_BINARY_DIR}/flow/include"
          "${CMAKE_BINARY_DIR}/flow/"
          "${CMAKE_BINARY_DIR}/fdbclient/include"
          "${CMAKE_SOURCE_DIR}/fdbrpc/include"
          "${CMAKE_BINARY_DIR}/fdbrpc/include"
          "${CMAKE_SOURCE_DIR}/contrib/md5/include"
          "${CMAKE_SOURCE_DIR}/contrib/libb64/include"
          "${CMAKE_SOURCE_DIR}/contrib/sqlite"
          "${Boost_DIR}/../../../include"
          "${msgpack_DIR}/include"
          )

  # Generate the module map for FDBClient.
  include(GenerateModulemap)
  set(FDBCLIENT_BINARY_DIR "${CMAKE_BINARY_DIR}/fdbclient")
  generate_modulemap("${CMAKE_BINARY_DIR}/fdbclient/include" "FDBClient" fdbclient OMIT
                     AsyncFileBlobStore.h RYWIterator.h SnapshotCache.h WriteMap.h)

  # TODO: the TBD validation skip is because of swift_job_run_generic, though it seems weird why we need to do that?
  target_compile_options(fdbclient_swift PRIVATE "$<$<COMPILE_LANGUAGE:Swift>:SHELL:-Xcc -std=c++20 -Xfrontend -validate-tbd-against-ir=none -Xcc -ivfsoverlay${CMAKE_BINARY_DIR}/flow/include/headeroverlay.yaml -Xcc -ivfsoverlay${CMAKE_BINARY_DIR}/fdbclient/include/headeroverlay.yaml>")

  add_dependencies(fdbclient_swift flow_swift fdboptions)
  # This does not work! (see rdar://99107402)
  # target_link_libraries(flow PRIVATE flow_swift)
  add_dependencies(fdbclient fdbclient_swift)

  target_link_options(fdbclient_swift PUBLIC "$<TARGET_OBJECTS:flow_swift>")
  target_link_options(fdbclient PRIVATE "$<TARGET_OBJECTS:flow_swift>")

  target_link_options(fdbclient PRIVATE "$<TARGET_OBJECTS:fdbclient_swift>")
endif()

# Create a separate fdbclient library with sampling enabled. This lets
# fdbserver retain sampling functionality in client code while disabling
# sampling for pure clients.
add_flow_target(STATIC_LIBRARY NAME fdbclient_sampling SRCS ${FDBCLIENT_SRCS} ADDL_SRCS ${options_srcs})
target_include_directories(fdbclient_sampling
  PUBLIC
    "${CMAKE_CURRENT_SOURCE_DIR}/include"
    "${CMAKE_CURRENT_BINARY_DIR}/include"
  PRIVATE
    "${CMAKE_CURRENT_SOURCE_DIR}")
add_dependencies(fdbclient_sampling fdboptions)
target_link_libraries(fdbclient_sampling PUBLIC fdbrpc_sampling msgpack PRIVATE rapidxml)
target_compile_definitions(fdbclient_sampling PRIVATE -DENABLE_SAMPLING)

add_flow_target(LINK_TEST NAME fdbclientlinktest SRCS LinkTest.cpp)
target_link_libraries(fdbclientlinktest PRIVATE "$<LINK_LIBRARY:WHOLE_ARCHIVE,fdbclient>" rapidxml) # re-link rapidxml due to private link interface

add_flow_target(EXECUTABLE NAME fdbclient_test SRCS fdbclient_test.cpp)
register_fdb_unit_tests(fdbclient_test SIMULATION)
target_link_libraries(fdbclient_test PRIVATE "$<LINK_LIBRARY:WHOLE_ARCHIVE,fdbclient>" rapidxml)

if(NOT FOUNDATIONDB_CROSS_COMPILING) # FIXME(swift): make this work when
                                     # x-compiling.
  add_subdirectory(bench EXCLUDE_FROM_ALL)
endif()

if(WITH_AWS_BACKUP)
  target_link_libraries(fdbclient PRIVATE awssdk_target)
  target_link_libraries(fdbclient_sampling PRIVATE awssdk_target)
endif()

if (NOT WIN32 AND NOT OPEN_FOR_IDE)
  enable_testing()
  if(Python3_EXECUTABLE AND NOT FOUNDATIONDB_CROSS_COMPILING)
    add_dependencies(fdbclient_test mkcert)
    add_test(NAME azure_backup_test
      COMMAND ${Python3_EXECUTABLE} ${CMAKE_CURRENT_SOURCE_DIR}/tests/azure_backup_test.py
              $<TARGET_FILE:fdbbackup> $<TARGET_FILE:fdbclient_test>)
    set_tests_properties(azure_backup_test PROPERTIES ENVIRONMENT "${SANITIZER_OPTIONS}" TIMEOUT 300)
  endif()
  add_test(NAME s3client_test COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/tests/s3client_test.sh ${CMAKE_BINARY_DIR})
  add_test(NAME gcs_client_test COMMAND ${CMAKE_COMMAND} -E env USE_MOCK_GCS=true ${CMAKE_CURRENT_SOURCE_DIR}/tests/s3client_test.sh ${CMAKE_BINARY_DIR})
  add_test(NAME bulkload_test COMMAND ${CMAKE_CURRENT_SOURCE_DIR}/tests/bulkload_test.sh ${CMAKE_SOURCE_DIR} ${CMAKE_BINARY_DIR})
  set_tests_properties(s3client_test gcs_client_test bulkload_test
    PROPERTIES ENVIRONMENT "${SANITIZER_OPTIONS}")
endif()
