fdb_find_sources(FDBSERVER_KVSTORE_SRCS)

add_flow_target(STATIC_LIBRARY NAME fdbserver_kvstore SRCS ${FDBSERVER_KVSTORE_SRCS})
add_fdbserver_link_test(fdbserver_kvstorelinktest
  fdbserver_kvstore
  fdbserver_core)
add_fdbserver_unit_test(fdbserver_kvstore_test kvstore
  fdbserver_kvstore
  fdbserver_core)
target_compile_definitions(fdbserver_kvstore_test PRIVATE
  FDBSERVER_UNIT_TEST_NORMAL_IGNORE=\"noSim/RocksDB/RangeClear\")

configure_fdbserver_common_includes(fdbserver_kvstore)
target_include_directories(fdbserver_kvstore
  PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}
    ${CMAKE_SOURCE_DIR}/contrib/sqlite
    ${CMAKE_SOURCE_DIR}/fdbserver/include)
target_link_libraries(fdbserver_kvstore PUBLIC fdbserver_core sqlite PRIVATE fdbserver_checkpoint)

if(WITH_ROCKSDB)
  add_dependencies(fdbserver_kvstore rocksdb)
  if(WITH_LIBURING)
    target_include_directories(fdbserver_kvstore PRIVATE ${ROCKSDB_INCLUDE_DIR} ${uring_INCLUDE_DIR})
    target_link_libraries(fdbserver_kvstore PUBLIC ${ROCKSDB_LIBRARIES} ${uring_LIBRARIES} ${LZ4_LIBRARY})
  else()
    target_include_directories(fdbserver_kvstore PRIVATE ${ROCKSDB_INCLUDE_DIR})
    target_link_libraries(fdbserver_kvstore PUBLIC ${ROCKSDB_LIBRARIES} ${LZ4_LIBRARY})
  endif()
  target_compile_definitions(fdbserver_kvstore PRIVATE WITH_ROCKSDB)
endif()

option(REDWOOD_COMPARE "Include the standalone Redwood comparison in the kvstore test runner" OFF)
if(REDWOOD_COMPARE)
  set_property(SOURCE VersionedBTree.cpp APPEND PROPERTY COMPILE_DEFINITIONS REDWOOD_COMPARE)
  target_sources(fdbserver_kvstore_test PRIVATE
    ${CMAKE_SOURCE_DIR}/redwood-rs/bench/kvstore/RedwoodCompare.cpp)
endif()
