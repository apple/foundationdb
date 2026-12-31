fdb_find_sources(fdbgrpc_SRCS)

add_flow_target(STATIC_LIBRARY NAME fdbgrpc
  SRCS ${fdbgrpc_SRCS})
target_include_directories(fdbgrpc PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_link_libraries(fdbgrpc PRIVATE fdbclient)

if (WITH_GRPC)
  set(control_service_protos protos/control_service.proto)
  generate_grpc_protobuf(fdbgrpc.control_service ${control_service_protos})
  target_link_libraries(fdbgrpc PUBLIC proto_fdbgrpc_control_service)

  # TODO: Look for ways to do basic smoke testing of the build
  generate_grpc_protobuf_client(fdbgrpc.control_service go ${control_service_protos})
endif()

if (USE_UBSAN)
  target_link_options(fdbgrpc PRIVATE "-rdynamic")
endif()
