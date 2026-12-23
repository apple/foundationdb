# sets out_var to YES if filename has extension .h or .hpp, NO otherwise
function(is_header out_var filename)
  set(res "NO")
  get_filename_component(ext "${filename}" LAST_EXT)
  if((ext STREQUAL ".h") OR (ext STREQUAL ".hpp"))
    set(res "YES")
  endif()
  set("${out_var}" "${res}" PARENT_SCOPE)
endfunction()

function(remove_prefix out prefix str)
  string(LENGTH "${prefix}" len)
  string(SUBSTRING "${str}" ${len} -1 res)
  set("${out}" "${res}" PARENT_SCOPE)
endfunction()

function(is_prefix out prefix str)
  string(LENGTH "${prefix}" plen)
  string(LENGTH "${str}" slen)
  if(plen GREATER slen)
    set(res NO)
  else()
    string(SUBSTRING "${str}" 0 ${plen} pstr)
    if(pstr STREQUAL prefix)
      set(res YES)
    else()
      set(res NO)
    endif()
  endif()
  set(${out} ${res} PARENT_SCOPE)
endfunction()

function(fdb_find_sources out)
  file(GLOB res
    LIST_DIRECTORIES false
    RELATIVE "${CMAKE_CURRENT_SOURCE_DIR}"
    CONFIGURE_DEPENDS "*.cpp" "*.cc" "*.c" "*.h" "*.hpp")
  file(GLOB_RECURSE res_includes
    LIST_DIRECTORIES false
    RELATIVE "${CMAKE_CURRENT_SOURCE_DIR}/include"
    CONFIGURE_DEPENDS "include/*.cpp" "include/*.cc" "include/*.c" "include/*.h" "include/*.hpp")
  file(GLOB_RECURSE res_workloads
    LIST_DIRECTORIES false
    RELATIVE "${CMAKE_CURRENT_SOURCE_DIR}/workloads"
    CONFIGURE_DEPENDS "workloads/*.cpp" "workloads/*.c" "workloads/*.h" "workloads/*.hpp")

  foreach(f IN LISTS res_includes)
    list(APPEND res "include/${f}")
  endforeach()
  foreach(f IN LISTS res_workloads)
    list(APPEND res "workloads/${f}")
  endforeach()
  set(${out} "${res}" PARENT_SCOPE)
endfunction()

function(package_name_to_path result_var pkg_name)
  set(_pkg_name "${pkg_name}")
  string(REPLACE "." "/" _pkg_name ${_pkg_name})
  set(${result_var} ${_pkg_name} PARENT_SCOPE)
endfunction()

function(package_name_to_proto_target result_var pkg_name)
  set(_pkg_name "${pkg_name}")
  string(REPLACE "." "_" _pkg_name ${_pkg_name})
  set(${result_var} "proto_${_pkg_name}" PARENT_SCOPE)
endfunction()

# Args: package_name proto_file ...
function(generate_grpc_protobuf pkg_name)
  set(proto_files ${ARGN})
  package_name_to_proto_target(target_name ${pkg_name})
  package_name_to_path(out_rel_path ${pkg_name})

  add_library(${target_name} STATIC ${proto_files})
  target_include_directories(${target_name} PUBLIC ${CMAKE_BINARY_DIR}/generated/)
  target_include_directories(${target_name} PUBLIC ${Protobuf_INCLUDE_DIRS} ${gRPC_INCLUDE_DIRS})
  target_link_libraries(${target_name} PUBLIC gRPC::grpc++)

  set(protoc_out_dir "${CMAKE_BINARY_DIR}/generated/${out_rel_path}")
  message(STATUS "Generating protobuf target = ${target_name}, out_path = ${protoc_out_dir}, files = ${ARGN}")

  protobuf_generate(
      TARGET ${target_name}
      PROTOC_OUT_DIR ${protoc_out_dir}
      GENERATE_EXTENSIONS .pb.h .pb.cc
      APPEND_PATH ${out_rel_path}
      PROTOS ${proto_files}
  )

  protobuf_generate(
      TARGET ${target_name}
      LANGUAGE grpc
      PROTOC_OUT_DIR ${protoc_out_dir}
      PLUGIN protoc-gen-grpc=$<TARGET_FILE:gRPC::grpc_cpp_plugin>
      GENERATE_EXTENSIONS .grpc.pb.h .grpc.pb.cc
      APPEND_PATH ${out_rel_path}
      PROTOS ${proto_files}
  )

  get_target_property(_generated_proto_sources ${target_name} SOURCES)
  if(_generated_proto_sources)
    set_source_files_properties(${_generated_proto_sources} PROPERTIES SKIP_LINTING ON)
  endif()
endfunction()

# Args: package_name language proto_file ...
function(generate_grpc_protobuf_client pkg_name lang_name)
  set(proto_files ${ARGN})
  package_name_to_proto_target(target_name ${pkg_name})
  package_name_to_path(out_rel_path ${pkg_name})
  string(TOUPPER ${lang_name} upper_lang_name)
  protobuf_generate(
      TARGET ${target_name}
      LANGUAGE ${lang_name}
      PLUGIN protoc-gen-${lang_name}=${PROTOC_${upper_lang_name}_PLUGIN}
      PLUGIN_OPTIONS paths=source_relative
      GENERATE_EXTENSIONS .pb.${lang_name}
      IMPORT_DIRS protos
      PROTOC_OUT_DIR "${CMAKE_SOURCE_DIR}/${out_rel_path}_${lang_name}"
      PROTOS ${proto_files}
  )
  protobuf_generate(
      TARGET ${target_name}
      LANGUAGE grpc-${lang_name}
      PLUGIN protoc-gen-grpc-${lang_name}=${GRPC_${upper_lang_name}_PLUGIN}
      PLUGIN_OPTIONS paths=source_relative
      GENERATE_EXTENSIONS .grpc.pb.${lang_name}
      IMPORT_DIRS protos
      PROTOC_OUT_DIR "${CMAKE_SOURCE_DIR}/${out_rel_path}_${lang_name}"
      PROTOS ${proto_files}
  )
endfunction()

function(install_go_tool path_variable pkg_name pkg_version)
  get_filename_component(tool_name ${pkg_name} NAME)
  execute_process(
      COMMAND "go" "env" "GOPATH"
      OUTPUT_VARIABLE GOPATH
      COMMAND_ERROR_IS_FATAL ANY
      OUTPUT_STRIP_TRAILING_WHITESPACE
  )
  set(GOBIN ${GOPATH}/bin)
  find_program(${path_variable} ${tool_name}
      PATHS ${GOBIN}
  )
  if (${${path_variable}} STREQUAL ${path_variable}-NOTFOUND)
      message(STATUS "Installing ${tool_name} in ${GOBIN}")
      execute_process(
          COMMAND "go" "install" "${pkg_name}@v${pkg_version}"
          COMMAND_ERROR_IS_FATAL ANY
      )
      set(${path_variable} "${GOBIN}/${tool_name}")
  else()
      message(STATUS "Using ${tool_name} from ${${path_variable}}")
  endif()
  set(${path_variable} ${${path_variable}} PARENT_SCOPE)
endfunction()