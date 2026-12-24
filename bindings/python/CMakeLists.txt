set(SRCS

  fdb/__init__.py
  fdb/directory_impl.py
  fdb/impl.py
  fdb/locality.py
  fdb/subspace_impl.py
  fdb/tuple.py

  fdb/apiversion.py.cmake

  README.rst
  MANIFEST.in

  pyproject.toml
)

# FIXME Windows Python support at fdb/fdb_c.dll.pth
if(APPLE)
  list(APPEND SRCS fdb/libfdb_c.dylib.pth)
else()
  list(APPEND SRCS fdb/libfdb_c.so.pth)
endif()

set(out_files "")
foreach(src ${SRCS})
  get_filename_component(dirname ${src} DIRECTORY)
  get_filename_component(extname ${src} EXT)
  if(NOT EXISTS ${dirname})
    file(MAKE_DIRECTORY ${PROJECT_BINARY_DIR}/bindings/python/${dirname})
  endif()
  set(from_path ${CMAKE_CURRENT_SOURCE_DIR}/${src})
  set(to_path ${CMAKE_CURRENT_BINARY_DIR}/${src})
  add_custom_command(OUTPUT ${PROJECT_BINARY_DIR}/bindings/python/${src}
    COMMAND ${CMAKE_COMMAND} -E copy ${from_path} ${to_path}
    DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/${src}
    WORKING_DIRECTORY ${CMAKE_CURRENT_SOURCE_DIR}
    COMMENT "copy ${src}")
  set(out_files "${out_files};${PROJECT_BINARY_DIR}/bindings/python/${src}")
endforeach()
add_custom_target(python_binding ALL DEPENDS ${out_files})

if(FDB_RELEASE)
  set(FDB_PY_VERSION ${PROJECT_VERSION})
elseif(FDB_RELEASE_CANDIDATE)
  set(FDB_PY_VERSION "${PROJECT_VERSION}rc${FDB_RELEASE_CANDIDATE_VERSION}")
else()
  set(FDB_PY_VERSION "${PROJECT_VERSION}a1")
endif()

file(MAKE_DIRECTORY ${PROJECT_BINARY_DIR}/bindings/python/fdb)
set(options_file ${PROJECT_BINARY_DIR}/bindings/python/fdb/fdboptions.py)
vexillographer_compile(TARGET fdb_python_options LANG python OUT ${options_file}
  OUTPUT ${options_file})

if(NOT DEFINED FDB_API_VERSION_FILE)
  message(FATAL_ERROR "Missing definitions of API versions")
endif()
include(${FDB_API_VERSION_FILE})
set(apiversion_file ${CMAKE_CURRENT_BINARY_DIR}/fdb/apiversion.py)
configure_file(${CMAKE_CURRENT_SOURCE_DIR}/fdb/apiversion.py.cmake ${apiversion_file})

add_dependencies(python_binding fdb_python_options)

set(out_files "${out_files};${options_file};${apiversion_file}")

# Create Python package in tar.gz format
configure_file(${CMAKE_SOURCE_DIR}/LICENSE ${CMAKE_CURRENT_BINARY_DIR}/LICENSE COPYONLY)

add_test(
  NAME              python_pycodestyle
  WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}
  COMMAND sh -c "
    if ! which pycodestyle >/dev/null; then
      exit 66
    fi
    pycodestyle . --config=${CMAKE_CURRENT_SOURCE_DIR}/pycodestyle.cfg
    "
)
set_tests_properties(python_pycodestyle PROPERTIES SKIP_RETURN_CODE 66)

set(setup_file_name foundationdb-${FDB_PY_VERSION}.tar.gz)
set(wheel_file_name foundationdb-${FDB_PY_VERSION}-py3-none-any.whl)
set(package_file       ${CMAKE_BINARY_DIR}/packages/${setup_file_name})
set(wheel_package_file ${CMAKE_BINARY_DIR}/packages/${wheel_file_name})

# Build both source distribution and wheel
# Note: foundationdb is a pure Python package (uses ctypes), so wheel is py3-none-any
set(PYPKG_VENV_DIR "${CMAKE_BINARY_DIR}/pypkg-venv")
set(PYPKG_PY3       ${Python3_EXECUTABLE})
execute_process(
  COMMAND         ${PYPKG_PY3} -m build --version
  RESULT_VARIABLE PY_BUILD_STATUS
  OUTPUT_VARIABLE PY_BUILD_OUTPUT
  ERROR_VARIABLE  PY_BUILD_OUTPUT
)
if(PY_BUILD_STATUS EQUAL 0)
  message(STATUS "Found python ${PY_BUILD_OUTPUT}")
else()
  message(STATUS "Setting up python pkg build virtual environment")
  execute_process(COMMAND ${Python3_EXECUTABLE} -m venv ${PYPKG_VENV_DIR} COMMAND_ERROR_IS_FATAL ANY)
  find_program(
    VENV_Python3_EXECUTABLE
    NAMES python3 python3.exe python.exe
    PATHS ${PYPKG_VENV_DIR}/Scripts ${PYPKG_VENV_DIR}/bin
    REQUIRED NO_DEFAULT_PATH NO_CACHE
    DOC "Checking Python3 executable in virtual environment")
  set(PYPKG_PY3 ${VENV_Python3_EXECUTABLE})
  execute_process(COMMAND "${PYPKG_PY3}" -m pip install build COMMAND_ERROR_IS_FATAL ANY)
endif()
add_custom_command(OUTPUT ${package_file} ${wheel_package_file}
  COMMAND ${PYPKG_PY3} -m build --sdist --wheel
  COMMAND ${CMAKE_COMMAND} -E copy dist/${setup_file_name} ${package_file}
  COMMAND ${CMAKE_COMMAND} -E copy dist/${wheel_file_name} ${wheel_package_file}
  WORKING_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}
  COMMENT "Create Python source distribution and wheel")
add_custom_target(python_package DEPENDS ${package_file} ${wheel_package_file})
add_dependencies(python_package python_binding)
add_dependencies(packages python_package)

if(NOT OPEN_FOR_IDE AND NOT USE_SANITIZER)
  add_fdbclient_test(
    NAME python_unit_tests
    COMMAND python ${CMAKE_CURRENT_SOURCE_DIR}/tests/unit_tests.py
            --cluster-file @CLUSTER_FILE@ --verbose
    DISABLE_LOG_DUMP
  )

  add_python_venv_test(
    NAME python_tuple_tests
    COMMAND python ${CMAKE_CURRENT_SOURCE_DIR}/tests/tuple_tests.py
  )

  add_fdbclient_test(
    NAME python_native_cdc_tests
    COMMAND python ${CMAKE_CURRENT_SOURCE_DIR}/tests/native_cdc_tests.py
            --cluster-file @CLUSTER_FILE@ --verbose
  )
  set_property(TEST python_native_cdc_tests APPEND PROPERTY ENVIRONMENT
    "FDB_KNOB_enable_native_cdc=true")

  add_fdbclient_test(
    NAME python_native_cdc_legacy_api_tests
    COMMAND python ${CMAKE_CURRENT_SOURCE_DIR}/tests/native_cdc_tests.py
            --cluster-file @CLUSTER_FILE@ --api-version 740 --verbose
  )

  # FIXME Windows support
  set(PYPKG_TEST_DIR "${CMAKE_BINARY_DIR}/pypkg-test-venv")
  set(PYPKG_TEST_PY3 "${PYPKG_TEST_DIR}/bin/python3")
  add_test(
    NAME python_package_test
    COMMAND sh -c "
      set -e
      if ! [ -f '${package_file}' ]; then
        exit 66
      fi
      ${Python3_EXECUTABLE} -m venv ${PYPKG_TEST_DIR}
      ${PYPKG_TEST_PY3} -m pip install '${package_file}'
      ${PYPKG_TEST_PY3} -c 'import fdb'
      ${PYPKG_TEST_PY3} -m pip install '${wheel_package_file}'
      ${PYPKG_TEST_PY3} -c 'import fdb'
    "
  )
  set_tests_properties(python_package_test PROPERTIES SKIP_RETURN_CODE 66)
endif() # NOT OPEN_FOR_IDE AND NOT USE_SANITIZER
