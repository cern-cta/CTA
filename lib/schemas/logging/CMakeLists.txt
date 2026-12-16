# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

function(read_logging_schema filename output)
  set(path "${CMAKE_CURRENT_SOURCE_DIR}/${filename}")
  set_property(DIRECTORY APPEND PROPERTY CMAKE_CONFIGURE_DEPENDS "${path}")
  file(READ "${path}" contents)
  set(${output} "${contents}" PARENT_SCOPE)
endfunction()

# Services copy only the installed entry point to /run/cta. Keep all references local to that file.
read_logging_schema(cta-logging.schema.json schema)
read_logging_schema(common.schema.json common)
string(JSON schema SET "${schema}" "$defs" "{}")
string(JSON schema SET "${schema}" "$defs" common "${common}")
string(JSON count LENGTH "${schema}" oneOf)
math(EXPR last "${count} - 1")
foreach(index RANGE ${last})
  string(JSON filename GET "${schema}" oneOf ${index} "$ref")
  read_logging_schema("${filename}" service)
  get_filename_component(name "${filename}" NAME_WE)
  string(JSON reference GET "${service}" allOf 0 "$ref")
  if(NOT reference STREQUAL "common.schema.json")
    message(FATAL_ERROR "Expected the first allOf entry in ${filename} to reference common.schema.json")
  endif()
  string(JSON service SET "${service}" allOf 0 "$ref" "\"#/$defs/common\"")
  string(JSON schema SET "${schema}" "$defs" "${name}" "${service}")
  string(JSON schema SET "${schema}" oneOf ${index} "$ref" "\"#/$defs/${name}\"")
endforeach()

set(bundle "${CMAKE_CURRENT_BINARY_DIR}/cta-logging.schema.json")
file(GENERATE OUTPUT "${bundle}" CONTENT "${schema}\n")
install(FILES "${bundle}" DESTINATION ${CMAKE_INSTALL_DATADIR}/cta)
