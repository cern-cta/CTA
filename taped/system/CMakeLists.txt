# SPDX-FileCopyrightText: 2003 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

add_library(ctatapedsystem Wrapper.cpp FileWrappers.cpp)
target_link_libraries(ctatapedsystem PRIVATE ctacommon)
set_property(SOURCE Wrapper.cpp
  APPEND PROPERTY COMPILE_OPTIONS -fno-strict-aliasing
)
