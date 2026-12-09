# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

#
# libctarmc
#

set(CTARMC_LIB_SRC_FILES
  src/Cdomainname.cpp
  src/Cglobals.cpp
  src/Cnetdb.cpp
  src/marshall.cpp
  src/serror.cpp
  src/socket.cpp
  src/socket_timeout.cpp
  src/strerror_r_wrapper.cpp
  src/spectra_like_libs.cpp)

add_library(ctarmc ${CTARMC_LIB_SRC_FILES})
add_public_headers(ctarmc)
