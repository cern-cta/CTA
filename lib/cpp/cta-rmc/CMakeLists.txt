# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

# Shared support for the RMC daemon and command-line client.
add_library(cta-rmc STATIC
  src/Cdomainname.cpp
  src/Cglobals.cpp
  src/Cnetdb.cpp
  src/marshall.cpp
  src/serror.cpp
  src/socket.cpp
  src/socket_timeout.cpp
  src/strerror_r_wrapper.cpp
  src/spectra_like_libs.cpp)

add_public_headers(cta-rmc)
