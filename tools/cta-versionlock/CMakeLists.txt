# SPDX-FileCopyrightText: 2015 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

install(PROGRAMS src/cta_versionlock.py
  DESTINATION ${CMAKE_INSTALL_BINDIR}
  RENAME cta-versionlock)
