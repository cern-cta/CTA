/*
 * SPDX-FileCopyrightText: 2001 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

//! maximum length for a VID
constexpr int CA_MAXVIDLEN = 6;

enum RMCConstant {
  RMC_PRTBUFSZ = 180,
  RMC_REPBUFSZ = 524288,  //!< must be >= max media changer server reply size
  RMC_REQBUFSZ = 256,     //!< must be >= max media changer server request size
  RMC_MAGIC = 0x120D0301,
  RMC_PORT = 5014
};

enum RMCRequestType {
  RMC_GETGEOM = 1,        //!< Get robot geometry
  RMC_FINDCART = 2,       //!< Find cartridge(s)
  RMC_READELEM = 3,       //!< Read element status
  RMC_MOUNT = 4,          //!< Mount request
  RMC_UNMOUNT = 5,        //!< Unmount request
  RMC_EXPORT = 6,         //!< Export tape request
  RMC_IMPORT = 7,         //!< Import tape request
  RMC_GENERICMOUNT = 8,   //!< Generic (SCSI or ACS) mount request
  RMC_GENERICUNMOUNT = 9  //!< Generic (SCSI or ACS) mount request
};

enum SMCReplyType { MSG_ERR = 1, MSG_DATA = 2, RMC_RC = 3 };

/// Error format used by both the client and server.
constexpr const char* RMC02 = "RMC02 - %s error : %s\n";
