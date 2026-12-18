/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "taped/file/osm/OsmFileStructure.hpp"

#include "common/exception/Exception.hpp"
#include "taped/file/Exceptions.hpp"
#include "taped/file/osm/OsmXdrStructure.hpp"

#include <cstdlib>
#include <cstring>  // memeset
#include <memory>
#include <new>
#include <rpc/xdr.h>  // xdrmem_create for decode_legato
#include <string>     // std::string to_string

cta::tape::tapeFile::osm::LABEL::LABEL() {
  // Fill the structre with space & 0
  memset(m_tcRawLabel, 0x20, sizeof(m_tcRawLabel));
  memset(m_tcVersion, 0x20, sizeof(m_tcVersion));
  memset(m_tcName, 0x20, sizeof(m_tcName));
  memset(m_tcOwner, 0x20, sizeof(m_tcOwner));
}

void cta::tape::tapeFile::osm::LABEL::decode() {
  xdr::Record record;
  xdr::VolLabel volLabel, *pVolLabel;
  XDR xdr;  // XDR handle

  xdrmem_create(&xdr, rawLabel(), LIMITS::MAXMRECSIZE, XDR_DECODE);
  if (!record.decode(&xdr)) {
    throw cta::exception::Exception(std::string("XDR error getting record"));
  }
  if (record.m_RChunk.m_pChunk == nullptr) {
    throw cta::exception::Exception(std::string("Invalid label format - no record chunk"));
  }

  pVolLabel = reinterpret_cast<xdr::VolLabel*>(record.m_RChunk.m_pChunk->m_data.m_pcDataVal);
  xdr_destroy(&xdr);

  if (pVolLabel == nullptr) {
    throw cta::exception::Exception(std::string("Invalid label format - no label chunk"));
  }
  xdrmem_create(&xdr, reinterpret_cast<char*>(pVolLabel), LIMITS::MMAXCHK, XDR_DECODE);
  volLabel.m_pcVolName = nullptr;  // let XDR fool with this
  if (!volLabel.decode(&xdr)) {
    throw cta::exception::Exception(std::string("XDR error getting vollabel"));
  }

  xdr_destroy(&xdr);  // we're done with this now

  if (volLabel.m_ulMagic != LIMITS::MVOLMAGIC) {
    throw cta::exception::Exception(std::string("magic number " + std::to_string(volLabel.m_ulMagic) + " not valid"));
  }
  if (volLabel.m_pcVolName == nullptr) {
    throw cta::exception::Exception(std::string("Invalid label format - no volume name"));
  }
  if (strnlen(volLabel.m_pcVolName, LIMITS::VOLNAMELEN + 1) > LIMITS::VOLNAMELEN) {
    throw cta::exception::Exception(std::string("label ") + std::string(volLabel.m_pcVolName) + " is too long");
  }
  strncpy(m_tcName, volLabel.m_pcVolName, LIMITS::VOLNAMELEN);
  m_tcName[LIMITS::VOLNAMELEN] = 0;
  m_ulCreateTime = volLabel.m_ulCreateTime;
  m_ulExpireTime = volLabel.m_ulExpireTime;
  m_ulRecSize = volLabel.m_ulRecSize;
  m_ulVolId = volLabel.m_ulVolId;

  memcpy(m_tcOwner, rawLabel() + LIMITS::MAXMRECSIZE, LIMITS::CIDLEN);
  memcpy(m_tcVersion, rawLabel() + LIMITS::MAXMRECSIZE + LIMITS::CIDLEN, LIMITS::LABELVERSIONLEN);
}

void cta::tape::tapeFile::osm::LABEL::encode(uint64_t ulCreateTime,
                                             uint64_t ulExpireTime,
                                             uint64_t ulRecSize,
                                             uint64_t ulVolId,
                                             const std::string& strVolName,
                                             const std::string& strOwner,
                                             const std::string& strVersion) {
  if (strVolName.size() > LIMITS::VOLNAMELEN) {
    throw cta::exception::Exception(std::string("The size of the VolName is greater than LIMITS::VOLNAMELEN"));
  }
  if (strOwner.size() > LIMITS::CIDLEN) {
    throw cta::exception::Exception(std::string("The size of the Owner is greater than LIMITS::CIDLEN"));
  }
  if (strVersion.size() > LIMITS::LABELVERSIONLEN) {
    throw cta::exception::Exception(std::string("The size of the Version is greater than LIMITS::LABELVERSIONLEN"));
  }

  unsigned int uiDataLen = 0;
  xdr::Record record;
  xdr::VolLabel volLabel;
  // XDR frees owned buffers with free(), so use matching allocations.
  std::unique_ptr<char, decltype(&std::free)> pcVolLabel(static_cast<char*>(std::malloc(LIMITS::MMAXCHK)), &std::free);
  if (!pcVolLabel) {
    throw std::bad_alloc();
  }
  XDR xdr;  // xdr handler

  xdrmem_create(&xdr, pcVolLabel.get(), LIMITS::MMAXCHK, XDR_ENCODE);

  volLabel.m_ulMagic = LIMITS::MVOLMAGIC;
  volLabel.m_ulCreateTime = ulCreateTime;
  volLabel.m_ulExpireTime = ulExpireTime;
  volLabel.m_ulRecSize = ulRecSize;  // LIMITS::MAXMRECSIZE
  volLabel.m_ulVolId = ulVolId;
  volLabel.m_pcVolName = strdup(strVolName.c_str());
  if (!volLabel.m_pcVolName) {
    throw std::bad_alloc();
  }

  if (!volLabel.decode(&xdr)) {
    throw cta::exception::Exception(std::string("XDR error encoding vollabel"));
  }

  uiDataLen = xdr_getpos(&xdr);

  xdr_destroy(&xdr);

  record.m_RChunk.m_pChunk = static_cast<xdr::Chunk*>(std::calloc(1, sizeof(xdr::Chunk)));
  if (!record.m_RChunk.m_pChunk) {
    throw std::bad_alloc();
  }
  record.m_RChunk.m_ulChunkLen = 1;
  record.m_RChunk.m_pChunk->m_ulSsid = 0;
  record.m_RChunk.m_pChunk->mc_ulLow = 0;
  record.m_RChunk.m_pChunk->m_data.m_uiDataLen = uiDataLen;
  record.m_RChunk.m_pChunk->m_data.m_pcDataVal = pcVolLabel.release();

  memset(record.m_tcHandler, 0x20, sizeof(record.m_tcHandler));
  record.m_ulVolid = volLabel.m_ulVolId;
  record.m_ulFn = 0;
  record.m_ulRn = 0;
  record.m_ulLen = 0;  // set this to 0 now, it will be corrected later

  xdrmem_create(&xdr, rawLabel(), LIMITS::MAXMRECSIZE, XDR_ENCODE);
  if (!record.decode(&xdr)) {
    throw cta::exception::Exception(std::string("XDR error encoding record"));
  }

  record.m_ulLen = xdr_getpos(&xdr);  // Now re-do this with the correct length

  xdr_setpos(&xdr, 0);
  if (!record.decode(&xdr)) {
    throw cta::exception::Exception(std::string("XDR error encoding record after set pos"));
  }

  xdr_destroy(&xdr);

  strncpy(rawLabel() + LIMITS::MAXMRECSIZE, strOwner.c_str(), LIMITS::CIDLEN + 1);
  strncpy(rawLabel() + LIMITS::MAXMRECSIZE + LIMITS::CIDLEN, strVersion.c_str(), LIMITS::LABELVERSIONLEN + 1);
}
