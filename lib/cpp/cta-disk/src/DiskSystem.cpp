/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "disk/DiskSystem.hpp"

#include "catalogue/Catalogue.hpp"
#include "common/exception/Exception.hpp"
#include "common/utils/utils.hpp"

#include <XrdCl/XrdClFileSystem.hh>
#include <XrdOuc/XrdOucEnv.hh>
#include <algorithm>
#include <map>
#include <memory>
#include <string>

namespace cta::disk {

FreeSpaceQueryProtocol DiskSystem::getFreeSpaceQueryProtocol() const {
  const auto& queryURL = diskInstanceSpace.freeSpaceQueryURL;
  if (queryURL.starts_with("eos:")) {
    return FreeSpaceQueryProtocol::Eos;
  }
  if (queryURL.starts_with("eosSpace:")) {
    return FreeSpaceQueryProtocol::EosSpace;
  }
  if (queryURL.starts_with("constantFreeSpace:")) {
    return FreeSpaceQueryProtocol::ConstantFreeSpace;
  }
  return FreeSpaceQueryProtocol::Unsupported;
}

//------------------------------------------------------------------------------
// DiskSystemList::at()
//------------------------------------------------------------------------------
const DiskSystem& DiskSystemList::at(const std::string& name) const {
  {
    auto dsi = std::find_if(begin(), end(), [&name](const DiskSystem& ds) { return ds.name == name; });
    if (dsi != end()) {
      return *dsi;
    }
  }
  throw std::out_of_range("In DiskSystemList::at(): name " + name + " not found.");
}

//------------------------------------------------------------------------------
// DiskSystemList::getDSName()
//------------------------------------------------------------------------------
std::string DiskSystemList::getDSName(const std::string& fileURL) const {
  // First if the regexes have not been created yet, do so.
  if (m_pointersAndRegexes.empty() && size()) {
    for (const auto& ds : *this) {
      m_pointersAndRegexes.emplace_back(ds, ds.fileRegexp);
    }
  }
  // Try and find the fileURL
  {
    auto pri = std::find_if(m_pointersAndRegexes.begin(),
                            m_pointersAndRegexes.end(),
                            [&fileURL](const PointerAndRegex& pr) { return !pr.regex.exec(fileURL).empty(); });
    if (pri != m_pointersAndRegexes.end()) {
      // We found a match. Let's move the pointer and regex to the front so next file will be faster (most likely).
      if (pri != m_pointersAndRegexes.begin()) {
        m_pointersAndRegexes.splice(m_pointersAndRegexes.begin(), m_pointersAndRegexes, pri);
      }
      return pri->ds.name;
    }
  }
  throw std::out_of_range("In DiskSystemList::getDSNAme(): not match for fileURL");
}

//------------------------------------------------------------------------------
// DiskSystemList::setExternalFreeDiskSpaceScript()
//------------------------------------------------------------------------------
void DiskSystemList::setExternalFreeDiskSpaceScript(const std::string& path) {
  m_externalFreeDiskSpaceScript = path;
}

//------------------------------------------------------------------------------
// DiskSystemList::getExternalFreeDiskSpaceScript()
//------------------------------------------------------------------------------
std::string DiskSystemList::getExternalFreeDiskSpaceScript() const {
  return m_externalFreeDiskSpaceScript;
}

//------------------------------------------------------------------------------
// DiskSystemFreeSpaceList::updateFreeSpaceEntry()
//------------------------------------------------------------------------------
void DiskSystemFreeSpaceList::updateFreeSpaceEntry(const std::string& diskSystemName,
                                                   uint64_t freeSpace,
                                                   cta::catalogue::Catalogue& catalogue,
                                                   bool updateCatalogue) {
  DiskSystemFreeSpace& entry = operator[](diskSystemName);
  auto& diskSystem = m_systemList.at(diskSystemName);
  auto& diskInstanceSpace = diskSystem.diskInstanceSpace;
  entry.freeSpace = freeSpace;
  entry.fetchTime = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
  entry.targetedFreeSpace = diskSystem.targetedFreeSpace;

  if (updateCatalogue) {
    catalogue.DiskInstanceSpace()->modifyDiskInstanceSpaceFreeSpace(diskInstanceSpace.name,
                                                                    diskInstanceSpace.diskInstance,
                                                                    freeSpace);
  }
}

//------------------------------------------------------------------------------
// DiskSystemFreeSpaceList::fetchFileSystemFreeSpace()
//------------------------------------------------------------------------------
void DiskSystemFreeSpaceList::fetchDiskSystemFreeSpace(const std::set<std::string>& diskSystems,
                                                       cta::catalogue::Catalogue& catalogue) {
  // Note that this preserves the `:` in the first group if a port is included there
  cta::utils::Regex eosQueryArgumentsRegex("^(.*):(.*)$");
  // Key = diskSystemName, Value = failureReason
  std::map<std::string, cta::exception::Exception> failedToFetchDiskSystems;
  for (const auto& ds : diskSystems) {
    uint64_t freeSpace = 0;
    bool updateCatalogue = false;
    auto& diskSystem = m_systemList.at(ds);
    auto& diskInstanceSpace = diskSystem.diskInstanceSpace;
    try {
      {
        const auto currentTime =
          static_cast<uint64_t>(std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()));

        if (diskInstanceSpace.lastRefreshTime + diskInstanceSpace.refreshInterval >= currentTime) {
          // use the value in the catalogue, it is still fresh
          freeSpace = diskSystem.diskInstanceSpace.freeSpace;
          updateFreeSpaceEntry(ds, freeSpace, catalogue, updateCatalogue);
          continue;
        }
      }
      updateCatalogue = true;
      // Despite "freeSpaceQueryURL" suggesting it is a URL, it is in fact not a URL
      // See app/cta-admin-api/src/commands/CtaAdminCmdParser.hpp:628 for the format
      const auto& freeSpaceQueryUrl = diskInstanceSpace.freeSpaceQueryURL;
      const auto queryProtocol = diskSystem.getFreeSpaceQueryProtocol();
      const auto queryArguments = freeSpaceQueryUrl.substr(freeSpaceQueryUrl.find(':') + 1);
      if (queryProtocol == FreeSpaceQueryProtocol::Eos || queryProtocol == FreeSpaceQueryProtocol::EosSpace) {
        try {
          const auto arguments = eosQueryArgumentsRegex.exec(queryProtocol == FreeSpaceQueryProtocol::EosSpace ?
                                                               diskInstanceSpace.diskInstance + ":" + queryArguments :
                                                               queryArguments);
          if (arguments.empty()) {
            throw FreeDiskSpaceException("Invalid EOS free-space query URL: " + freeSpaceQueryUrl);
          }
          freeSpace = fetchEosFreeDiskSpace(arguments.at(1), arguments.at(2));
          updateFreeSpaceEntry(ds, freeSpace, catalogue, updateCatalogue);
          continue;
        } catch (const cta::disk::FreeDiskSpaceException&) {
          // A failed query must not advance the catalogue's last successful refresh time
          updateCatalogue = false;
          throw;
        }
      }
      if (queryProtocol == FreeSpaceQueryProtocol::ConstantFreeSpace) {
        freeSpace = fetchConstantFreeSpace(queryArguments);
        updateFreeSpaceEntry(ds, freeSpace, catalogue, updateCatalogue);
      } else {
        throw cta::disk::FreeDiskSpaceException(
          "In DiskSystemFreeSpaceList::fetchDiskSystemFreeSpace(): could not interpret free space query URL.");
      }
    } catch (const cta::disk::FreeDiskSpaceException& ex) {
      failedToFetchDiskSystems[ds] = ex;
      updateFreeSpaceEntry(ds, freeSpace, catalogue, updateCatalogue);
    }
  }
  if (failedToFetchDiskSystems.size()) {
    cta::disk::DiskSystemFreeSpaceListException ex;
    ex.m_failedDiskSystems = failedToFetchDiskSystems;
    throw ex;
  }
}

//------------------------------------------------------------------------------
// DiskSystemFreeSpaceList::fetchFileSystemFreeSpace()
//------------------------------------------------------------------------------
uint64_t DiskSystemFreeSpaceList::fetchConstantFreeSpace(const std::string& instanceAddress) const {
  return utils::toUint64(instanceAddress);
}

uint64_t DiskSystemFreeSpaceList::fetchEosFreeDiskSpace(const std::string& diskInstanceName,
                                                        const std::string& spaceName) const {
  const std::string endpoint = "root://" + diskInstanceName;
  const std::string context = "EOS free-space query for " + endpoint + " space " + spaceName;
  XrdCl::FileSystem fs {XrdCl::URL(endpoint)};
  XrdCl::Buffer argument;
  argument.FromString("/?eos.space=" + spaceName);
  XrdCl::Buffer* response = nullptr;
  constexpr uint16_t queryTimeoutSeconds = 15;

  const auto status = fs.Query(XrdCl::QueryCode::Space, argument, response, queryTimeoutSeconds);
  const std::unique_ptr<XrdCl::Buffer> ownedResponse(response);
  if (!status.IsOK()) {
    throw FreeDiskSpaceException(context + " failed: " + status.ToStr());
  }
  if (!ownedResponse) {
    throw FreeDiskSpaceException(context + " returned no response");
  }

  const auto reply = ownedResponse->ToString();
  // Unlike libraries that make sense, XRootD returns plain text
  // so we have to resort to XrdOucEnv (whatever that means)
  XrdOucEnv fields(reply.c_str());
  const char* space = fields.Get("oss.free");
  if (!space) {
    throw FreeDiskSpaceException(context + " returned no oss.free field");
  }
  const auto freeSpace = utils::tryToUint64(space);
  if (!freeSpace) {
    throw FreeDiskSpaceException(context + " returned invalid oss.free: " + space);
  }
  return *freeSpace;
}

}  // namespace cta::disk
