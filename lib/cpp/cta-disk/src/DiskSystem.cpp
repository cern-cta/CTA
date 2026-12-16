/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "disk/DiskSystem.hpp"

#include "catalogue/Catalogue.hpp"
#include "common/exception/Exception.hpp"
#include "common/utils/utils.hpp"

#include <XrdCl/XrdClFileSystem.hh>
#include <XrdCl/XrdClURL.hh>
#include <XrdOuc/XrdOucEnv.hh>
#include <algorithm>
#include <format>
#include <map>
#include <memory>
#include <string>
#include <string_view>

namespace cta::disk {

namespace {
constexpr std::string_view eosPrefix = "eos:";
constexpr std::string_view eosSpacePrefix = "eosSpace:";
constexpr std::string_view constantPrefix = "constantFreeSpace:";
}  // namespace

FreeSpaceQueryProtocol DiskSystem::getFreeSpaceQueryProtocol() const {
  const auto& queryURL = diskInstanceSpace.freeSpaceQueryURL;
  if (queryURL.starts_with(eosPrefix)) {
    return FreeSpaceQueryProtocol::Eos;
  }
  if (queryURL.starts_with(eosSpacePrefix)) {
    return FreeSpaceQueryProtocol::EosSpace;
  }
  if (queryURL.starts_with(constantPrefix)) {
    return FreeSpaceQueryProtocol::ConstantFreeSpace;
  }
  return FreeSpaceQueryProtocol::Unsupported;
}

EosSpaceQuery DiskSystem::parseEosSpaceQuery() const {
  const auto& queryURL = diskInstanceSpace.freeSpaceQueryURL;
  EosSpaceQuery eosQuery;
  if (queryURL.starts_with(eosSpacePrefix)) {
    eosQuery = {diskInstanceSpace.diskInstance, queryURL.substr(eosSpacePrefix.size())};
  } else if (queryURL.starts_with(eosPrefix)) {
    const auto arguments = queryURL.substr(eosPrefix.size());
    // Split at the last colon to preserve an optional port.
    const auto separator = arguments.rfind(':');
    if (separator != std::string::npos) {
      eosQuery = {arguments.substr(0, separator), arguments.substr(separator + 1)};
    }
  }
  if (eosQuery.endpoint.empty() || eosQuery.endpoint.ends_with(':') || eosQuery.space.empty()) {
    throw FreeDiskSpaceException(std::format("Invalid EOS free-space query URL: {}", queryURL));
  }
  return eosQuery;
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
// DiskSystemFreeSpaceList::fetchDiskSystemFreeSpace()
//------------------------------------------------------------------------------
void DiskSystemFreeSpaceList::fetchDiskSystemFreeSpace(const std::set<std::string>& diskSystems,
                                                       cta::catalogue::Catalogue& catalogue) {
  // Key = diskSystemName, Value = failureReason
  std::map<std::string, cta::exception::Exception> failedToFetchDiskSystems;
  for (const auto& ds : diskSystems) {
    const auto& diskSystem = m_systemList.at(ds);
    const auto& diskInstanceSpace = diskSystem.diskInstanceSpace;
    try {
      const auto now = static_cast<uint64_t>(std::chrono::system_clock::to_time_t(std::chrono::system_clock::now()));
      if (diskInstanceSpace.lastRefreshTime + diskInstanceSpace.refreshInterval >= now) {
        updateFreeSpaceEntry(ds, diskInstanceSpace.freeSpace, catalogue, false);
        continue;
      }

      const auto freeSpace = fetchFreeSpace(diskSystem);
      updateFreeSpaceEntry(ds, freeSpace, catalogue, true);
    } catch (const cta::disk::FreeDiskSpaceException& ex) {
      // A failed query must not advance the catalogue's last successful refresh time.
      failedToFetchDiskSystems[ds] = ex;
      updateFreeSpaceEntry(ds, 0, catalogue, false);
    }
  }
  if (failedToFetchDiskSystems.size()) {
    cta::disk::DiskSystemFreeSpaceListException ex;
    ex.m_failedDiskSystems = failedToFetchDiskSystems;
    throw ex;
  }
}

uint64_t DiskSystemFreeSpaceList::fetchFreeSpace(const DiskSystem& diskSystem) const {
  const std::string_view queryURL = diskSystem.diskInstanceSpace.freeSpaceQueryURL;
  if (queryURL.starts_with(constantPrefix)) {
    const auto bytes = utils::tryToUint64(queryURL.substr(constantPrefix.size()));
    if (!bytes) {
      throw FreeDiskSpaceException(std::format("Invalid constant free space: {}", queryURL));
    }
    return *bytes;
  }
  return fetchEosFreeDiskSpace(diskSystem.parseEosSpaceQuery());
}

uint64_t DiskSystemFreeSpaceList::fetchEosFreeDiskSpace(const EosSpaceQuery& eosQuery) const {
  const std::string endpoint = std::format("root://{}", eosQuery.endpoint);
  const std::string context = std::format("EOS free-space query for {} space {}", endpoint, eosQuery.space);
  const XrdCl::URL url(endpoint);
  if (!url.IsValid()) {
    throw FreeDiskSpaceException(std::format("Invalid EOS endpoint: {}", endpoint));
  }
  XrdCl::FileSystem fs {url};
  XrdCl::Buffer argument;
  argument.FromString(std::format("/?eos.space={}", eosQuery.space));
  XrdCl::Buffer* response = nullptr;
  constexpr uint16_t queryTimeoutSeconds = 15;

  const auto status = fs.Query(XrdCl::QueryCode::Space, argument, response, queryTimeoutSeconds);
  const std::unique_ptr<XrdCl::Buffer> ownedResponse(response);
  if (!status.IsOK()) {
    throw FreeDiskSpaceException(std::format("{} failed: {}", context, status.ToStr()));
  }
  if (!ownedResponse) {
    throw FreeDiskSpaceException(std::format("{} returned no response", context));
  }

  const auto reply = ownedResponse->ToString();
  // Unlike libraries that make sense, XRootD returns plain text
  // so we have to resort to XrdOucEnv (whatever that means)
  XrdOucEnv fields(reply.c_str());
  const char* space = fields.Get("oss.free");
  if (!space) {
    throw FreeDiskSpaceException(std::format("{} returned no oss.free field", context));
  }
  const auto freeSpace = utils::tryToUint64(space);
  if (!freeSpace) {
    throw FreeDiskSpaceException(std::format("{} returned invalid oss.free: {}", context, space));
  }
  return *freeSpace;
}

}  // namespace cta::disk
