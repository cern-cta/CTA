/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "EncryptionKeyStore.hpp"

#include "common/exception/UserError.hpp"
#include "taped/scsi/Constants.hpp"

#include <format>
#include <fstream>
#include <nlohmann/json.hpp>
#include <set>

namespace cta::tape::daemon {

EncryptionKeyStore::EncryptionKeyStore(const std::string& path) : m_path(path) {
  if (!m_path.is_absolute()) {
    throw exception::UserError(std::format("Tape encryption key file path must be absolute: {}", m_path.string()));
  }
}

std::string EncryptionKeyStore::getKey(const std::string& name) const {
  const std::string context = std::format("Tape encryption key file {}: ", m_path.string());
  std::ifstream file(m_path);
  if (!file) {
    throw exception::UserError(context + "cannot open file for reading");
  }
  std::string input;
  // A raw NUL cannot occur in JSON. Reaching it before EOF would hide the rest of the document.
  std::getline(file, input, '\0');
  if (file.bad() || !file.eof()) {
    throw exception::UserError(context + "cannot read a complete JSON document");
  }

  // Reject escaped NULs throughout the file, including in unselected entries.
  for (auto pos = input.find('\\'); pos != std::string::npos; pos = input.find('\\', pos + 2)) {
    if (input.compare(pos, 6, "\\u0000") == 0) {
      throw exception::UserError(context + "key names and values cannot contain NUL");
    }
  }

  // Check decoded top-level names before the parser overwrites earlier entries.
  std::set<std::string> seenNames;
  const auto checkName = [&](int depth, nlohmann::json::parse_event_t event, const nlohmann::json& parsed) {
    if (depth == 1 && event == nlohmann::json::parse_event_t::key
        && !seenNames.insert(parsed.get_ref<const std::string&>()).second) {
      throw exception::UserError(context + "duplicate encryption key name");
    }
    return true;
  };

  // Suppress parser diagnostics because they can include key material.
  const auto keys = nlohmann::json::parse(input, checkName, false);
  if (!keys.is_object()) {
    throw exception::UserError(context + "expected a JSON object mapping key names to strings");
  }

  const auto value = keys.find(name);
  if (name.empty() || name.find('\0') != std::string::npos || value == keys.end()) {
    throw exception::UserError(std::format("{}missing encryption key '{}'", context, name));
  }
  if (!value->is_string()) {
    throw exception::UserError(std::format("{}expected a string for encryption key '{}'", context, name));
  }
  const auto& key = value->get_ref<const std::string&>();
  if (key.empty() || key.size() > SCSI::encryption::ENC_KEY_LENGTH) {
    throw exception::UserError(
      std::format("{}key '{}' must contain 1 to {} bytes", context, name, SCSI::encryption::ENC_KEY_LENGTH));
  }
  return key;
}

}  // namespace cta::tape::daemon
