/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "EncryptionKeyStore.hpp"

#include "common/exception/UserError.hpp"
#include "taped/scsi/Constants.hpp"

#include <format>
#include <fstream>
#include <json-c/json.h>
#include <limits>
#include <memory>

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
  if (file.bad() || !file.eof() || input.size() >= std::numeric_limits<int>::max()) {
    throw exception::UserError(context + "cannot read a complete JSON document");
  }

  // json-c stores object names as C strings. Reject escaped NULs before they can truncate a key name.
  for (auto pos = input.find('\\'); pos != std::string::npos; pos = input.find('\\', pos + 2)) {
    if (input.compare(pos, 6, "\\u0000") == 0) {
      throw exception::UserError(context + "key names and values cannot contain NUL");
    }
  }

  std::unique_ptr<json_tokener, decltype(&json_tokener_free)> parser(json_tokener_new(), json_tokener_free);
  if (!parser) {
    throw std::bad_alloc();
  }
  json_tokener_set_flags(parser.get(), JSON_TOKENER_STRICT);
  std::unique_ptr<json_object, decltype(&json_object_put)> keys(
    json_tokener_parse_ex(parser.get(), input.c_str(), static_cast<int>(input.size() + 1)),
    json_object_put);
  if (json_tokener_get_error(parser.get()) != json_tokener_success
      || !json_object_is_type(keys.get(), json_type_object)) {
    throw exception::UserError(context + "expected a JSON object mapping key names to strings");
  }

  json_object* value = nullptr;
  if (name.empty() || name.find('\0') != std::string::npos
      || !json_object_object_get_ex(keys.get(), name.c_str(), &value)) {
    throw exception::UserError(std::format("{}missing encryption key '{}'", context, name));
  }
  if (!json_object_is_type(value, json_type_string)) {
    throw exception::UserError(std::format("{}expected a string for encryption key '{}'", context, name));
  }
  const std::string key(json_object_get_string(value), json_object_get_string_len(value));
  if (key.empty() || key.size() > SCSI::encryption::ENC_KEY_LENGTH) {
    throw exception::UserError(
      std::format("{}key '{}' must contain 1 to {} bytes", context, name, SCSI::encryption::ENC_KEY_LENGTH));
  }
  return key;
}

}  // namespace cta::tape::daemon
