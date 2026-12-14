/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include <string>

namespace cta::tape::daemon {

/// Read a fresh snapshot of the flat JSON key file for each encrypted mount.
class EncryptionKeyStore {
public:
  explicit EncryptionKeyStore(const std::string& path);

  const std::string& path() const { return m_path; }

  /// Return the exact catalogue key or throw UserError without exposing key material.
  std::string getKey(const std::string& name) const;

private:
  std::string m_path;
};

}  // namespace cta::tape::daemon
