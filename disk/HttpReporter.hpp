/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "DiskReporter.hpp"

#include <string>

namespace cta::disk {

/**
 * Reports to a disk system over HTTP: a POST, with an empty body, to the report URL the disk
 * system gave (`http://` or `https://`), which carries whatever the disk system needs in it.
 * Any 2xx is a success. The request is made in asyncReport() itself.
 */
class HttpReporter : public DiskReporter {
public:
  explicit HttpReporter(const std::string& url) : m_url(url) {}
  void asyncReport() override;

private:
  std::string m_url;
};

}  // namespace cta::disk
