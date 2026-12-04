/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "HttpReporter.hpp"

#include "common/exception/Exception.hpp"

#include <curl/curl.h>
#include <memory>

namespace cta::disk {

namespace {

size_t discard(char*, size_t size, size_t count, void*) {
  return size * count;
}

}  // namespace

void HttpReporter::asyncReport() {
  try {
    std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> curl(curl_easy_init(), &curl_easy_cleanup);
    if (!curl) {
      throw exception::Exception("In HttpReporter::asyncReport(): curl_easy_init() failed");
    }
    CURL* h = curl.get();
    curl_easy_setopt(h, CURLOPT_URL, m_url.c_str());
    curl_easy_setopt(h, CURLOPT_POSTFIELDS, "");
    curl_easy_setopt(h, CURLOPT_POSTFIELDSIZE, 0L);
    curl_easy_setopt(h, CURLOPT_NOSIGNAL, 1L);
    curl_easy_setopt(h, CURLOPT_TIMEOUT, 15L);
    curl_easy_setopt(h, CURLOPT_WRITEFUNCTION, discard);
    if (const CURLcode rc = curl_easy_perform(h); rc != CURLE_OK) {
      throw exception::Exception(std::string("In HttpReporter::asyncReport(): POST failed: ") + curl_easy_strerror(rc));
    }
    long status = 0;
    curl_easy_getinfo(h, CURLINFO_RESPONSE_CODE, &status);
    if (status / 100 != 2) {
      throw exception::Exception("In HttpReporter::asyncReport(): POST answered HTTP " + std::to_string(status));
    }
    m_promise.set_value();
  } catch (...) {
    m_promise.set_exception(std::current_exception());
  }
}

}  // namespace cta::disk
