/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/utils/Regex.hpp"

#include "common/exception/Exception.hpp"

#include <regex.h>

namespace cta::utils {

Regex::Regex(const std::string& re_str) : m_reStr(re_str), m_set(false) {
  if (int rc = ::regcomp(&m_re, m_reStr.c_str(), REG_EXTENDED)) {
    std::string error("Could not compile regular expression: \"");
    error += m_reStr;
    error += "\"";
    if (char re_err[1024]; ::regerror(rc, &m_re, re_err, sizeof(re_err))) {
      error += ": ";
      error += re_err;
    }
    throw cta::exception::Exception(error);
  }
  m_set = true;
}

Regex::Regex(const Regex& o) : Regex(o.m_reStr) {}

Regex::~Regex() {
  if (m_set) {
    ::regfree(&m_re);
  }
}

std::vector<std::string> Regex::exec(const std::string& s) const {
  if (regmatch_t matches[100]; REG_NOMATCH != ::regexec(&m_re, s.c_str(), 100, matches, 0)) {
    std::vector<std::string> ret;
    for (int i = 0; i < 100; i++) {
      if (matches[i].rm_so != -1) {
        ret.push_back(s.substr(matches[i].rm_so, matches[i].rm_eo - matches[i].rm_so));
      } else {
        break;
      }
    }
    return ret;
  }
  return std::vector<std::string>();
}

}  // namespace cta::utils
