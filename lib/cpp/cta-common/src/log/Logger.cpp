/*
 * SPDX-FileCopyrightText: 2021 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "common/log/Logger.hpp"

#include "common/exception/Exception.hpp"
#include "common/log/LogLevel.hpp"
#include "common/log/PriorityMaps.hpp"
#include "common/utils/utils.hpp"
#include "cta/version.hpp"

#include <cassert>
#include <iomanip>
#include <iostream>
#include <ranges>
#include <sys/time.h>
#include <variant>

namespace cta::log {

//------------------------------------------------------------------------------
// constructor
//------------------------------------------------------------------------------
Logger::Logger(std::string_view hostName, std::string_view programName, int logMask)
    : m_hostName(hostName),
      m_programName(programName),
      m_logMask(logMask) {}

//------------------------------------------------------------------------------
// destructor
//------------------------------------------------------------------------------
Logger::~Logger() = default;

//-----------------------------------------------------------------------------
// operator()
//-----------------------------------------------------------------------------
void Logger::operator()(int priority,
                        std::string_view msg,
                        const std::vector<Param>& params,
                        const std::source_location location) noexcept {
  std::map<std::string, std::vector<Param>> paramsMap;
  for (auto& param : params) {
    paramsMap[param.getName()].push_back(param);
  }
  logInternal(priority, msg, paramsMap, location);
}

void Logger::operator()(int priority,
                        std::string_view msg,
                        std::vector<Param>&& params,
                        const std::source_location location) noexcept {
  std::map<std::string, std::vector<Param>> paramsMap;
  for (auto& param : params) {
    paramsMap[param.getName()].push_back(std::move(param));
  }
  logInternal(priority, msg, paramsMap, location);
}

//-----------------------------------------------------------------------------
// logInternal()
//-----------------------------------------------------------------------------
void Logger::logInternal(int priority,
                         std::string_view msg,
                         const std::map<std::string, std::vector<Param>>& paramsMap,
                         const std::source_location location) noexcept {
  // Ignore messages whose priority is not of interest
  if (priority > m_logMask) {
    return;
  }

  // Get current time with high precision
  auto timeStamp = std::chrono::system_clock::now();
  const int pid = getpid();

  // Try to find the textual representation of the syslog priority
  std::map<int, std::string>::const_iterator priorityTextPair = m_priorityToText.find(priority);

  // Ignore messages where log priority is not valid
  if (m_priorityToText.end() == priorityTextPair) {
    return;
  }

  const std::string header = createMsgHeader(timeStamp, location);
  const std::string body = createMsgBody(priorityTextPair->second, msg, paramsMap, pid);

  writeMsgToUnderlyingLoggingSystem(header, body);
}

//-----------------------------------------------------------------------------
// cleanString
//-----------------------------------------------------------------------------
std::string Logger::cleanString(std::string_view s, bool replaceUnderscores) {
  // Trim both left and right white-space
  std::string result = utils::trimString(s);

  for (std::string::iterator it = result.begin(); it != result.end(); ++it) {
    // Replace double quote with single quote
    if ('"' == *it) {
      *it = '\'';
    }

    // Replace newline and tab with a space
    if ('\t' == *it || '\n' == *it) {
      *it = ' ';
    }

    // If requested, replace spaces with underscores
    if (replaceUnderscores && ' ' == *it) {
      *it = '_';
    }
  }

  return result;
}

//------------------------------------------------------------------------------
// generatePriorityToTextMap
//------------------------------------------------------------------------------
std::map<int, std::string> Logger::generatePriorityToTextMap() {
  return PriorityMaps::c_priorityToTextMap;
}

//------------------------------------------------------------------------------
// generateConfigTextToPriorityMap
//------------------------------------------------------------------------------
std::map<std::string, int> Logger::generateConfigTextToPriorityMap() {
  return PriorityMaps::c_configTextToPriorityMap;
}

//------------------------------------------------------------------------------
// setLogMask
//------------------------------------------------------------------------------
void Logger::setLogMask(std::string_view logMask) {
  try {
    m_logMask = toLogLevel(logMask);
  } catch (exception::Exception& ex) {
    throw exception::Exception("Failed to set log mask: " + ex.getMessage().str());
  }
}

//------------------------------------------------------------------------------
// setLogFormat
//------------------------------------------------------------------------------
void Logger::setLogFormat(std::string_view logFormat) {
  if (logFormat == "default" || logFormat == "kv") {
    m_logFormat = LogFormat::DEFAULT;
  } else if (logFormat == "json") {
    m_logFormat = LogFormat::JSON;
  } else {
    throw exception::Exception("Log format value \"" + std::string(logFormat) + "\" is invalid.");
  }
}

//------------------------------------------------------------------------------
// setStaticParams
//------------------------------------------------------------------------------
void Logger::setStaticParams(const std::map<std::string, std::string>& staticParams) {
  // Build the static params string
  std::ostringstream os;
  if (!m_staticParamsStr.empty()) {
    throw exception::Exception("Static log params have already been set.");
  }
  switch (m_logFormat) {
    case LogFormat::DEFAULT:
      for (const auto& [headerKey, headerValue] : staticParams) {
        os << headerKey << "=\"" << headerValue << "\" ";
      }
      break;
    case LogFormat::JSON:
      for (const auto& [headerKey, headerValue] : staticParams) {
        os << ",\"" << stringFormattingJSON(headerKey) << "\":\"" << stringFormattingJSON(headerValue) << "\"";
      }
      break;
  }
  m_staticParamsStr = os.str();
}

//-----------------------------------------------------------------------------
// createMsgHeader
//-----------------------------------------------------------------------------
std::string Logger::createMsgHeader(const TimestampT& timeStamp, const std::source_location location) const {
  using namespace std::chrono;
  std::ostringstream os;

  // Get second part
  auto ts_s_fraction = duration_cast<seconds>(timeStamp.time_since_epoch()).count();
  // Get nanoseconds part
  auto ts_ns_fraction = duration_cast<nanoseconds>(timeStamp.time_since_epoch()).count() % 1000000000;

  // Convert to time_t for compatibility with ctime functions
  time_t ts_t = system_clock::to_time_t(timeStamp);

  // Convert to localtime
  struct tm localTime;
  localtime_r(&ts_t, &localTime);

  // In theory this could be done at compile time if this is found to be too slow
  // In that case, the source_location would have to be passed as a template parameter,
  // because function parameters by themselves cannot be constexpr (yet?)
  // However, keep in mind that this would most likely produce a significant increase in binary size
  constexpr auto getFileName = [](std::string_view path) {
    size_t pos = path.find_last_of("/\\");
    return (pos == std::string_view::npos) ? path : path.substr(pos + 1);
  };

  std::string sourceLoc;
  // Source location gives the full absolute path, which produces lot of noise
  // We strip it back to only the file name here which should be enough to identify where it came from
  // We don't include the function name because location.function_name()
  // gives the full function signature including all modifiers which is much too noisy
  sourceLoc += getFileName(location.file_name());
  sourceLoc += ':';
  sourceLoc += std::to_string(location.line());

  switch (m_logFormat) {
    case LogFormat::DEFAULT:
      os << std::put_time(&localTime, "%b %e %T") << '.' << std::setfill('0') << std::setw(9) << ts_ns_fraction << ' '
         << m_hostName << " " << m_programName << ": ";
      break;
    case LogFormat::JSON:
      os << R"("epoch_time":)" << ts_s_fraction << '.' << std::setfill('0') << std::setw(9) << ts_ns_fraction << R"(,)"
         << R"("local_time":")" << std::put_time(&localTime, "%FT%T%z") << R"(",)"
         << R"("cta_version":")" << stringFormattingJSON(CTA_VERSION) << R"(",)"
         << R"("log_schema_version":")" << stringFormattingJSON(LOG_SCHEMA_VERSION) << R"(",)"
         << R"("hostname":")" << stringFormattingJSON(m_hostName) << R"(",)"
         << R"("program":")" << stringFormattingJSON(m_programName) << R"(",)"
         << R"("source_location":")" << stringFormattingJSON(sourceLoc) << R"(",)";
  }
  return os.str();
}

//------------------------------------------------------------------------------
// stringFormattingJSON << operator overload
//------------------------------------------------------------------------------
std::ostream& operator<<(std::ostream& oss, const Logger::stringFormattingJSON& fp) {
  std::ostringstream oss_tmp;
  for (char c : fp.m_value) {
    switch (c) {
      case '\"':
        oss_tmp << R"(\")";
        break;
      case '\\':
        oss_tmp << R"(\\)";
        break;
      case '\b':
        oss_tmp << R"(\b)";
        break;
      case '\f':
        oss_tmp << R"(\f)";
        break;
      case '\n':
        oss_tmp << R"(\n)";
        break;
      case '\r':
        oss_tmp << R"(\r)";
        break;
      case '\t':
        oss_tmp << R"(\t)";
        break;
      default:
        if ('\x00' <= c && c <= '\x1f') {
          oss_tmp << R"(\u)" << std::hex << std::setw(4) << std::setfill('0') << static_cast<unsigned int>(c);
        } else {
          oss_tmp << c;
        }
    }
  }
  oss << oss_tmp.str();
  return oss;
}

//-----------------------------------------------------------------------------
// createMsgBody
//-----------------------------------------------------------------------------
std::string Logger::createMsgBody(std::string_view logLevel,
                                  std::string_view msg,
                                  const std::map<std::string, std::vector<Param>>& paramsMap,
                                  int pid) const {
  std::ostringstream os;

  const int tid = syscall(__NR_gettid);

  // Append the log level, the thread id and the message text
  switch (m_logFormat) {
    case LogFormat::DEFAULT:
      os << R"(LVL=")" << logLevel << R"(" PID=")" << pid << R"(" TID=")" << tid << R"(" MSG=")" << msg << R"(" )";
      break;
    case LogFormat::JSON:
      os << R"("log_level":")" << logLevel << R"(",)"
         << R"("pid":)" << pid << R"(,)"
         << R"("tid":)" << tid << R"(,)"
         << R"("message":")" << stringFormattingJSON(msg) << R"(")";
  }

  // Print static params
  os << m_staticParamsStr;

  // Process parameters
  for (const auto& [key, paramVector] : paramsMap) {
    // This shouldn't happen by definition, as keys are only added together with parameters and
    // parameters are deleted with their respective keys. If this blows up, then the object is
    // most likely being used in a thread-unsafe way and being corrupted.
    assert(!paramVector.empty());

    // since the assert will not work in production code, let's log it to stderr
    if (paramVector.empty()) {
      std::cerr << "Logger::createMsgBody: paramVector is empty (key = '" + key
                     + "'). This is likely a bug. Skipping parameter."
                << std::endl;
      continue;
    }

    auto& param = paramVector.back();

    // Write the name and value to the buffer
    switch (m_logFormat) {
      case LogFormat::DEFAULT: {
        // If parameter name is an empty string, set the value to "Undefined"
        const std::string name_str = param.getName().empty() ? "Undefined" : cleanString(param.getName(), true);
        const std::string value_str = cleanString(param.getValueStr(), false);
        os << name_str << "=\"" << value_str << "\" ";
      } break;
      case LogFormat::JSON:
        os << ","
           << "\"" << stringFormattingJSON(param.getName()) << "\":";
        if (param.getValueVariant().has_value()) {
          std::visit(
            [&os](const auto& arg) {
              using T = std::decay_t<decltype(arg)>;
              if constexpr (std::is_same_v<T, bool>) {
                os << (arg ? "true" : "false");
              } else if constexpr (std::is_same_v<T, std::string>) {
                os << "\"" << stringFormattingJSON(arg) << "\"";
              } else if constexpr (std::is_integral_v<T>) {
                os << arg;
              } else if constexpr (std::is_floating_point_v<T>) {
                os << floatingPointFormatting(arg);
              } else {
                static_assert(always_false<T>::value, "Type not supported");
              }
            },
            param.getValueVariant().value());
        } else {
          os << "null";
        }
        break;
    }
  }

  return os.str();
}

}  // namespace cta::log
