/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#include "disk/S3File.hpp"

#include "common/exception/Exception.hpp"

#include <algorithm>
#include <cstdlib>
#include <cstring>
#include <curl/curl.h>
#include <fstream>
#include <memory>
#include <mutex>
#include <vector>

namespace cta::disk {

namespace {

//------------------------------------------------------------------------------
// Configuration, from the environment (see S3File.hpp)
//------------------------------------------------------------------------------
struct S3Config {
  std::string endpoint;
  std::string sigv4;
  std::string userpwd;
  std::string cannedAcl;
  size_t partSize = 8 * 1024 * 1024;
};

std::string env(const char* name, const std::string& fallback = "") {
  const char* value = std::getenv(name);
  return value && *value ? value : fallback;
}

const S3Config& config() {
  static const S3Config config = [] {
    curl_global_init(CURL_GLOBAL_DEFAULT);
    S3Config c;
    c.endpoint = env("CTA_S3_ENDPOINT");
    if (c.endpoint.empty()) {
      throw exception::Exception("s3:// URLs need CTA_S3_ENDPOINT to be set");
    }
    while (c.endpoint.ends_with('/')) {
      c.endpoint.pop_back();
    }
    c.sigv4 = "aws:amz:" + env("CTA_S3_REGION", "us-east-1") + ":s3";
    const std::string credentialsFile = env("CTA_S3_CREDENTIALS_FILE");
    std::ifstream credentials(credentialsFile);
    if (!credentials || !std::getline(credentials, c.userpwd) || c.userpwd.find(':') == std::string::npos) {
      throw exception::Exception("CTA_S3_CREDENTIALS_FILE (" + credentialsFile
                                 + ") must hold <access key id>:<secret key>");
    }
    c.cannedAcl = env("CTA_S3_CANNED_ACL");
    if (const std::string partSize = env("CTA_S3_PART_SIZE"); !partSize.empty()) {
      c.partSize = std::stoull(partSize);
    }
    return c;
  }();
  return config;
}

//------------------------------------------------------------------------------
// Encoding and the little XML S3 answers in
//------------------------------------------------------------------------------
std::string percentEncode(std::string_view value) {
  static const char* hex = "0123456789ABCDEF";
  std::string out;
  for (unsigned char c : value) {
    if (std::isalnum(c) || c == '-' || c == '.' || c == '_' || c == '~') {
      out += static_cast<char>(c);
    } else {
      out += '%';
      out += hex[c >> 4];
      out += hex[c & 0xF];
    }
  }
  return out;
}

std::string percentDecode(std::string_view value) {
  std::string out;
  for (size_t i = 0; i < value.size(); ++i) {
    if (value[i] == '%' && i + 2 < value.size() && std::isxdigit(value[i + 1]) && std::isxdigit(value[i + 2])) {
      out += static_cast<char>(std::stoi(std::string(value.substr(i + 1, 2)), nullptr, 16));
      i += 2;
    } else {
      out += value[i];
    }
  }
  return out;
}

std::string xmlUnescape(std::string_view value) {
  static const std::pair<std::string_view, char> entities[] = {
    {"&amp;",  '&' },
    {"&lt;",   '<' },
    {"&gt;",   '>' },
    {"&quot;", '"' },
    {"&apos;", '\''}
  };
  std::string out;
  for (size_t i = 0; i < value.size(); ++i) {
    bool replaced = false;
    for (const auto& [entity, c] : entities) {
      if (value.substr(i).starts_with(entity)) {
        out += c;
        i += entity.size() - 1;
        replaced = true;
        break;
      }
    }
    if (!replaced) {
      out += value[i];
    }
  }
  return out;
}

//! The text of every <tag> element in document order.
std::vector<std::string> xmlElements(std::string_view xml, std::string_view tag) {
  std::vector<std::string> found;
  const std::string open = "<" + std::string(tag) + ">";
  const std::string close = "</" + std::string(tag) + ">";
  for (size_t at = xml.find(open); at != std::string_view::npos; at = xml.find(open, at)) {
    at += open.size();
    const size_t end = xml.find(close, at);
    if (end == std::string_view::npos) {
      break;
    }
    found.push_back(xmlUnescape(xml.substr(at, end - at)));
    at = end + close.size();
  }
  return found;
}

std::string xmlEscape(std::string_view value) {
  std::string out;
  for (char c : value) {
    switch (c) {
      case '&':
        out += "&amp;";
        break;
      case '<':
        out += "&lt;";
        break;
      case '>':
        out += "&gt;";
        break;
      case '"':
        out += "&quot;";
        break;
      default:
        out += c;
    }
  }
  return out;
}

//------------------------------------------------------------------------------
// One signed request
//------------------------------------------------------------------------------
struct Response {
  long status = 0;
  std::map<std::string, std::string, std::less<>> headers;  // names lower-cased
  std::string body;
  char* sink = nullptr;  // when set, the body goes here instead, up to sinkSize bytes
  size_t sinkSize = 0;
  size_t received = 0;

  std::string header(std::string_view name) const {
    auto it = headers.find(name);
    return it == headers.end() ? "" : it->second;
  }
};

size_t onBody(char* data, size_t size, size_t count, void* userdata) {
  auto* response = static_cast<Response*>(userdata);
  const size_t length = size * count;
  if (response->sink && response->status / 100 == 2) {
    if (response->received + length > response->sinkSize) {
      return 0;  // more than asked for: abort the transfer
    }
    std::memcpy(response->sink + response->received, data, length);
  } else {
    response->body.append(data, length);
  }
  response->received += length;
  return length;
}

size_t onHeader(char* data, size_t size, size_t count, void* userdata) {
  auto* response = static_cast<Response*>(userdata);
  const size_t length = size * count;
  std::string_view line(data, length);
  if (line.starts_with("HTTP/")) {
    // A new response (after a 100 Continue, say): start over.
    response->headers.clear();
    if (const size_t space = line.find(' '); space != std::string_view::npos) {
      response->status = std::strtol(std::string(line.substr(space + 1, 3)).c_str(), nullptr, 10);
    }
  } else if (const size_t colon = line.find(':'); colon != std::string_view::npos) {
    std::string name(line.substr(0, colon));
    std::transform(name.begin(), name.end(), name.begin(), [](unsigned char c) { return std::tolower(c); });
    std::string_view value = line.substr(colon + 1);
    while (!value.empty() && (value.front() == ' ' || value.front() == '\t')) {
      value.remove_prefix(1);
    }
    while (!value.empty() && (value.back() == '\r' || value.back() == '\n' || value.back() == ' ')) {
      value.remove_suffix(1);
    }
    response->headers[name] = value;
  }
  return length;
}

/**
 * Send one request, signed with SigV4 by curl. A body is sent from memory, so that curl signs its
 * SHA-256 and the service verifies the bytes it received. Every header is set explicitly: curl
 * signs the ones it is given, and RGW refuses an unsigned Content-Type, which curl would add.
 */
Response send(const std::string& method,
              const std::string& pathAndQuery,
              std::vector<std::string> headers,
              const std::string* payload = nullptr,
              char* sink = nullptr,
              size_t sinkSize = 0) {
  const S3Config& c = config();
  std::unique_ptr<CURL, decltype(&curl_easy_cleanup)> curl(curl_easy_init(), &curl_easy_cleanup);
  if (!curl) {
    throw exception::Exception("curl_easy_init() failed");
  }
  Response response;
  response.sink = sink;
  response.sinkSize = sinkSize;

  const std::string url = c.endpoint + pathAndQuery;
  CURL* h = curl.get();
  char errors[CURL_ERROR_SIZE] = "";
  curl_easy_setopt(h, CURLOPT_ERRORBUFFER, errors);
  if (std::getenv("CTA_S3_VERBOSE")) {
    curl_easy_setopt(h, CURLOPT_VERBOSE, 1L);
  }
  curl_easy_setopt(h, CURLOPT_URL, url.c_str());
  curl_easy_setopt(h, CURLOPT_AWS_SIGV4, c.sigv4.c_str());
  curl_easy_setopt(h, CURLOPT_USERPWD, c.userpwd.c_str());
  curl_easy_setopt(h, CURLOPT_NOSIGNAL, 1L);
  curl_easy_setopt(h, CURLOPT_CONNECTTIMEOUT, 30L);
  // A transfer that makes no progress for 30 s fails, and CTA retries the file. That covers a
  // server that answers early (a full pool's 507) without reading the body still being sent.
  curl_easy_setopt(h, CURLOPT_LOW_SPEED_LIMIT, 1L);
  curl_easy_setopt(h, CURLOPT_LOW_SPEED_TIME, 30L);
  curl_easy_setopt(h, CURLOPT_HEADERFUNCTION, onHeader);
  curl_easy_setopt(h, CURLOPT_HEADERDATA, &response);
  curl_easy_setopt(h, CURLOPT_WRITEFUNCTION, onBody);
  curl_easy_setopt(h, CURLOPT_WRITEDATA, &response);

  if (method == "HEAD") {
    curl_easy_setopt(h, CURLOPT_NOBODY, 1L);
  } else if (payload) {
    curl_easy_setopt(h, CURLOPT_POSTFIELDS, payload->data());
    curl_easy_setopt(h, CURLOPT_POSTFIELDSIZE_LARGE, static_cast<curl_off_t>(payload->size()));
    curl_easy_setopt(h, CURLOPT_CUSTOMREQUEST, method.c_str());
    headers.emplace_back("Expect:");
    if (std::none_of(headers.begin(), headers.end(), [](const std::string& header) {
          return header.size() > 13 && strncasecmp(header.c_str(), "content-type:", 13) == 0;
        })) {
      headers.emplace_back("Content-Type: application/octet-stream");
    }
  } else if (method != "GET") {
    curl_easy_setopt(h, CURLOPT_CUSTOMREQUEST, method.c_str());
  }

  curl_slist* list = nullptr;
  for (const auto& header : headers) {
    list = curl_slist_append(list, header.c_str());
  }
  std::unique_ptr<curl_slist, decltype(&curl_slist_free_all)> listGuard(list, &curl_slist_free_all);
  curl_easy_setopt(h, CURLOPT_HTTPHEADER, list);

  if (const CURLcode rc = curl_easy_perform(h); rc != CURLE_OK) {
    throw exception::Exception(method + " " + url + " failed: " + curl_easy_strerror(rc)
                               + (*errors ? std::string(" (") + errors + ")" : ""));
  }
  curl_easy_getinfo(h, CURLINFO_RESPONSE_CODE, &response.status);
  return response;
}

//! Throw unless the response is a 2xx without an <Error> (S3 can hide one in a 200).
void check(const Response& response, const std::string& what) {
  const auto codes = xmlElements(response.body, "Code");
  if (response.status / 100 == 2 && (response.body.find("<Error>") == std::string::npos || codes.empty())) {
    return;
  }
  throw exception::Exception(what + " failed: HTTP " + std::to_string(response.status)
                             + (codes.empty() ? "" : " " + codes.front()));
}

std::string quoted(const std::string& etag) {
  return etag.starts_with('"') ? etag : "\"" + etag + "\"";
}

}  // namespace

//------------------------------------------------------------------------------
// S3Url
//------------------------------------------------------------------------------
S3Url S3Url::parse(const std::string& url) {
  constexpr std::string_view scheme = "s3://";
  if (!url.starts_with(scheme)) {
    throw exception::Exception("not an s3:// URL: " + url);
  }
  std::string_view rest = std::string_view(url).substr(scheme.size());
  std::string_view query;
  if (const size_t q = rest.find('?'); q != std::string_view::npos) {
    query = rest.substr(q + 1);
    rest = rest.substr(0, q);
  }
  S3Url parsed;
  const size_t slash = rest.find('/');
  if (slash == std::string_view::npos || slash == 0 || slash + 1 == rest.size()) {
    throw exception::Exception("an s3:// URL needs a bucket and a key: " + url);
  }
  parsed.bucket = rest.substr(0, slash);
  parsed.encodedKey = rest.substr(slash + 1);
  while (!query.empty()) {
    const size_t amp = query.find('&');
    const std::string_view pair = query.substr(0, amp);
    const size_t eq = pair.find('=');
    parsed.options[percentDecode(pair.substr(0, eq))] =
      eq == std::string_view::npos ? "" : percentDecode(pair.substr(eq + 1));
    query = amp == std::string_view::npos ? std::string_view() : query.substr(amp + 1);
  }
  return parsed;
}

std::string S3Url::option(std::string_view name) const {
  auto it = options.find(name);
  return it == options.end() ? "" : it->second;
}

//------------------------------------------------------------------------------
// S3ReadFile
//------------------------------------------------------------------------------
S3ReadFile::S3ReadFile(const std::string& url) : m_object(S3Url::parse(url)) {
  m_URL = url;
  std::vector<std::string> headers;
  if (const std::string etag = m_object.option("if_match"); !etag.empty()) {
    headers.push_back("If-Match: " + quoted(etag));
  }
  const Response head = send("HEAD", m_object.path(), headers);
  check(head, "In S3ReadFile::S3ReadFile(): HEAD " + url);
  m_etag = head.header("etag");
  m_size = std::stoull(head.header("content-length"));
}

size_t S3ReadFile::size() const {
  return m_size;
}

size_t S3ReadFile::read(void* data, const size_t size) const {
  if (m_position >= m_size || size == 0) {
    return 0;
  }
  const size_t length = std::min(size, m_size - m_position);
  const std::string range =
    "Range: bytes=" + std::to_string(m_position) + "-" + std::to_string(m_position + length - 1);
  const Response get =
    send("GET", m_object.path(), {range, "If-Match: " + m_etag}, nullptr, static_cast<char*>(data), length);
  check(get, "In S3ReadFile::read(): GET " + m_URL + " (" + range + ")");
  if (get.received != length) {
    throw exception::Exception("In S3ReadFile::read(): GET " + m_URL + " returned " + std::to_string(get.received)
                               + " bytes for " + range);
  }
  m_position += length;
  return length;
}

//------------------------------------------------------------------------------
// S3WriteFile
//------------------------------------------------------------------------------
S3WriteFile::S3WriteFile(const std::string& url) : m_object(S3Url::parse(url)), m_partSize(config().partSize) {
  m_URL = url;
  const std::string ifMatch = m_object.option("if_match");
  std::vector<std::string> headers;
  if (const std::string storageClass = m_object.option("storage_class"); !storageClass.empty()) {
    headers.push_back("x-amz-storage-class: " + storageClass);
  }
  if (!config().cannedAcl.empty()) {
    headers.push_back("x-amz-acl: " + config().cannedAcl);
  }

  bool contentType = false;
  if (m_object.option("keep_attrs") == "1") {
    // Carry over what the object being replaced says about itself, read as it is now: the
    // completion is conditional on the same ETag, so these are the attributes it replaces.
    std::vector<std::string> conditional;
    if (!ifMatch.empty()) {
      conditional.push_back("If-Match: " + quoted(ifMatch));
    }
    const Response head = send("HEAD", m_object.path(), conditional);
    check(head, "In S3WriteFile::S3WriteFile(): HEAD " + url);
    static const std::string_view kept[] = {"content-type",        "cache-control",    "content-disposition",
                                            "content-encoding",    "content-language", "expires"};
    for (const auto& [name, value] : head.headers) {
      if (name.starts_with("x-amz-meta-") || std::find(std::begin(kept), std::end(kept), name) != std::end(kept)) {
        headers.push_back(name + ": " + value);
        contentType = contentType || name == "content-type";
      }
    }
    const Response tagging = send("GET", m_object.path() + "?tagging", conditional);
    check(tagging, "In S3WriteFile::S3WriteFile(): GET " + url + " ?tagging");
    const auto keys = xmlElements(tagging.body, "Key");
    const auto values = xmlElements(tagging.body, "Value");
    std::string tags;
    for (size_t i = 0; i < keys.size() && i < values.size(); ++i) {
      tags += (tags.empty() ? "" : "&") + percentEncode(keys[i]) + "=" + percentEncode(values[i]);
    }
    if (!tags.empty()) {
      headers.push_back("x-amz-tagging: " + tags);
    }
  }
  if (!contentType) {
    headers.emplace_back("Content-Type: application/octet-stream");
  }

  const std::string empty;
  const Response created = send("POST", m_object.path() + "?uploads", headers, &empty);
  check(created, "In S3WriteFile::S3WriteFile(): CreateMultipartUpload " + url);
  const auto ids = xmlElements(created.body, "UploadId");
  if (ids.empty()) {
    throw exception::Exception("In S3WriteFile::S3WriteFile(): CreateMultipartUpload " + url + " returned no UploadId");
  }
  m_uploadId = ids.front();
}

void S3WriteFile::write(const void* data, const size_t size) {
  m_buffer.append(static_cast<const char*>(data), size);
  if (m_buffer.size() >= m_partSize) {
    uploadPart();
  }
}

void S3WriteFile::uploadPart() {
  ++m_partNumber;
  const std::string query = "?partNumber=" + std::to_string(m_partNumber) + "&uploadId=" + percentEncode(m_uploadId);
  const Response part = send("PUT", m_object.path() + query, {}, &m_buffer);
  check(part, "In S3WriteFile::uploadPart(): UploadPart " + std::to_string(m_partNumber) + " of " + m_URL);
  m_partsXml += "<Part><PartNumber>" + std::to_string(m_partNumber) + "</PartNumber><ETag>"
                + xmlEscape(part.header("etag")) + "</ETag></Part>";
  m_buffer.clear();
}

void S3WriteFile::close() {
  if (m_completed) {
    return;
  }
  // The last part may be short; an empty object is one empty part.
  if (!m_buffer.empty() || m_partNumber == 0) {
    uploadPart();
  }
  std::vector<std::string> headers {"Content-Type: application/xml"};
  if (const std::string ifMatch = m_object.option("if_match"); !ifMatch.empty()) {
    headers.push_back("If-Match: " + quoted(ifMatch));
  }
  const std::string body = "<CompleteMultipartUpload>" + m_partsXml + "</CompleteMultipartUpload>";
  const Response completed =
    send("POST", m_object.path() + "?uploadId=" + percentEncode(m_uploadId), headers, &body);
  check(completed, "In S3WriteFile::close(): CompleteMultipartUpload " + m_URL);
  m_completed = true;
}

S3WriteFile::~S3WriteFile() noexcept {
  if (m_completed || m_uploadId.empty()) {
    return;
  }
  try {
    send("DELETE", m_object.path() + "?uploadId=" + percentEncode(m_uploadId), {});
  } catch (...) {
    // A lifecycle rule aborting incomplete uploads is the safety net.
  }
}

}  // namespace cta::disk
