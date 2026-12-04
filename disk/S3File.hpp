/*
 * SPDX-FileCopyrightText: 2026 CERN
 * SPDX-License-Identifier: GPL-3.0-or-later
 */

#pragma once

#include "disk/DiskFile.hpp"

#include <map>
#include <string>

namespace cta::disk {

/**
 * An object on an S3 service, named `s3://<bucket>/<key>?<options>`.
 *
 * The key is percent-encoded but for `/` (RFC 3986 unreserved characters kept), as it goes on
 * the wire; curl normalises `.` and `..` path segments (it cannot sign with them kept), so keys
 * holding such segments are not supported. The options are the caller's conditions on the
 * transfer, not S3 query parameters:
 *
 *   if_match=<ETag>        reads, and the completion of a write, are conditional on this ETag
 *   storage_class=<class>  the storage class a write lands in
 *   keep_attrs=1           a write carries over the user metadata, content headers and tags of
 *                          the object it replaces (read if_match the same ETag)
 *
 * The service is configured by the environment, so that no configuration file changes:
 *
 *   CTA_S3_ENDPOINT          e.g. http://rgw.example.org:8080 (path-style addressing)
 *   CTA_S3_REGION            the SigV4 region, default us-east-1
 *   CTA_S3_CREDENTIALS_FILE  a file holding `<access key id>:<secret key>`
 *   CTA_S3_CANNED_ACL        an `x-amz-acl` for writes, e.g. bucket-owner-full-control
 *   CTA_S3_PART_SIZE         multipart upload part size in bytes, default 8 MiB
 */
struct S3Url {
  std::string bucket;
  std::string encodedKey;
  std::map<std::string, std::string, std::less<>> options;

  static S3Url parse(const std::string& url);
  //! The option's value, or an empty string.
  std::string option(std::string_view name) const;
  //! The path of the object on the service.
  std::string path() const { return "/" + bucket + "/" + encodedKey; }
};

/**
 * Reads an object in ranged GETs, each conditional on the ETag seen when it was opened (or the
 * one the URL names), so that a read never mixes two versions of the object.
 */
class S3ReadFile : public ReadFile {
public:
  explicit S3ReadFile(const std::string& url);
  size_t size() const override;
  size_t read(void* data, const size_t size) const override;

private:
  S3Url m_object;
  std::string m_etag;
  size_t m_size = 0;
  mutable size_t m_position = 0;
};

/**
 * Writes an object as a multipart upload, which only becomes visible when close() completes it.
 * A writer destroyed without a successful close() aborts the upload: CTA does so when a recall
 * fails its checksum, so a corrupt recall never appears.
 */
class S3WriteFile : public WriteFile {
public:
  explicit S3WriteFile(const std::string& url);
  void write(const void* data, const size_t size) override;
  void close() override;
  ~S3WriteFile() noexcept override;

private:
  void uploadPart();

  S3Url m_object;
  std::string m_uploadId;
  std::string m_buffer;
  std::string m_partsXml;
  size_t m_partSize;
  int m_partNumber = 0;
  bool m_completed = false;
};

}  // namespace cta::disk
