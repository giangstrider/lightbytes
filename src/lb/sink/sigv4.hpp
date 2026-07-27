#pragma once

#include <map>
#include <string>
#include <string_view>

namespace lb::sink {

// AWS Signature Version 4 for S3 stage uploads.
//
// A pure-REST Snowflake pipeline cannot PUT to an internal stage (the SQL API
// does not support PUT/GET), so files go to a customer-owned external stage —
// which means signing S3 requests ourselves rather than pulling in the AWS
// SDK. Verified against AWS's published test vectors.
struct SigV4Credentials {
  std::string access_key_id;
  std::string secret_access_key;
  std::string session_token;  // optional (STS)
};

struct SigV4Request {
  std::string method;                          // "PUT"
  std::string canonical_uri;                   // "/bucket/key" — already URI-encoded
  std::string canonical_query;                 // "" or "a=1&b=2", sorted
  std::map<std::string, std::string> headers;  // lowercase names
  std::string payload_sha256_hex;              // hex sha256 of the body
  std::string region;
  std::string service;                         // "s3"
  std::string amz_date;                        // "YYYYMMDDTHHMMSSZ"
};

// Returns the value for the Authorization header.
std::string sigv4_authorization(const SigV4Request& req, const SigV4Credentials& creds);

// Building blocks, exposed so the test suite can check them against the
// published vectors rather than only the final header.
std::string sha256_hex(std::string_view data);
std::string hmac_sha256(std::string_view key, std::string_view data);
std::string to_hex(std::string_view bytes);
std::string canonical_request(const SigV4Request& req);
std::string string_to_sign(const SigV4Request& req, std::string_view canonical);

}  // namespace lb::sink
