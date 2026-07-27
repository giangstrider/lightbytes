#pragma once

#include <cstdint>
#include <expected>
#include <string>

#include "lb/error.hpp"

namespace lb::sink {

// Snowflake key-pair authentication (DESIGN §10): the client signs its own
// RS256 JWT locally, so a C++ binary needs no vendor SDK and no JVM — just
// OpenSSL and HTTPS.
//
// The issuer is "<ACCOUNT>.<USER>.SHA256:<base64 sha256 of the DER public
// key>", which is how Snowflake matches the presented token to the public key
// registered on the user.
class SnowflakeJwt {
 public:
  // `private_key_pem` is the PEM text (PKCS#8, optionally encrypted).
  static std::expected<SnowflakeJwt, Error> from_pem(const std::string& private_key_pem,
                                                     std::string account, std::string user,
                                                     const std::string& passphrase = {});
  static std::expected<SnowflakeJwt, Error> from_file(const std::string& path,
                                                      std::string account, std::string user,
                                                      const std::string& passphrase = {});

  SnowflakeJwt(SnowflakeJwt&&) noexcept;
  SnowflakeJwt& operator=(SnowflakeJwt&&) noexcept;
  SnowflakeJwt(const SnowflakeJwt&) = delete;
  SnowflakeJwt& operator=(const SnowflakeJwt&) = delete;
  ~SnowflakeJwt();

  // "SHA256:<base64>" — the fingerprint Snowflake shows in
  // DESCRIBE USER ... rsa_public_key_fp.
  const std::string& public_key_fingerprint() const { return fingerprint_; }
  const std::string& issuer() const { return issuer_; }
  const std::string& subject() const { return subject_; }

  // Signs a token valid for `lifetime_seconds` (Snowflake caps it at 1 hour).
  // `issued_at` is unix seconds; pass an explicit value for reproducible tests.
  std::expected<std::string, Error> sign(std::int64_t issued_at,
                                         std::int64_t lifetime_seconds = 3540) const;

 private:
  SnowflakeJwt() = default;

  void* key_ = nullptr;  // EVP_PKEY*
  std::string fingerprint_;
  std::string issuer_;
  std::string subject_;
};

// base64url without padding, as JWT requires.
std::string base64url_encode(std::string_view data);
std::string base64_encode(std::string_view data);

}  // namespace lb::sink
