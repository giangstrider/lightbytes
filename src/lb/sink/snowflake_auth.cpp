#include "lb/sink/snowflake_auth.hpp"

#include <algorithm>
#include <fstream>
#include <sstream>

namespace lb::sink {
namespace {

std::string uppercase(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(),
                 [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
  return s;
}

}  // namespace

std::expected<SnowflakeJwt, Error> SnowflakeJwt::from_pem(const std::string& private_key_pem,
                                                          std::string account, std::string user,
                                                          const std::string& passphrase) {
  auto signer = RsaSigner::from_pem(private_key_pem, passphrase);
  if (!signer) return std::unexpected(signer.error());

  SnowflakeJwt jwt;
  // The fingerprint is SHA-256 of the DER SubjectPublicKeyInfo, base64'd — what Snowflake
  // stores as rsa_public_key_fp when the key is registered.
  jwt.fingerprint_ = signer->public_key_fingerprint();
  // Snowflake matches on the uppercased account and user.
  const std::string acct = uppercase(std::move(account));
  const std::string usr = uppercase(std::move(user));
  jwt.subject_ = acct + "." + usr;
  jwt.issuer_ = jwt.subject_ + "." + jwt.fingerprint_;
  jwt.signer_ = std::move(*signer);
  return jwt;
}

std::expected<SnowflakeJwt, Error> SnowflakeJwt::from_file(const std::string& path,
                                                           std::string account, std::string user,
                                                           const std::string& passphrase) {
  std::ifstream in(path, std::ios::binary);
  if (!in) {
    return std::unexpected(
        Error{ErrorClass::config, "cannot open private key file: " + path});
  }
  std::ostringstream ss;
  ss << in.rdbuf();
  return from_pem(ss.str(), std::move(account), std::move(user), passphrase);
}

std::expected<std::string, Error> SnowflakeJwt::sign(std::int64_t issued_at,
                                                     std::int64_t lifetime_seconds) const {
  if (!signer_) {
    return std::unexpected(Error{ErrorClass::internal, "JWT signer has no key"});
  }
  const std::string header = R"({"alg":"RS256","typ":"JWT"})";
  const std::string claims = "{\"iss\":\"" + issuer_ + "\",\"sub\":\"" + subject_ +
                             "\",\"iat\":" + std::to_string(issued_at) +
                             ",\"exp\":" + std::to_string(issued_at + lifetime_seconds) + "}";
  return signer_->sign_jwt(header, claims);
}

}  // namespace lb::sink
