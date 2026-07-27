#include "lb/sink/snowflake_auth.hpp"

#include <openssl/bio.h>
#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/sha.h>
#include <openssl/x509.h>

#include <algorithm>
#include <fstream>
#include <sstream>
#include <vector>

namespace lb::sink {

namespace {

std::string openssl_error() {
  const unsigned long code = ERR_get_error();
  if (code == 0) return "unknown OpenSSL error";
  char buf[256];
  ERR_error_string_n(code, buf, sizeof(buf));
  return buf;
}

std::string uppercase(std::string s) {
  std::transform(s.begin(), s.end(), s.begin(),
                 [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
  return s;
}

}  // namespace

std::string base64_encode(std::string_view data) {
  if (data.empty()) return {};
  std::string out((data.size() + 2) / 3 * 4 + 1, '\0');
  const int n = EVP_EncodeBlock(reinterpret_cast<unsigned char*>(out.data()),
                                reinterpret_cast<const unsigned char*>(data.data()),
                                static_cast<int>(data.size()));
  out.resize(n < 0 ? 0 : static_cast<std::size_t>(n));
  return out;
}

std::string base64url_encode(std::string_view data) {
  std::string b64 = base64_encode(data);
  // JWT uses the URL alphabet and drops padding.
  while (!b64.empty() && b64.back() == '=') b64.pop_back();
  for (char& c : b64) {
    if (c == '+') c = '-';
    else if (c == '/') c = '_';
  }
  return b64;
}

std::expected<SnowflakeJwt, Error> SnowflakeJwt::from_pem(const std::string& private_key_pem,
                                                          std::string account, std::string user,
                                                          const std::string& passphrase) {
  BIO* bio = BIO_new_mem_buf(private_key_pem.data(), static_cast<int>(private_key_pem.size()));
  if (bio == nullptr) {
    return std::unexpected(Error{ErrorClass::config, "cannot allocate key buffer"});
  }
  EVP_PKEY* key = PEM_read_bio_PrivateKey(
      bio, nullptr, nullptr,
      passphrase.empty() ? nullptr : const_cast<char*>(passphrase.c_str()));
  BIO_free(bio);
  if (key == nullptr) {
    return std::unexpected(Error{
        ErrorClass::config,
        "cannot read private key (expected an unencrypted or correctly-passphrased "
        "PKCS#8 PEM): " + openssl_error()});
  }

  // Fingerprint = SHA-256 of the DER SubjectPublicKeyInfo, base64'd. This is
  // what Snowflake stores as rsa_public_key_fp when the key is registered.
  unsigned char* der = nullptr;
  const int der_len = i2d_PUBKEY(key, &der);
  if (der_len <= 0) {
    EVP_PKEY_free(key);
    return std::unexpected(Error{ErrorClass::config, "cannot serialize public key"});
  }
  unsigned char digest[SHA256_DIGEST_LENGTH];
  SHA256(der, static_cast<std::size_t>(der_len), digest);
  OPENSSL_free(der);

  SnowflakeJwt jwt;
  jwt.key_ = key;
  jwt.fingerprint_ =
      "SHA256:" + base64_encode(std::string_view(reinterpret_cast<const char*>(digest),
                                                 SHA256_DIGEST_LENGTH));
  // Snowflake matches on the uppercased account and user.
  const std::string acct = uppercase(std::move(account));
  const std::string usr = uppercase(std::move(user));
  jwt.subject_ = acct + "." + usr;
  jwt.issuer_ = jwt.subject_ + "." + jwt.fingerprint_;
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

SnowflakeJwt::SnowflakeJwt(SnowflakeJwt&& o) noexcept
    : key_(o.key_),
      fingerprint_(std::move(o.fingerprint_)),
      issuer_(std::move(o.issuer_)),
      subject_(std::move(o.subject_)) {
  o.key_ = nullptr;
}

SnowflakeJwt& SnowflakeJwt::operator=(SnowflakeJwt&& o) noexcept {
  if (this != &o) {
    if (key_ != nullptr) EVP_PKEY_free(static_cast<EVP_PKEY*>(key_));
    key_ = o.key_;
    fingerprint_ = std::move(o.fingerprint_);
    issuer_ = std::move(o.issuer_);
    subject_ = std::move(o.subject_);
    o.key_ = nullptr;
  }
  return *this;
}

SnowflakeJwt::~SnowflakeJwt() {
  if (key_ != nullptr) EVP_PKEY_free(static_cast<EVP_PKEY*>(key_));
}

std::expected<std::string, Error> SnowflakeJwt::sign(std::int64_t issued_at,
                                                     std::int64_t lifetime_seconds) const {
  if (key_ == nullptr) {
    return std::unexpected(Error{ErrorClass::internal, "JWT signer has no key"});
  }
  const std::string header = R"({"alg":"RS256","typ":"JWT"})";
  const std::string claims = "{\"iss\":\"" + issuer_ + "\",\"sub\":\"" + subject_ +
                             "\",\"iat\":" + std::to_string(issued_at) +
                             ",\"exp\":" + std::to_string(issued_at + lifetime_seconds) + "}";
  const std::string signing_input = base64url_encode(header) + "." + base64url_encode(claims);

  EVP_MD_CTX* ctx = EVP_MD_CTX_new();
  if (ctx == nullptr) {
    return std::unexpected(Error{ErrorClass::internal, "cannot allocate digest context"});
  }
  std::string signature;
  bool ok = EVP_DigestSignInit(ctx, nullptr, EVP_sha256(), nullptr,
                               static_cast<EVP_PKEY*>(key_)) == 1;
  std::size_t sig_len = 0;
  if (ok) {
    ok = EVP_DigestSign(ctx, nullptr, &sig_len,
                        reinterpret_cast<const unsigned char*>(signing_input.data()),
                        signing_input.size()) == 1;
  }
  if (ok) {
    signature.resize(sig_len);
    ok = EVP_DigestSign(ctx, reinterpret_cast<unsigned char*>(signature.data()), &sig_len,
                        reinterpret_cast<const unsigned char*>(signing_input.data()),
                        signing_input.size()) == 1;
    signature.resize(sig_len);
  }
  EVP_MD_CTX_free(ctx);
  if (!ok) {
    return std::unexpected(Error{ErrorClass::config, "JWT signing failed: " + openssl_error()});
  }
  return signing_input + "." + base64url_encode(signature);
}

}  // namespace lb::sink
