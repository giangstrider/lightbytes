#include "lb/sink/jwt.hpp"

#include <openssl/err.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/sha.h>

#include <fstream>
#include <sstream>

namespace lb::sink {
namespace {

std::string openssl_error() {
  const unsigned long code = ERR_get_error();
  if (code == 0) return "no OpenSSL error recorded";
  char buf[256];
  ERR_error_string_n(code, buf, sizeof(buf));
  return buf;
}

}  // namespace

std::string base64_encode(std::string_view data) {
  std::string out((data.size() + 2) / 3 * 4 + 1, '\0');
  const int n = EVP_EncodeBlock(reinterpret_cast<unsigned char*>(out.data()),
                                reinterpret_cast<const unsigned char*>(data.data()),
                                static_cast<int>(data.size()));
  out.resize(n > 0 ? static_cast<std::size_t>(n) : 0);
  return out;
}

std::string base64url_encode(std::string_view data) {
  std::string out = base64_encode(data);
  for (char& c : out) {
    if (c == '+') c = '-';
    if (c == '/') c = '_';
  }
  while (!out.empty() && out.back() == '=') out.pop_back();
  return out;
}

std::expected<RsaSigner, Error> RsaSigner::from_pem(const std::string& private_key_pem,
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

  unsigned char* der = nullptr;
  const int der_len = i2d_PUBKEY(key, &der);
  if (der_len <= 0) {
    EVP_PKEY_free(key);
    return std::unexpected(Error{ErrorClass::config, "cannot serialize public key"});
  }
  unsigned char digest[SHA256_DIGEST_LENGTH];
  SHA256(der, static_cast<std::size_t>(der_len), digest);
  OPENSSL_free(der);

  RsaSigner signer;
  signer.key_ = key;
  signer.fingerprint_ =
      "SHA256:" + base64_encode(std::string_view(reinterpret_cast<const char*>(digest),
                                                 SHA256_DIGEST_LENGTH));
  return signer;
}

std::expected<RsaSigner, Error> RsaSigner::from_file(const std::string& path,
                                                     const std::string& passphrase) {
  std::ifstream in(path, std::ios::binary);
  if (!in) {
    return std::unexpected(Error{ErrorClass::config, "cannot open private key file: " + path});
  }
  std::ostringstream ss;
  ss << in.rdbuf();
  return from_pem(ss.str(), passphrase);
}

RsaSigner::RsaSigner(RsaSigner&& o) noexcept
    : key_(o.key_), fingerprint_(std::move(o.fingerprint_)) {
  o.key_ = nullptr;
}

RsaSigner& RsaSigner::operator=(RsaSigner&& o) noexcept {
  if (this != &o) {
    if (key_ != nullptr) EVP_PKEY_free(static_cast<EVP_PKEY*>(key_));
    key_ = o.key_;
    fingerprint_ = std::move(o.fingerprint_);
    o.key_ = nullptr;
  }
  return *this;
}

RsaSigner::~RsaSigner() {
  if (key_ != nullptr) EVP_PKEY_free(static_cast<EVP_PKEY*>(key_));
}

std::expected<std::string, Error> RsaSigner::sign_raw(std::string_view data) const {
  if (key_ == nullptr) {
    return std::unexpected(Error{ErrorClass::internal, "signer has no key"});
  }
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
                        reinterpret_cast<const unsigned char*>(data.data()), data.size()) == 1;
  }
  if (ok) {
    signature.resize(sig_len);
    ok = EVP_DigestSign(ctx, reinterpret_cast<unsigned char*>(signature.data()), &sig_len,
                        reinterpret_cast<const unsigned char*>(data.data()), data.size()) == 1;
    signature.resize(sig_len);
  }
  EVP_MD_CTX_free(ctx);
  if (!ok) {
    return std::unexpected(Error{ErrorClass::config, "signing failed: " + openssl_error()});
  }
  return signature;
}

std::expected<std::string, Error> RsaSigner::sign_jwt(std::string_view header_json,
                                                      std::string_view claims_json) const {
  const std::string signing_input =
      base64url_encode(header_json) + "." + base64url_encode(claims_json);
  auto sig = sign_raw(signing_input);
  if (!sig) return std::unexpected(sig.error());
  return signing_input + "." + base64url_encode(*sig);
}

}  // namespace lb::sink
