#include "lb/sink/sigv4.hpp"

#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/sha.h>

namespace lb::sink {

namespace {

std::string credential_scope(const SigV4Request& req) {
  return req.amz_date.substr(0, 8) + "/" + req.region + "/" + req.service + "/aws4_request";
}

}  // namespace

std::string to_hex(std::string_view bytes) {
  static const char* kHex = "0123456789abcdef";
  std::string out;
  out.reserve(bytes.size() * 2);
  for (const char c : bytes) {
    const auto b = static_cast<unsigned char>(c);
    out.push_back(kHex[b >> 4]);
    out.push_back(kHex[b & 0x0F]);
  }
  return out;
}

std::string sha256_hex(std::string_view data) {
  unsigned char digest[SHA256_DIGEST_LENGTH];
  SHA256(reinterpret_cast<const unsigned char*>(data.data()), data.size(), digest);
  return to_hex(std::string_view(reinterpret_cast<const char*>(digest), SHA256_DIGEST_LENGTH));
}

std::string hmac_sha256(std::string_view key, std::string_view data) {
  unsigned char out[EVP_MAX_MD_SIZE];
  unsigned int len = 0;
  HMAC(EVP_sha256(), key.data(), static_cast<int>(key.size()),
       reinterpret_cast<const unsigned char*>(data.data()), data.size(), out, &len);
  return std::string(reinterpret_cast<char*>(out), len);
}

std::string canonical_request(const SigV4Request& req) {
  // Headers must be sorted by lowercase name; std::map already is.
  std::string canonical_headers;
  std::string signed_headers;
  for (const auto& [name, value] : req.headers) {
    canonical_headers += name + ":" + value + "\n";
    if (!signed_headers.empty()) signed_headers += ";";
    signed_headers += name;
  }
  return req.method + "\n" + req.canonical_uri + "\n" + req.canonical_query + "\n" +
         canonical_headers + "\n" + signed_headers + "\n" + req.payload_sha256_hex;
}

std::string string_to_sign(const SigV4Request& req, std::string_view canonical) {
  return "AWS4-HMAC-SHA256\n" + req.amz_date + "\n" + credential_scope(req) + "\n" +
         sha256_hex(canonical);
}

std::string sigv4_authorization(const SigV4Request& req, const SigV4Credentials& creds) {
  const std::string canonical = canonical_request(req);
  const std::string to_sign = string_to_sign(req, canonical);

  // Derived signing key: HMAC chain over date, region, service, terminator.
  const std::string k_date = hmac_sha256("AWS4" + creds.secret_access_key, req.amz_date.substr(0, 8));
  const std::string k_region = hmac_sha256(k_date, req.region);
  const std::string k_service = hmac_sha256(k_region, req.service);
  const std::string k_signing = hmac_sha256(k_service, "aws4_request");
  const std::string signature = to_hex(hmac_sha256(k_signing, to_sign));

  std::string signed_headers;
  for (const auto& [name, value] : req.headers) {
    if (!signed_headers.empty()) signed_headers += ";";
    signed_headers += name;
  }
  return "AWS4-HMAC-SHA256 Credential=" + creds.access_key_id + "/" + credential_scope(req) +
         ", SignedHeaders=" + signed_headers + ", Signature=" + signature;
}

}  // namespace lb::sink
