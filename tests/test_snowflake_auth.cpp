#include "lb/sink/snowflake_auth.hpp"

#include <cstdio>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <string>

#include "lb_test.hpp"

namespace {

// A throwaway 2048-bit key generated once for the suite. Never a real credential.
const char* kTestKeyPath = "/tmp/lb_test_rsa.p8";

bool ensure_test_key() {
  if (std::filesystem::exists(kTestKeyPath)) return true;
  const std::string cmd = std::string("openssl genpkey -algorithm RSA -out ") + kTestKeyPath +
                          " -pkeyopt rsa_keygen_bits:2048 >/dev/null 2>&1";
  return std::system(cmd.c_str()) == 0 && std::filesystem::exists(kTestKeyPath);
}

}  // namespace

LB_TEST(base64url_drops_padding_and_uses_url_alphabet) {
  LB_CHECK(lb::sink::base64_encode("hi") == "aGk=");
  LB_CHECK(lb::sink::base64url_encode("hi") == "aGk");
  // 0xFB 0xFF encodes to "+/8=" in standard base64 -> "-_8" in base64url.
  const std::string bytes = {static_cast<char>(0xFB), static_cast<char>(0xFF)};
  LB_CHECK(lb::sink::base64_encode(bytes) == "+/8=");
  LB_CHECK(lb::sink::base64url_encode(bytes) == "-_8");
}

LB_TEST(jwt_issuer_has_the_shape_snowflake_expects) {
  if (!ensure_test_key()) {
    std::printf("    SKIP (openssl genpkey unavailable)\n");
    return;
  }
  auto jwt = lb::sink::SnowflakeJwt::from_file(kTestKeyPath, "acme-prod", "lightbytes");
  LB_CHECK(jwt.has_value());
  if (!jwt) return;
  // Account and user are uppercased; the issuer carries the key fingerprint.
  LB_CHECK(jwt->subject() == "ACME-PROD.LIGHTBYTES");
  LB_CHECK(jwt->public_key_fingerprint().rfind("SHA256:", 0) == 0);
  LB_CHECK(jwt->issuer() == "ACME-PROD.LIGHTBYTES." + jwt->public_key_fingerprint());
}

LB_TEST(jwt_rejects_a_key_that_is_not_a_key) {
  const auto bad = lb::sink::SnowflakeJwt::from_pem("-----BEGIN NONSENSE-----\nxx\n", "a", "u");
  LB_CHECK(!bad.has_value());
  if (!bad) LB_CHECK(bad.error().cls == lb::ErrorClass::config);
}

// The real check: an independent JWT implementation must accept our signature
// and read back the claims we intended. Skipped when the venv is absent.
LB_TEST(jwt_verifies_against_pyjwt) {
  const char* python = "/tmp/lbverify/bin/python";
  if (!std::filesystem::exists(python) || !ensure_test_key()) {
    std::printf("    SKIP pyjwt verification\n");
    return;
  }
  auto jwt = lb::sink::SnowflakeJwt::from_file(kTestKeyPath, "acme-prod", "lightbytes");
  LB_CHECK(jwt.has_value());
  if (!jwt) return;

  // A fixed vector keeps the claim assertions deterministic, so expiry is
  // switched off below: whether a 2023 token is still valid today is not
  // something this project implements. That the lifetime is applied correctly is
  // asserted directly on `exp`, and a freshly minted token is put through
  // pyjwt's default validation at the end of this test.
  const std::int64_t iat = 1700000000;
  const auto token = jwt->sign(iat, 3540);
  LB_CHECK(token.has_value());
  if (!token) return;

  const auto now = static_cast<std::int64_t>(std::time(nullptr));
  const auto live_token = jwt->sign(now, 3540);
  LB_CHECK(live_token.has_value());
  if (!live_token) return;

  const std::string script =
      std::string(python) + " -c \""
      "import jwt as J;"
      "from cryptography.hazmat.primitives import serialization, hashes;"
      "import base64;"
      "k = serialization.load_pem_private_key(open('" + std::string(kTestKeyPath) +
      "','rb').read(), password=None);"
      "pub = k.public_key().public_bytes(serialization.Encoding.DER,"
      "  serialization.PublicFormat.SubjectPublicKeyInfo);"
      "from cryptography.hazmat.primitives.hashes import Hash, SHA256;"
      "h = Hash(SHA256()); h.update(pub);"
      "fp = 'SHA256:' + base64.b64encode(h.finalize()).decode();"
      "c = J.decode('" + *token + "', k.public_key(), algorithms=['RS256'],"
      "  options={'verify_exp': False});"
      "assert c['iss'] == 'ACME-PROD.LIGHTBYTES.' + fp, (c['iss'], fp);"
      "assert c['sub'] == 'ACME-PROD.LIGHTBYTES', c['sub'];"
      "assert c['iat'] == " + std::to_string(iat) + ", c['iat'];"
      "assert c['exp'] == " + std::to_string(iat + 3540) + ", c['exp'];"
      // A token minted now must satisfy a verifier's default rules, expiry
      // included — that is what Snowflake will actually do with it.
      "J.decode('" + *live_token + "', k.public_key(), algorithms=['RS256']);"
      "print('pyjwt-ok')\" 2>&1";

  std::string output;
  if (FILE* pipe = ::popen(script.c_str(), "r")) {
    char buf[512];
    while (std::fgets(buf, sizeof(buf), pipe) != nullptr) output += buf;
    ::pclose(pipe);
  }
  const bool ok = output.find("pyjwt-ok") != std::string::npos;
  if (!ok) std::printf("    pyjwt said: %s\n", output.c_str());
  LB_CHECK(ok);
}
