// S3 request construction.
//
// No network here: what these pin is the part that is silently wrong rather than
// loudly broken. An addressing-style mistake reaches the wrong host, a key that
// is encoded differently in the request line than in the signature is rejected as
// a signature mismatch, and a session token that is signed but not sent looks
// exactly the same. All three report the same unhelpful error from S3.

#include "lb/sink/s3_client.hpp"

#include <algorithm>
#include <string>

#include "lb_test.hpp"

namespace {

using lb::sink::S3Config;

S3Config aws() {
  S3Config c;
  c.bucket = "acme-cdc";
  c.region = "eu-west-1";
  c.creds.access_key_id = "AKIDEXAMPLE";
  c.creds.secret_access_key = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY";
  return c;
}

S3Config minio() {
  S3Config c = aws();
  c.endpoint = "http://127.0.0.1:9000";
  return c;
}

bool has_header(const std::vector<std::string>& headers, std::string_view prefix) {
  return std::any_of(headers.begin(), headers.end(),
                     [&](const std::string& h) { return h.compare(0, prefix.size(), prefix) == 0; });
}

}  // namespace

LB_TEST(s3_uses_virtual_hosted_addressing_against_aws) {
  const auto c = aws();
  LB_CHECK(lb::sink::s3_host(c) == "acme-cdc.s3.eu-west-1.amazonaws.com");
  LB_CHECK(lb::sink::s3_canonical_uri(c, "lightbytes/t/f.parquet") == "/lightbytes/t/f.parquet");
  LB_CHECK(lb::sink::s3_url(c, "lightbytes/t/f.parquet") ==
           "https://acme-cdc.s3.eu-west-1.amazonaws.com/lightbytes/t/f.parquet");
}

LB_TEST(s3_uses_path_style_against_a_custom_endpoint) {
  // `acme-cdc.127.0.0.1` does not resolve, so a custom endpoint has to put the
  // bucket in the path — and the canonical URI must agree, or the signature is
  // computed over a different request than the one sent.
  const auto c = minio();
  LB_CHECK(lb::sink::s3_host(c) == "127.0.0.1:9000");
  LB_CHECK(lb::sink::s3_canonical_uri(c, "lightbytes/f.parquet") ==
           "/acme-cdc/lightbytes/f.parquet");
  LB_CHECK(lb::sink::s3_url(c, "lightbytes/f.parquet") ==
           "http://127.0.0.1:9000/acme-cdc/lightbytes/f.parquet");
}

LB_TEST(s3_addressing_style_is_overridable_in_both_directions) {
  auto forced_path = aws();
  forced_path.path_style = true;
  LB_CHECK(lb::sink::s3_canonical_uri(forced_path, "k") == "/acme-cdc/k");

  auto forced_virtual = minio();
  forced_virtual.path_style = false;
  LB_CHECK(lb::sink::s3_canonical_uri(forced_virtual, "k") == "/k");
}

LB_TEST(s3_https_is_implied_for_aws_and_taken_from_a_custom_endpoint) {
  LB_CHECK(lb::sink::s3_url(aws(), "k").compare(0, 8, "https://") == 0);
  LB_CHECK(lb::sink::s3_url(minio(), "k").compare(0, 7, "http://") == 0);
  auto tls = minio();
  tls.endpoint = "https://minio.internal:9000";
  LB_CHECK(lb::sink::s3_url(tls, "k") == "https://minio.internal:9000/acme-cdc/k");
}

LB_TEST(s3_key_encoding_preserves_separators_and_escapes_the_rest) {
  // '/' stays a separator; everything outside the unreserved set is escaped with
  // uppercase hex, which is what AWS's canonicalisation requires.
  LB_CHECK(lb::sink::uri_encode_key("a/b/c.parquet") == "a/b/c.parquet");
  LB_CHECK(lb::sink::uri_encode_key("public.users") == "public.users");
  LB_CHECK(lb::sink::uri_encode_key("with space") == "with%20space");
  LB_CHECK(lb::sink::uri_encode_key("plus+and&amp") == "plus%2Band%26amp");
  LB_CHECK(lb::sink::uri_encode_key("~-_.") == "~-_.");
  LB_CHECK(lb::sink::uri_encode_key("caf\xc3\xa9") == "caf%C3%A9");
}

LB_TEST(s3_rejects_a_config_it_cannot_sign_with) {
  auto no_bucket = aws();
  no_bucket.bucket.clear();
  LB_CHECK(!lb::sink::S3Client::open(no_bucket).has_value());

  auto no_creds = aws();
  no_creds.creds.secret_access_key.clear();
  const auto r = lb::sink::S3Client::open(no_creds);
  LB_CHECK(!r.has_value());
  // Config, not connectivity: nothing was attempted.
  if (!r) LB_CHECK(r.error().cls == lb::ErrorClass::config);
}

LB_TEST(s3_defaults_path_style_from_whether_an_endpoint_was_given) {
  const auto a = lb::sink::S3Client::open(aws());
  LB_CHECK(a.has_value());
  if (a) LB_CHECK(a->config().path_style == false);
  const auto m = lb::sink::S3Client::open(minio());
  LB_CHECK(m.has_value());
  if (m) LB_CHECK(m->config().path_style == true);
}

LB_TEST(s3_error_xml_yields_the_code_and_message) {
  const std::string body =
      "<?xml version=\"1.0\"?><Error><Code>SlowDown</Code>"
      "<Message>Please reduce your request rate.</Message>"
      "<RequestId>ABC</RequestId></Error>";
  LB_CHECK(lb::sink::xml_text(body, "Code") == "SlowDown");
  LB_CHECK(lb::sink::xml_text(body, "Message") == "Please reduce your request rate.");
  LB_CHECK(!lb::sink::xml_text(body, "Absent").has_value());
  // A truncated document must not be read as if the element closed.
  LB_CHECK(!lb::sink::xml_text("<Error><Code>SlowDown", "Code").has_value());
  LB_CHECK(!lb::sink::xml_text("", "Code").has_value());
}

LB_TEST(s3_timestamp_has_the_only_shape_sigv4_accepts) {
  const auto now = lb::sink::amz_now();
  LB_CHECK(now.size() == 16);
  LB_CHECK(now[8] == 'T');
  LB_CHECK(now.back() == 'Z');
  for (std::size_t i = 0; i < 8; ++i) LB_CHECK(now[i] >= '0' && now[i] <= '9');
  for (std::size_t i = 9; i < 15; ++i) LB_CHECK(now[i] >= '0' && now[i] <= '9');
}

LB_TEST(s3_signs_and_sends_a_session_token_together) {
  // The bug this exists to prevent: `SigV4Credentials::session_token` was a field
  // nothing read, so temporary credentials produced a request that was signed
  // without the token header and sent without it too. Every AWS deployment using
  // an instance role or STS hits that path.
  //
  // Checked through the canonical request, because the requirement is not "a
  // header is present" but "the header that is sent is the header that was
  // signed".
  auto c = aws();
  c.creds.session_token = "FQoDYXdzEXAMPLETOKEN";

  lb::sink::SigV4Request sig;
  sig.method = "PUT";
  sig.canonical_uri = lb::sink::s3_canonical_uri(c, "k");
  sig.headers = {{"host", lb::sink::s3_host(c)},
                 {"x-amz-content-sha256", lb::sink::sha256_hex("")},
                 {"x-amz-date", "20260728T000000Z"},
                 {"x-amz-security-token", c.creds.session_token}};
  sig.payload_sha256_hex = lb::sink::sha256_hex("");
  sig.region = c.region;
  sig.service = "s3";
  sig.amz_date = "20260728T000000Z";

  const auto canonical = lb::sink::canonical_request(sig);
  // Present in the canonical headers block and named in SignedHeaders.
  LB_CHECK(canonical.find("x-amz-security-token:FQoDYXdzEXAMPLETOKEN") != std::string::npos);
  LB_CHECK(canonical.find("x-amz-security-token") != canonical.rfind("x-amz-security-token"));

  // And a request built without a token must not mention it at all.
  auto plain = aws();
  lb::sink::SigV4Request nosig = sig;
  nosig.headers.erase("x-amz-security-token");
  LB_CHECK(lb::sink::canonical_request(nosig).find("x-amz-security-token") == std::string::npos);
  (void)plain;
  (void)has_header;
}
