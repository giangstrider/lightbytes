#include "lb/sink/sigv4.hpp"

#include "lb_test.hpp"

// Vectors from AWS's published SigV4 test suite (aws-sig-v4-test-suite,
// "get-vanilla"). Using AWS's own expected values means this is checked
// against the spec rather than against my own implementation.
namespace {

lb::sink::SigV4Credentials example_creds() {
  return {.access_key_id = "AKIDEXAMPLE",
          .secret_access_key = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
          .session_token = {}};
}

lb::sink::SigV4Request get_vanilla() {
  lb::sink::SigV4Request r;
  r.method = "GET";
  r.canonical_uri = "/";
  r.canonical_query = "";
  r.headers = {{"host", "example.amazonaws.com"},
               {"x-amz-date", "20150830T123600Z"}};
  r.payload_sha256_hex = lb::sink::sha256_hex("");
  r.region = "us-east-1";
  r.service = "service";
  r.amz_date = "20150830T123600Z";
  return r;
}

}  // namespace

LB_TEST(sigv4_sha256_of_empty_matches_the_known_constant) {
  LB_CHECK(lb::sink::sha256_hex("") ==
           "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
  LB_CHECK(lb::sink::sha256_hex("abc") ==
           "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
}

LB_TEST(sigv4_canonical_request_matches_aws_vector) {
  const auto expected =
      "GET\n/\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\n"
      "host;x-amz-date\n"
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
  LB_CHECK(lb::sink::canonical_request(get_vanilla()) == expected);
}

LB_TEST(sigv4_string_to_sign_matches_aws_vector) {
  const auto req = get_vanilla();
  const auto expected =
      "AWS4-HMAC-SHA256\n20150830T123600Z\n20150830/us-east-1/service/aws4_request\n"
      "bb579772317eb040ac9ed261061d46c1f17a8133879d6129b6e1c25292927e63";
  LB_CHECK(lb::sink::string_to_sign(req, lb::sink::canonical_request(req)) == expected);
}

LB_TEST(sigv4_signature_matches_aws_vector) {
  const auto auth = lb::sink::sigv4_authorization(get_vanilla(), example_creds());
  const auto expected =
      "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, "
      "SignedHeaders=host;x-amz-date, "
      "Signature=5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31";
  LB_CHECK(auth == expected);
}

LB_TEST(sigv4_hmac_chain_is_stable) {
  // Different data must give different signatures — guards against a chain
  // that accidentally ignores one of its inputs.
  auto a = get_vanilla();
  auto b = get_vanilla();
  b.canonical_uri = "/other";
  LB_CHECK(lb::sink::sigv4_authorization(a, example_creds()) !=
           lb::sink::sigv4_authorization(b, example_creds()));

  auto other_region = get_vanilla();
  other_region.region = "eu-west-1";
  LB_CHECK(lb::sink::sigv4_authorization(a, example_creds()) !=
           lb::sink::sigv4_authorization(other_region, example_creds()));
}
