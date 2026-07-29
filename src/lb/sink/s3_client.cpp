#include "lb/sink/s3_client.hpp"

#include <ctime>
#include <utility>

namespace lb::sink {
namespace {

bool unreserved(unsigned char c) {
  return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '-' ||
         c == '_' || c == '.' || c == '~';
}

// Strips a scheme from a configured endpoint, leaving host[:port].
std::string endpoint_host(std::string_view endpoint) {
  for (const std::string_view scheme : {"https://", "http://"}) {
    if (endpoint.substr(0, scheme.size()) == scheme) {
      endpoint.remove_prefix(scheme.size());
      break;
    }
  }
  while (!endpoint.empty() && endpoint.back() == '/') endpoint.remove_suffix(1);
  return std::string(endpoint);
}

bool endpoint_is_https(const S3Config& cfg) {
  if (cfg.endpoint.empty()) return true;  // real S3 is always TLS
  return cfg.endpoint.compare(0, 8, "https://") == 0;
}

bool use_path_style(const S3Config& cfg) {
  // A custom endpoint is usually a bare host or an IP, where a bucket-prefixed
  // hostname does not resolve at all.
  return cfg.path_style.value_or(!cfg.endpoint.empty());
}

}  // namespace

std::string uri_encode_key(std::string_view key) {
  std::string out;
  out.reserve(key.size() + 8);
  for (const char ch : key) {
    const auto c = static_cast<unsigned char>(ch);
    if (unreserved(c) || c == '/') {
      out.push_back(ch);
    } else {
      static const char* kHex = "0123456789ABCDEF";
      out.push_back('%');
      out.push_back(kHex[c >> 4]);
      out.push_back(kHex[c & 0x0F]);
    }
  }
  return out;
}

std::string s3_host(const S3Config& cfg) {
  if (!cfg.endpoint.empty()) return endpoint_host(cfg.endpoint);
  return cfg.bucket + ".s3." + cfg.region + ".amazonaws.com";
}

std::string s3_canonical_uri(const S3Config& cfg, std::string_view key) {
  const auto encoded = uri_encode_key(key);
  const std::string leading = encoded.empty() || encoded.front() == '/' ? "" : "/";
  if (use_path_style(cfg)) return "/" + cfg.bucket + leading + encoded;
  return leading + encoded;
}

std::string s3_url(const S3Config& cfg, std::string_view key) {
  return std::string(endpoint_is_https(cfg) ? "https://" : "http://") + s3_host(cfg) +
         s3_canonical_uri(cfg, key);
}

std::optional<std::string> xml_text(std::string_view body, std::string_view tag) {
  const std::string open = "<" + std::string(tag) + ">";
  const std::string close = "</" + std::string(tag) + ">";
  const auto a = body.find(open);
  if (a == std::string_view::npos) return std::nullopt;
  const auto start = a + open.size();
  const auto b = body.find(close, start);
  if (b == std::string_view::npos) return std::nullopt;
  return std::string(body.substr(start, b - start));
}

std::string amz_now() {
  const std::time_t now = std::time(nullptr);
  std::tm tm{};
  gmtime_r(&now, &tm);
  char buf[32];
  std::strftime(buf, sizeof(buf), "%Y%m%dT%H%M%SZ", &tm);
  return buf;
}

std::expected<S3Client, Error> S3Client::open(S3Config cfg) {
  if (cfg.bucket.empty()) return std::unexpected(Error{ErrorClass::config, "s3 bucket is required"});
  if (cfg.creds.access_key_id.empty() || cfg.creds.secret_access_key.empty()) {
    return std::unexpected(
        Error{ErrorClass::config,
              "s3 credentials are required (access_key_id / secret_access_key, or the "
              "AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY environment variables)"});
  }
  if (!cfg.path_style.has_value()) cfg.path_style = !cfg.endpoint.empty();
  return S3Client(std::move(cfg));
}

S3Client::Signed S3Client::sign(std::string_view method, std::string_view key,
                                std::string_view body, std::string_view now_utc) const {
  const std::string host = s3_host(cfg_);
  const std::string payload_hash = sha256_hex(body);

  SigV4Request sig;
  sig.method = std::string(method);
  sig.canonical_uri = s3_canonical_uri(cfg_, key);
  sig.canonical_query = "";
  sig.headers = {{"host", host},
                 {"x-amz-content-sha256", payload_hash},
                 {"x-amz-date", std::string(now_utc)}};
  // Temporary credentials carry a token, and it must be BOTH signed and sent.
  // Signing without sending, or sending without signing, both surface only as
  // "signature mismatch" — so it goes into the same map the signature is built
  // from and is emitted from that same map below.
  if (!cfg_.creds.session_token.empty()) {
    sig.headers["x-amz-security-token"] = cfg_.creds.session_token;
  }
  sig.payload_sha256_hex = payload_hash;
  sig.region = cfg_.region;
  sig.service = "s3";
  sig.amz_date = std::string(now_utc);

  Signed out;
  out.url = s3_url(cfg_, key);
  for (const auto& [name, value] : sig.headers) out.headers.push_back(name + ": " + value);
  out.headers.push_back("Authorization: " + sigv4_authorization(sig, cfg_.creds));
  return out;
}

std::expected<net::HttpResponse, Error> S3Client::put_with(std::string_view key,
                                                           std::string_view body,
                                                           const std::vector<std::string>& extra,
                                                           bool retry) {
  auto signed_req = sign("PUT", key, body, amz_now());
  net::HttpRequest req;
  req.method = "PUT";
  req.url = signed_req.url;
  req.body = std::string(body);
  req.headers = std::move(signed_req.headers);
  req.headers.emplace_back("Content-Type: application/octet-stream");
  for (const auto& h : extra) req.headers.push_back(h);
  req.timeout_seconds = net::upload_timeout_seconds(body.size());
  // A conditional PUT is NOT retried blindly. A retry after a response was lost would find the
  // object already present — written by our own first attempt — and report losing a race we
  // actually won, which would make a catalog abandon a commit it had completed.
  return retry ? net::send_with_retry(http_, req, {}, ErrorClass::sink_connectivity)
               : http_.send(req);
}

std::expected<void, Error> S3Client::put_object(std::string_view key, std::string_view body) {
  auto res = put_with(key, body, {}, /*retry=*/true);
  if (!res) return std::unexpected(res.error());
  if (!res->ok()) {
    const auto code = xml_text(res->body, "Code").value_or(std::to_string(res->status));
    const auto message = xml_text(res->body, "Message").value_or(res->body.substr(0, 200));
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "S3 PUT " + std::string(key) + " failed: " + code + ": " + message});
  }
  return {};
}

std::expected<bool, Error> S3Client::put_object_if_absent(std::string_view key,
                                                          std::string_view body) {
  auto res = put_with(key, body, {"If-None-Match: *"}, /*retry=*/false);
  if (!res) return std::unexpected(res.error());
  if (res->ok()) return true;
  // 412 Precondition Failed is the documented answer when the object exists. 409 appears from
  // some implementations under concurrency. Neither is an error: losing the race is the normal
  // outcome the caller retries from a re-read.
  if (res->status == 412 || res->status == 409) return false;
  const auto code = xml_text(res->body, "Code").value_or(std::to_string(res->status));
  const auto message = xml_text(res->body, "Message").value_or(res->body.substr(0, 200));
  return std::unexpected(Error{ErrorClass::sink_connectivity,
                               "S3 conditional PUT " + std::string(key) + " failed: " + code +
                                   ": " + message});
}

std::expected<bool, Error> S3Client::conditional_put_supported(std::string_view probe_key) {
  // Write the marker twice. A store that honours If-None-Match refuses the second write; one
  // that ignores the header accepts it — and a catalog that assumed the CAS would then let two
  // writers both believe they committed, which corrupts the table silently and much later.
  if (auto r = put_object_if_absent(probe_key, "lightbytes-cas-probe"); !r) {
    return std::unexpected(r.error());
  }
  auto second = put_object_if_absent(probe_key, "lightbytes-cas-probe");
  if (!second) return std::unexpected(second.error());
  // Cleaned up so a later run's probe starts from absent. A failure here does not matter: the
  // next run's first write simply reports "already exists" and the probe still concludes
  // correctly from the second.
  (void)delete_object(probe_key);
  return !*second;
}

std::expected<std::optional<std::string>, Error> S3Client::get_object(std::string_view key) {
  auto signed_req = sign("GET", key, "", amz_now());
  net::HttpRequest req;
  req.method = "GET";
  req.url = signed_req.url;
  req.headers = std::move(signed_req.headers);

  auto res = net::send_with_retry(http_, req, {}, ErrorClass::sink_connectivity);
  if (!res) return std::unexpected(res.error());
  if (res->status == 404) return std::optional<std::string>{};
  if (!res->ok()) {
    const auto code = xml_text(res->body, "Code").value_or(std::to_string(res->status));
    const auto message = xml_text(res->body, "Message").value_or(res->body.substr(0, 200));
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "S3 GET " + std::string(key) + " failed: " + code + ": " + message});
  }
  return std::optional<std::string>(std::move(res->body));
}

std::expected<void, Error> S3Client::delete_object(std::string_view key) {
  auto signed_req = sign("DELETE", key, "", amz_now());
  net::HttpRequest req;
  req.method = "DELETE";
  req.url = signed_req.url;
  req.headers = std::move(signed_req.headers);

  auto res = net::send_with_retry(http_, req, {}, ErrorClass::sink_connectivity);
  if (!res) return std::unexpected(res.error());
  // 204 on success, 404 when it was already gone — both mean "not there now".
  if (!res->ok() && res->status != 404) {
    const auto code = xml_text(res->body, "Code").value_or(std::to_string(res->status));
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "S3 DELETE " + std::string(key) + " failed: " + code});
  }
  return {};
}

}  // namespace lb::sink
