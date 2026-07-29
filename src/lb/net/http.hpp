#pragma once

#include <chrono>
#include <cstddef>
#include <expected>
#include <map>
#include <optional>
#include <string>
#include <vector>

#include "lb/error.hpp"

namespace lb::net {

struct HttpResponse {
  long status = 0;
  std::string body;
  // Header names lowercased, last value wins. Kept because the interesting ones
  // are not optional extras: `retry-after` decides how long to back off, S3
  // multipart needs each part's `etag`, and the warehouse APIs return a job
  // handle in a header rather than the body.
  std::map<std::string, std::string> headers;

  bool ok() const { return status >= 200 && status < 300; }
  std::optional<std::string> header(const std::string& lowercase_name) const;
};

struct HttpRequest {
  std::string method = "GET";
  std::string url;
  std::vector<std::string> headers;  // "Name: value"
  std::string body;
  // Total wall clock. A large upload needs this raised, or it is killed
  // mid-flight for being big rather than for being stuck — see
  // `upload_timeout_seconds`.
  long timeout_seconds = 60;
};

// A timeout that scales with the payload instead of guillotining it: the floor
// covers latency, the slope assumes a pessimistic 256 KiB/s.
long upload_timeout_seconds(std::size_t body_bytes);

// Retry schedule for idempotent requests.
struct RetryPolicy {
  int max_attempts = 5;
  std::chrono::milliseconds base{200};
  std::chrono::milliseconds cap{10000};
};

// Thin libcurl wrapper. Snowflake is reached entirely over HTTPS — SQL API,
// Snowpipe REST, and S3 stage uploads — so this is the only transport the
// warehouse sink needs. No vendor SDK, no JVM.
class HttpClient {
 public:
  HttpClient();
  ~HttpClient();
  HttpClient(HttpClient&&) noexcept;
  HttpClient& operator=(HttpClient&&) noexcept;
  HttpClient(const HttpClient&) = delete;
  HttpClient& operator=(const HttpClient&) = delete;

  std::expected<HttpResponse, Error> send(const HttpRequest& request,
                                          ErrorClass error_class = ErrorClass::sink_connectivity);

 private:
  void* handle_ = nullptr;  // CURL*
};

// Sends with backoff on transport errors and on 408/429/500/502/503/504 (S3
// signals throttling as a 503 `SlowDown`). Full jitter, and `Retry-After` is
// honoured when the server sends one.
//
// ONLY for requests that are idempotent by construction — a PUT to a
// deterministic key, a GET, a CREATE IF NOT EXISTS, an insert carrying a
// deduplication token. A retried request that the server actually applied before
// the client gave up must be harmless, because the client cannot tell the
// difference.
std::expected<HttpResponse, Error> send_with_retry(
    HttpClient& client, const HttpRequest& request, const RetryPolicy& policy = {},
    ErrorClass error_class = ErrorClass::sink_connectivity);

// Initializes libcurl's global state once, before any client exists.
//
// curl_easy_init() does this lazily, and that lazy path is documented as not
// thread-safe — so relying on it is a race waiting for the first sink that uses
// more than one thread.
void global_init();

}  // namespace lb::net
