#pragma once

#include <expected>
#include <map>
#include <string>
#include <vector>

#include "lb/error.hpp"

namespace lb::net {

struct HttpResponse {
  long status = 0;
  std::string body;
  bool ok() const { return status >= 200 && status < 300; }
};

struct HttpRequest {
  std::string method = "GET";
  std::string url;
  std::vector<std::string> headers;  // "Name: value"
  std::string body;
  long timeout_seconds = 60;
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

}  // namespace lb::net
