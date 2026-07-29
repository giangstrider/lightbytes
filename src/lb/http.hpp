#pragma once

#include <atomic>
#include <cstdint>
#include <expected>
#include <functional>
#include <map>
#include <memory>
#include <string>
#include <string_view>
#include <thread>
#include <vector>

#include "lb/error.hpp"

namespace lb {

// One parsed HTTP request. Deliberately small: this serves a handful of local
// scrapes and one operator's dashboard, not user traffic.
struct HttpServerRequest {
  std::string method;  // uppercased
  std::string path;    // no query string
  std::string query;   // after '?', undecoded
  std::map<std::string, std::string> headers;  // names lowercased
  std::string body;

  // Value of a `key=value` pair in the query string, or empty.
  std::string query_param(std::string_view key) const;
  std::string header(std::string_view lowercase_name) const;
};

struct HttpServerResponse {
  int status = 200;
  std::string content_type = "text/plain; charset=utf-8";
  std::string body;
  // Extra headers, as "Name: value". Rarely needed; `WWW-Authenticate` is the
  // one that actually turns up.
  std::vector<std::string> extra_headers;

  static HttpServerResponse text(int status, std::string body);
  static HttpServerResponse json(int status, std::string body);
  static HttpServerResponse html(std::string body);
};

// Minimal HTTP/1.1 listener for the admin surface (DESIGN §12) and the control
// plane (§18): /metrics, /healthz, /api/*, and the dashboard.
//
// Still deliberately tiny — a dependency-free blocking accept loop on one
// thread is the right size for one operator and a Prometheus scrape, and it
// never touches the data path. What it is no longer is naive about the wire: a
// single recv() is not a message boundary, a body routinely exceeds one read,
// and a client that connects and then says nothing must not be able to wedge
// the listener for everyone — including /metrics, which is how an operator
// would find out something was wrong.
class AdminServer {
 public:
  using Handler = std::function<HttpServerResponse(const HttpServerRequest&)>;

  struct Options {
    // 7644 by default: 9090 collides with Prometheus itself.
    std::uint16_t port = 7644;
    // Loopback unless deliberately changed. The control API can start
    // processes, so `start()` refuses a non-loopback address that carries no
    // token rather than quietly exposing one.
    std::string bind_address = "127.0.0.1";
    // Required on /api/* when set. Compared in constant time.
    std::string token;
    // Bodies above this are refused with 413 rather than buffered. An inline
    // TOML config is a few KiB; a megabyte is already generous.
    std::size_t max_body_bytes = 1u << 20;
    // Per-connection socket timeout. The accept loop is serial, so without this
    // one stalled client holds the entire surface.
    int io_timeout_seconds = 10;
  };

  static std::expected<AdminServer, Error> start(const Options& opts, Handler handler);

  AdminServer(AdminServer&&) noexcept;
  AdminServer& operator=(AdminServer&&) noexcept;
  AdminServer(const AdminServer&) = delete;
  AdminServer& operator=(const AdminServer&) = delete;
  ~AdminServer();

  void stop();
  std::uint16_t port() const { return port_; }

 private:
  AdminServer() = default;

  int listen_fd_ = -1;
  std::uint16_t port_ = 0;
  std::thread thread_;
  std::shared_ptr<std::atomic<bool>> stopping_;
};

// Exposed for testing: parsing a request off the wire is where the sharp edges
// are, and they are worth driving without a socket in the way.
//
// `need_more` means the buffer is a valid *prefix* of a request that has not
// fully arrived — the normal case on a first read, not an error. `error_status`
// non-zero means answer with that status and close (400 malformed, 413 too
// large, 501 unsupported method).
struct HttpParseResult {
  bool need_more = false;
  int error_status = 0;
  HttpServerRequest request;
};
HttpParseResult parse_http_request(std::string_view buffer, std::size_t max_body_bytes);

// Constant-time comparison, so a token cannot be recovered a byte at a time by
// timing the answer.
bool secret_equals(std::string_view a, std::string_view b);

}  // namespace lb
