#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <string>
#include <thread>

#include "lb/http.hpp"
#include "lb_test.hpp"

namespace {

using namespace lb;

constexpr std::size_t kCap = 1024;

// Speaks to the server over a real socket, optionally in two writes so the
// split-read path is exercised rather than assumed.
std::string request(std::uint16_t port, const std::string& first,
                    const std::string& second = {},
                    std::chrono::milliseconds gap = std::chrono::milliseconds(0)) {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) return {};
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return {};
  }
  ::send(fd, first.data(), first.size(), 0);
  if (!second.empty()) {
    if (gap.count() > 0) std::this_thread::sleep_for(gap);
    ::send(fd, second.data(), second.size(), 0);
  }
  std::string out;
  char buf[4096];
  for (;;) {
    const ssize_t n = ::recv(fd, buf, sizeof(buf), 0);
    if (n <= 0) break;
    out.append(buf, static_cast<std::size_t>(n));
  }
  ::close(fd);
  return out;
}

int status_of(const std::string& response) {
  if (response.size() < 12) return 0;
  return std::atoi(response.c_str() + 9);
}

std::string body_of(const std::string& response) {
  const auto sep = response.find("\r\n\r\n");
  return sep == std::string::npos ? std::string{} : response.substr(sep + 4);
}

// Echoes back what it parsed, so a test can assert on the server's *view* of the
// request rather than only on the status it happened to return.
AdminServer::Handler echo_handler() {
  return [](const HttpServerRequest& req) {
    if (req.path == "/healthz") return HttpServerResponse::text(200, "ok\n");
    return HttpServerResponse::text(200, req.method + " " + req.path + " q=" +
                                             req.query_param("from") + " body=" + req.body);
  };
}

}  // namespace

// ---------------------------------------------------------------- parsing

LB_TEST(http_parse_reads_a_plain_get) {
  const auto r = parse_http_request("GET /metrics HTTP/1.1\r\nHost: x\r\n\r\n", kCap);
  LB_REQUIRE(!r.need_more && r.error_status == 0);
  LB_CHECK(r.request.method == "GET");
  LB_CHECK(r.request.path == "/metrics");
  LB_CHECK(r.request.body.empty());
  LB_CHECK(r.request.header("host") == "x");
}

LB_TEST(http_parse_lowercases_header_names_and_trims_values) {
  const auto r = parse_http_request(
      "GET / HTTP/1.1\r\nX-LightBytes-Token:   secret \r\nContent-Length: 0\r\n\r\n", kCap);
  LB_REQUIRE(r.error_status == 0 && !r.need_more);
  LB_CHECK(r.request.header("x-lightbytes-token") == "secret");
}

LB_TEST(http_parse_splits_the_query_off_the_path) {
  const auto r = parse_http_request("GET /api/jobs/7/log?from=42&limit=10 HTTP/1.1\r\n\r\n", kCap);
  LB_REQUIRE(r.error_status == 0 && !r.need_more);
  LB_CHECK(r.request.path == "/api/jobs/7/log");
  LB_CHECK(r.request.query_param("from") == "42");
  LB_CHECK(r.request.query_param("limit") == "10");
  LB_CHECK(r.request.query_param("absent").empty());
}

// The bug the old one-recv() reader had by construction: a request is not
// whatever arrived in the first read.
LB_TEST(http_parse_asks_for_more_when_the_headers_are_incomplete) {
  const auto r = parse_http_request("GET /metrics HTTP/1.1\r\nHost: x", kCap);
  LB_CHECK(r.need_more);
  LB_CHECK(r.error_status == 0);
}

LB_TEST(http_parse_asks_for_more_when_the_body_is_incomplete) {
  const auto r =
      parse_http_request("POST /api/pipelines HTTP/1.1\r\nContent-Length: 10\r\n\r\nabc", kCap);
  LB_CHECK(r.need_more);
  LB_CHECK(r.error_status == 0);
}

LB_TEST(http_parse_reads_a_body_of_exactly_content_length) {
  const auto r = parse_http_request(
      "POST /api/pipelines HTTP/1.1\r\nContent-Length: 5\r\n\r\nhello", kCap);
  LB_REQUIRE(r.error_status == 0 && !r.need_more);
  LB_CHECK(r.request.body == "hello");
}

// Anything past Content-Length belongs to the next request on the connection,
// not to this one. Reading it as body is a request-smuggling primitive.
LB_TEST(http_parse_stops_the_body_at_content_length) {
  const auto r = parse_http_request(
      "POST /x HTTP/1.1\r\nContent-Length: 5\r\n\r\nhelloGET /admin HTTP/1.1\r\n\r\n", kCap);
  LB_REQUIRE(r.error_status == 0 && !r.need_more);
  LB_CHECK(r.request.body == "hello");
}

LB_TEST(http_parse_rejects_an_oversized_body_rather_than_buffering_it) {
  const auto r = parse_http_request("POST /x HTTP/1.1\r\nContent-Length: 99999\r\n\r\n", kCap);
  LB_CHECK(r.error_status == 413);
  LB_CHECK(!r.need_more);
}

// Patience is not a reason to keep buffering: a client can withhold the blank
// line forever.
LB_TEST(http_parse_bounds_headers_that_never_end) {
  const std::string endless = "GET / HTTP/1.1\r\n" + std::string(kCap + 100, 'x');
  const auto r = parse_http_request(endless, kCap);
  LB_CHECK(r.error_status == 413);
  LB_CHECK(!r.need_more);
}

LB_TEST(http_parse_rejects_a_malformed_request_line) {
  LB_CHECK(parse_http_request("GARBAGE\r\n\r\n", kCap).error_status == 400);
  LB_CHECK(parse_http_request("GET\r\n\r\n", kCap).error_status == 400);
  LB_CHECK(parse_http_request("GET  HTTP/1.1\r\n\r\n", kCap).error_status == 400);
}

LB_TEST(http_parse_rejects_a_content_length_that_is_not_a_number) {
  LB_CHECK(parse_http_request("POST /x HTTP/1.1\r\nContent-Length: 12abc\r\n\r\n", kCap)
               .error_status == 400);
  LB_CHECK(parse_http_request("POST /x HTTP/1.1\r\nContent-Length: -1\r\n\r\n", kCap)
               .error_status == 400);
}

// Not implemented, and not guessed at either — a chunked length is a number
// read out of bytes the client chose.
LB_TEST(http_parse_refuses_chunked_encoding_by_name) {
  const auto r =
      parse_http_request("POST /x HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n", kCap);
  LB_CHECK(r.error_status == 501);
}

LB_TEST(http_parse_answers_501_for_a_method_it_does_not_implement) {
  LB_CHECK(parse_http_request("TRACE / HTTP/1.1\r\n\r\n", kCap).error_status == 501);
  LB_CHECK(parse_http_request("CONNECT / HTTP/1.1\r\n\r\n", kCap).error_status == 501);
  // And the ones it does implement are accepted.
  for (const char* m : {"GET", "POST", "PUT", "DELETE", "HEAD"}) {
    const std::string req = std::string(m) + " / HTTP/1.1\r\n\r\n";
    LB_CHECK(parse_http_request(req, kCap).error_status == 0);
  }
}

LB_TEST(http_parse_uppercases_the_method) {
  const auto r = parse_http_request("post /x HTTP/1.1\r\nContent-Length: 0\r\n\r\n", kCap);
  LB_REQUIRE(r.error_status == 0);
  LB_CHECK(r.request.method == "POST");
}

// ---------------------------------------------------------------- token

LB_TEST(http_secret_comparison_is_exact) {
  LB_CHECK(secret_equals("abc", "abc"));
  LB_CHECK(secret_equals("", ""));
  LB_CHECK(!secret_equals("abc", "abd"));
  LB_CHECK(!secret_equals("abc", "ab"));
  LB_CHECK(!secret_equals("ab", "abc"));
  LB_CHECK(!secret_equals("", "a"));
  // Embedded NULs are compared, not treated as terminators.
  LB_CHECK(!secret_equals(std::string_view("a\0b", 3), std::string_view("a\0c", 3)));
  LB_CHECK(secret_equals(std::string_view("a\0b", 3), std::string_view("a\0b", 3)));
}

// ---------------------------------------------------------------- server

LB_TEST(http_server_serves_a_get_and_reports_its_bound_port) {
  AdminServer::Options opts;
  opts.port = 0;  // any free port
  auto server = AdminServer::start(opts, echo_handler());
  LB_REQUIRE(server.has_value());
  LB_REQUIRE(server->port() != 0);

  const auto res = request(server->port(), "GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n");
  LB_CHECK(status_of(res) == 200);
  LB_CHECK(body_of(res) == "ok\n");
  LB_CHECK(res.find("Content-Length: 3") != std::string::npos);
}

// The whole reason the reader loops. Sent in two writes with a real pause, so
// the first recv() genuinely cannot contain the body.
LB_TEST(http_server_reassembles_a_request_split_across_two_packets) {
  AdminServer::Options opts;
  opts.port = 0;
  auto server = AdminServer::start(opts, echo_handler());
  LB_REQUIRE(server.has_value());

  const std::string head = "POST /api/pipelines HTTP/1.1\r\nContent-Length: 11\r\n\r\nhel";
  const std::string tail = "lo world";
  const auto res = request(server->port(), head, tail, std::chrono::milliseconds(60));
  LB_CHECK(status_of(res) == 200);
  LB_CHECK(body_of(res) == "POST /api/pipelines q= body=hello world");
}

LB_TEST(http_server_answers_413_for_a_body_over_the_cap) {
  AdminServer::Options opts;
  opts.port = 0;
  opts.max_body_bytes = 64;
  auto server = AdminServer::start(opts, echo_handler());
  LB_REQUIRE(server.has_value());

  const auto res =
      request(server->port(), "POST /api/pipelines HTTP/1.1\r\nContent-Length: 5000\r\n\r\n");
  LB_CHECK(status_of(res) == 413);
}

LB_TEST(http_server_lets_the_handler_choose_the_status_and_content_type) {
  AdminServer::Options opts;
  opts.port = 0;
  auto server = AdminServer::start(opts, [](const HttpServerRequest&) {
    return HttpServerResponse::json(404, R"({"error":"no such pipeline"})");
  });
  LB_REQUIRE(server.has_value());

  const auto res = request(server->port(), "GET /api/pipelines/9 HTTP/1.1\r\n\r\n");
  // An error is a status now, not an empty body — the old contract could not
  // express "404 with an explanation" at all.
  LB_CHECK(status_of(res) == 404);
  LB_CHECK(res.find("Content-Type: application/json") != std::string::npos);
  LB_CHECK(body_of(res) == R"({"error":"no such pipeline"})");
}

LB_TEST(http_server_sends_no_body_for_head) {
  AdminServer::Options opts;
  opts.port = 0;
  auto server = AdminServer::start(opts, echo_handler());
  LB_REQUIRE(server.has_value());

  const auto res = request(server->port(), "HEAD /healthz HTTP/1.1\r\n\r\n");
  LB_CHECK(status_of(res) == 200);
  LB_CHECK(body_of(res).empty());
}

LB_TEST(http_server_survives_a_client_that_connects_and_says_nothing) {
  AdminServer::Options opts;
  opts.port = 0;
  opts.io_timeout_seconds = 1;
  auto server = AdminServer::start(opts, echo_handler());
  LB_REQUIRE(server.has_value());
  const std::uint16_t port = server->port();

  // Connect, send nothing, and leave. Serially accepted, so if this wedged the
  // loop the next request could never be served.
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  LB_REQUIRE(fd >= 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  LB_CHECK(::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) == 0);

  const auto res = request(port, "GET /healthz HTTP/1.1\r\n\r\n");
  ::close(fd);
  LB_CHECK(status_of(res) == 200);
  LB_CHECK(body_of(res) == "ok\n");
}

// ---------------------------------------------------------------- exposure

// An API that starts processes does not get to be open by default. This must
// fail before a socket exists, not warn after one does.
LB_TEST(http_server_refuses_a_public_bind_with_no_token) {
  AdminServer::Options opts;
  opts.port = 0;
  opts.bind_address = "0.0.0.0";
  auto server = AdminServer::start(opts, echo_handler());
  LB_REQUIRE(!server.has_value());
  LB_CHECK(server.error().cls == ErrorClass::config);
  LB_CHECK(server.error().message.find("without a token") != std::string::npos);
}

LB_TEST(http_server_allows_a_public_bind_once_a_token_is_set) {
  AdminServer::Options opts;
  opts.port = 0;
  opts.bind_address = "0.0.0.0";
  opts.token = "s3cret";
  auto server = AdminServer::start(opts, echo_handler());
  LB_REQUIRE(server.has_value());
  LB_CHECK(server->port() != 0);
}

LB_TEST(http_server_requires_the_token_on_api_paths) {
  AdminServer::Options opts;
  opts.port = 0;
  opts.token = "s3cret";
  auto server = AdminServer::start(opts, echo_handler());
  LB_REQUIRE(server.has_value());

  const auto denied = request(server->port(), "GET /api/jobs HTTP/1.1\r\n\r\n");
  LB_CHECK(status_of(denied) == 401);
  LB_CHECK(denied.find("WWW-Authenticate: Token") != std::string::npos);

  const auto wrong = request(
      server->port(), "GET /api/jobs HTTP/1.1\r\nX-LightBytes-Token: wrong\r\n\r\n");
  LB_CHECK(status_of(wrong) == 401);

  const auto allowed = request(
      server->port(), "GET /api/jobs HTTP/1.1\r\nX-LightBytes-Token: s3cret\r\n\r\n");
  LB_CHECK(status_of(allowed) == 200);
}

// A health check that needs a credential is a health check that fails for the
// wrong reason, and a Prometheus scrape config is not where a secret belongs.
LB_TEST(http_server_leaves_healthz_and_metrics_open_when_a_token_is_set) {
  AdminServer::Options opts;
  opts.port = 0;
  opts.token = "s3cret";
  auto server = AdminServer::start(opts, [](const HttpServerRequest& req) {
    if (req.path == "/healthz") return HttpServerResponse::text(200, "ok\n");
    if (req.path == "/metrics") {
      return HttpServerResponse{200, "text/plain; version=0.0.4", "lb_up 1\n", {}};
    }
    return HttpServerResponse::text(404, "no such endpoint\n");
  });
  LB_REQUIRE(server.has_value());

  LB_CHECK(status_of(request(server->port(), "GET /healthz HTTP/1.1\r\n\r\n")) == 200);
  const auto metrics = request(server->port(), "GET /metrics HTTP/1.1\r\n\r\n");
  LB_CHECK(status_of(metrics) == 200);
  // The exposition content type is a shipped contract; Prometheus reads it.
  LB_CHECK(metrics.find("Content-Type: text/plain; version=0.0.4") != std::string::npos);
}
