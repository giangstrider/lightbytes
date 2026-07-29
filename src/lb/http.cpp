#include "lb/http.hpp"

#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/time.h>
#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstring>

namespace lb {

namespace {

std::string_view reason_phrase(int status) {
  switch (status) {
    case 200: return "OK";
    case 201: return "Created";
    case 204: return "No Content";
    case 400: return "Bad Request";
    case 401: return "Unauthorized";
    case 403: return "Forbidden";
    case 404: return "Not Found";
    case 405: return "Method Not Allowed";
    case 408: return "Request Timeout";
    case 409: return "Conflict";
    case 413: return "Content Too Large";
    case 500: return "Internal Server Error";
    case 501: return "Not Implemented";
    case 503: return "Service Unavailable";
    default: return "Status";
  }
}

std::string serialise(const HttpServerResponse& r) {
  std::string out = "HTTP/1.1 " + std::to_string(r.status) + " " +
                    std::string(reason_phrase(r.status)) + "\r\n";
  out += "Content-Type: " + r.content_type + "\r\n";
  out += "Content-Length: " + std::to_string(r.body.size()) + "\r\n";
  // This surface exposes replication internals and, now, buttons that start
  // processes. Nothing here should ever be sniffed into a different type.
  out += "X-Content-Type-Options: nosniff\r\n";
  for (const auto& h : r.extra_headers) out += h + "\r\n";
  out += "Connection: close\r\n\r\n";
  out += r.body;
  return out;
}

std::string lower(std::string_view s) {
  std::string out(s);
  std::transform(out.begin(), out.end(), out.begin(),
                 [](unsigned char c) { return static_cast<char>(std::tolower(c)); });
  return out;
}

std::string upper(std::string_view s) {
  std::string out(s);
  std::transform(out.begin(), out.end(), out.begin(),
                 [](unsigned char c) { return static_cast<char>(std::toupper(c)); });
  return out;
}

std::string_view trim(std::string_view s) {
  while (!s.empty() && (s.front() == ' ' || s.front() == '\t')) s.remove_prefix(1);
  while (!s.empty() && (s.back() == ' ' || s.back() == '\t' || s.back() == '\r')) {
    s.remove_suffix(1);
  }
  return s;
}

bool is_loopback(const std::string& addr) {
  return addr == "127.0.0.1" || addr == "localhost";
}

}  // namespace

std::string HttpServerRequest::header(std::string_view lowercase_name) const {
  const auto it = headers.find(std::string(lowercase_name));
  return it == headers.end() ? std::string{} : it->second;
}

std::string HttpServerRequest::query_param(std::string_view key) const {
  std::string_view q = query;
  while (!q.empty()) {
    const auto amp = q.find('&');
    const std::string_view pair = q.substr(0, amp);
    q = amp == std::string_view::npos ? std::string_view{} : q.substr(amp + 1);
    const auto eq = pair.find('=');
    if (eq == std::string_view::npos) continue;
    if (pair.substr(0, eq) == key) return std::string(pair.substr(eq + 1));
  }
  return {};
}

HttpServerResponse HttpServerResponse::text(int status, std::string body) {
  return HttpServerResponse{status, "text/plain; charset=utf-8", std::move(body), {}};
}

HttpServerResponse HttpServerResponse::json(int status, std::string body) {
  return HttpServerResponse{status, "application/json", std::move(body), {}};
}

HttpServerResponse HttpServerResponse::html(std::string body) {
  return HttpServerResponse{200, "text/html; charset=utf-8", std::move(body), {}};
}

bool secret_equals(std::string_view a, std::string_view b) {
  // Every byte is compared regardless of where the first difference falls, and
  // the length difference folds into the same accumulator — returning early on
  // a length mismatch would leak the length just as surely as returning early
  // on a byte mismatch leaks the prefix.
  unsigned char diff = a.size() == b.size() ? 0 : 1;
  const std::size_t n = std::max(a.size(), b.size());
  for (std::size_t i = 0; i < n; ++i) {
    const unsigned char ca = i < a.size() ? static_cast<unsigned char>(a[i]) : 0;
    const unsigned char cb = i < b.size() ? static_cast<unsigned char>(b[i]) : 0;
    diff |= static_cast<unsigned char>(ca ^ cb);
  }
  return diff == 0;
}

HttpParseResult parse_http_request(std::string_view buffer, std::size_t max_body_bytes) {
  HttpParseResult out;

  const auto header_end = buffer.find("\r\n\r\n");
  if (header_end == std::string_view::npos) {
    // Not complete yet — but bound it. A client that streams header bytes
    // forever and never sends the blank line would otherwise grow this without
    // limit, which is a denial of service written as patience.
    if (buffer.size() > max_body_bytes) {
      out.error_status = 413;
      return out;
    }
    out.need_more = true;
    return out;
  }

  const std::string_view head = buffer.substr(0, header_end);
  const auto line_end = head.find("\r\n");
  const std::string_view request_line = head.substr(0, line_end);
  std::string_view rest =
      line_end == std::string_view::npos ? std::string_view{} : head.substr(line_end + 2);

  const auto sp1 = request_line.find(' ');
  if (sp1 == std::string_view::npos) {
    out.error_status = 400;
    return out;
  }
  const auto sp2 = request_line.find(' ', sp1 + 1);
  if (sp2 == std::string_view::npos) {
    out.error_status = 400;
    return out;
  }

  out.request.method = upper(request_line.substr(0, sp1));
  const std::string_view target = request_line.substr(sp1 + 1, sp2 - sp1 - 1);
  if (target.empty()) {
    out.error_status = 400;
    return out;
  }
  if (const auto q = target.find('?'); q != std::string_view::npos) {
    out.request.path = std::string(target.substr(0, q));
    out.request.query = std::string(target.substr(q + 1));
  } else {
    out.request.path = std::string(target);
  }

  while (!rest.empty()) {
    const auto eol = rest.find("\r\n");
    const std::string_view line = rest.substr(0, eol);
    rest = eol == std::string_view::npos ? std::string_view{} : rest.substr(eol + 2);
    const auto colon = line.find(':');
    if (colon == std::string_view::npos) continue;  // tolerate junk rather than reject
    out.request.headers[lower(trim(line.substr(0, colon)))] =
        std::string(trim(line.substr(colon + 1)));
  }

  // Only the methods this surface implements. 501 rather than 404 keeps "no
  // such endpoint" and "cannot do that at all" apart, which is the difference
  // between a typo and a client written against a different API.
  if (out.request.method != "GET" && out.request.method != "POST" &&
      out.request.method != "PUT" && out.request.method != "DELETE" &&
      out.request.method != "HEAD") {
    out.error_status = 501;
    return out;
  }

  // Chunked bodies are not implemented, and guessing at one means reading a
  // length out of bytes the client chose. Say so rather than improvise.
  if (const auto it = out.request.headers.find("transfer-encoding");
      it != out.request.headers.end() && lower(it->second) != "identity") {
    out.error_status = 501;
    return out;
  }

  std::size_t content_length = 0;
  if (const auto it = out.request.headers.find("content-length");
      it != out.request.headers.end()) {
    const std::string& v = it->second;
    const auto res = std::from_chars(v.data(), v.data() + v.size(), content_length);
    if (res.ec != std::errc{} || res.ptr != v.data() + v.size()) {
      out.error_status = 400;
      return out;
    }
    if (content_length > max_body_bytes) {
      out.error_status = 413;
      return out;
    }
  }

  const std::size_t body_start = header_end + 4;
  const std::size_t available = buffer.size() - body_start;
  if (available < content_length) {
    out.need_more = true;
    return out;
  }
  out.request.body = std::string(buffer.substr(body_start, content_length));
  return out;
}

std::expected<AdminServer, Error> AdminServer::start(const Options& opts, Handler handler) {
  // Refused before the socket exists, not warned about after. This API starts
  // processes, so an unauthenticated non-loopback listener is not a
  // configuration to caution against — it is one that must not come into being.
  if (!is_loopback(opts.bind_address) && opts.token.empty()) {
    return std::unexpected(Error{
        ErrorClass::config,
        "refusing to listen on " + opts.bind_address +
            " without a token: this API can start processes. Set one (LB_CONTROL_TOKEN), "
            "or leave the listener on 127.0.0.1 and reach it through an SSH tunnel"});
  }

  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return std::unexpected(
        Error{ErrorClass::internal, std::string("socket: ") + std::strerror(errno)});
  }
  int one = 1;
  ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
  // Close-on-exec, or every job `serve` spawns inherits this listening socket.
  // The port then stays bound for as long as any child lives — so a `serve`
  // that is killed and restarted cannot rebind, and reports "address already in
  // use" while pointing at nothing an operator can find. SO_REUSEADDR does not
  // help: the socket is not lingering, it is genuinely still open in the child.
  // Found by the control rig's kill-and-restart phase.
  if (const int flags = ::fcntl(fd, F_GETFD); flags >= 0) {
    ::fcntl(fd, F_SETFD, flags | FD_CLOEXEC);
  }

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(opts.port);
  if (is_loopback(opts.bind_address)) {
    // Loopback only: the admin surface exposes replication internals and must
    // not be reachable from the network by default.
    addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  } else if (opts.bind_address == "0.0.0.0" || opts.bind_address == "*") {
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
  } else if (::inet_pton(AF_INET, opts.bind_address.c_str(), &addr.sin_addr) != 1) {
    ::close(fd);
    return std::unexpected(Error{ErrorClass::config, "not an IPv4 address: " + opts.bind_address});
  }

  if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    const std::string err = std::strerror(errno);
    ::close(fd);
    return std::unexpected(Error{ErrorClass::config, "cannot bind " + opts.bind_address + ":" +
                                                         std::to_string(opts.port) + ": " + err});
  }
  if (::listen(fd, 16) != 0) {
    const std::string err = std::strerror(errno);
    ::close(fd);
    return std::unexpected(Error{ErrorClass::internal, "listen: " + err});
  }

  // Read the port back: 0 means "any free one", which is how the tests avoid
  // colliding with a real deployment or with each other.
  sockaddr_in bound{};
  socklen_t bound_len = sizeof(bound);
  std::uint16_t actual_port = opts.port;
  if (::getsockname(fd, reinterpret_cast<sockaddr*>(&bound), &bound_len) == 0) {
    actual_port = ntohs(bound.sin_port);
  }

  AdminServer server;
  server.listen_fd_ = fd;
  server.port_ = actual_port;
  server.stopping_ = std::make_shared<std::atomic<bool>>(false);

  auto stopping = server.stopping_;
  server.thread_ = std::thread([fd, stopping, opts, handler = std::move(handler)]() {
    while (!stopping->load(std::memory_order_relaxed)) {
      pollfd pfd{.fd = fd, .events = POLLIN, .revents = 0};
      const int rc = ::poll(&pfd, 1, 200);  // wake regularly to observe stop
      if (rc <= 0) continue;

      const int client = ::accept(fd, nullptr, nullptr);
      if (client < 0) continue;
      // Same reason as the listening socket: a job spawned while a request is
      // in flight must not inherit the connection serving it.
      if (const int cflags = ::fcntl(client, F_GETFD); cflags >= 0) {
        ::fcntl(client, F_SETFD, cflags | FD_CLOEXEC);
      }

      // The accept loop is serial, so a client that connects and then says
      // nothing would otherwise hold the whole surface — including /metrics,
      // which is how an operator would notice something was wrong.
      timeval tv{.tv_sec = opts.io_timeout_seconds, .tv_usec = 0};
      ::setsockopt(client, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
      ::setsockopt(client, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

      // Read until the request is complete, not until the first read returns.
      // A POSTed config arrives in as many segments as the network chooses, and
      // one recv() has never been a message boundary.
      std::string buffer;
      HttpParseResult parsed;
      for (;;) {
        parsed = parse_http_request(buffer, opts.max_body_bytes);
        if (!parsed.need_more) break;
        char chunk[4096];
        const ssize_t n = ::recv(client, chunk, sizeof(chunk), 0);
        if (n <= 0) {  // EOF, timeout or error, with the request still partial
          parsed.error_status = buffer.empty() ? 400 : 408;
          break;
        }
        buffer.append(chunk, static_cast<std::size_t>(n));
      }

      HttpServerResponse response;
      if (parsed.error_status != 0) {
        response = HttpServerResponse::text(
            parsed.error_status, std::string(reason_phrase(parsed.error_status)) + "\n");
      } else if (!opts.token.empty() && parsed.request.path.starts_with("/api/") &&
                 !secret_equals(parsed.request.header("x-lightbytes-token"), opts.token)) {
        // /healthz and /metrics stay open even with a token set: a health check
        // that needs a credential is one that fails for the wrong reason, and a
        // Prometheus scrape config is not where a secret belongs.
        response = HttpServerResponse::text(401, "unauthorized\n");
        response.extra_headers.emplace_back("WWW-Authenticate: Token");
      } else {
        response = handler(parsed.request);
      }

      // HEAD is GET without a body. Sending one is a protocol violation that
      // some clients answer by waiting for bytes that will never be framed.
      if (parsed.error_status == 0 && parsed.request.method == "HEAD") response.body.clear();

      const std::string out = serialise(response);
      std::size_t sent = 0;
      while (sent < out.size()) {
        const ssize_t n = ::send(client, out.data() + sent, out.size() - sent, 0);
        if (n <= 0) break;
        sent += static_cast<std::size_t>(n);
      }
      ::close(client);
    }
  });

  return server;
}

AdminServer::AdminServer(AdminServer&& o) noexcept
    : listen_fd_(o.listen_fd_),
      port_(o.port_),
      thread_(std::move(o.thread_)),
      stopping_(std::move(o.stopping_)) {
  o.listen_fd_ = -1;
}

AdminServer& AdminServer::operator=(AdminServer&& o) noexcept {
  if (this != &o) {
    stop();
    listen_fd_ = o.listen_fd_;
    port_ = o.port_;
    thread_ = std::move(o.thread_);
    stopping_ = std::move(o.stopping_);
    o.listen_fd_ = -1;
  }
  return *this;
}

AdminServer::~AdminServer() { stop(); }

void AdminServer::stop() {
  if (stopping_) stopping_->store(true, std::memory_order_relaxed);
  if (thread_.joinable()) thread_.join();
  if (listen_fd_ >= 0) {
    ::close(listen_fd_);
    listen_fd_ = -1;
  }
}

}  // namespace lb
