#include "lb/http.hpp"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <cstring>

namespace lb {

namespace {

std::string response(int code, std::string_view status, std::string_view content_type,
                     std::string_view body) {
  return "HTTP/1.1 " + std::to_string(code) + " " + std::string(status) +
         "\r\nContent-Type: " + std::string(content_type) +
         "\r\nContent-Length: " + std::to_string(body.size()) +
         "\r\nConnection: close\r\n\r\n" + std::string(body);
}

}  // namespace

std::expected<AdminServer, Error> AdminServer::start(std::uint16_t port, Handler handler) {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return std::unexpected(
        Error{ErrorClass::internal, std::string("socket: ") + std::strerror(errno)});
  }
  int one = 1;
  ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);
  // Loopback only: the admin surface exposes replication internals and must
  // not be reachable from the network by default.
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);

  if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    const std::string err = std::strerror(errno);
    ::close(fd);
    return std::unexpected(Error{ErrorClass::config,
                                 "cannot bind 127.0.0.1:" + std::to_string(port) + ": " + err});
  }
  if (::listen(fd, 16) != 0) {
    const std::string err = std::strerror(errno);
    ::close(fd);
    return std::unexpected(Error{ErrorClass::internal, "listen: " + err});
  }

  AdminServer server;
  server.listen_fd_ = fd;
  server.port_ = port;
  server.stopping_ = std::make_shared<std::atomic<bool>>(false);

  auto stopping = server.stopping_;
  server.thread_ = std::thread([fd, stopping, handler = std::move(handler)]() {
    while (!stopping->load(std::memory_order_relaxed)) {
      pollfd pfd{.fd = fd, .events = POLLIN, .revents = 0};
      const int rc = ::poll(&pfd, 1, 200);  // wake regularly to observe stop
      if (rc <= 0) continue;

      const int client = ::accept(fd, nullptr, nullptr);
      if (client < 0) continue;

      char buf[2048];
      const ssize_t n = ::recv(client, buf, sizeof(buf) - 1, 0);
      std::string out;
      if (n <= 0) {
        out = response(400, "Bad Request", "text/plain", "");
      } else {
        buf[n] = '\0';
        // "GET /path HTTP/1.1" — only the path matters here.
        std::string_view request(buf, static_cast<std::size_t>(n));
        const auto sp1 = request.find(' ');
        const auto sp2 = sp1 == std::string_view::npos ? sp1 : request.find(' ', sp1 + 1);
        std::string_view path =
            (sp1 == std::string_view::npos || sp2 == std::string_view::npos)
                ? std::string_view{"/"}
                : request.substr(sp1 + 1, sp2 - sp1 - 1);
        const std::string body = handler(path);
        if (body.empty()) {
          out = response(404, "Not Found", "text/plain", "no such endpoint\n");
        } else {
          out = response(200, "OK", "text/plain; version=0.0.4", body);
        }
      }
      ::send(client, out.data(), out.size(), 0);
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
