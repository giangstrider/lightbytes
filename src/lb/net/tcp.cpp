#include "lb/net/tcp.hpp"

#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <sys/socket.h>
#include <unistd.h>

#include <fcntl.h>

#include <cerrno>
#include <cstring>

namespace lb::net {
namespace {

Error errno_error(ErrorClass cls, std::string_view what) {
  return Error{cls, std::string(what) + ": " + std::strerror(errno)};
}

}  // namespace

std::expected<void, Error> Stream::read_exact(std::span<std::byte> out) {
  std::size_t filled = 0;
  while (filled < out.size()) {
    auto n = read_some(out.subspan(filled));
    if (!n) return std::unexpected(n.error());
    if (*n == 0) {
      // The peer closed with bytes still owed. Callers always know the count from a
      // length prefix, so this is a truncated message, never a normal end.
      return std::unexpected(Error{ErrorClass::source_connectivity,
                                   "connection closed with " +
                                       std::to_string(out.size() - filled) +
                                       " byte(s) still expected"});
    }
    filled += *n;
  }
  return {};
}

std::expected<std::unique_ptr<TcpStream>, Error> TcpStream::connect(
    std::string_view host, std::uint16_t port, std::chrono::milliseconds timeout,
    ErrorClass error_class) {
  const std::string host_str(host);
  const std::string port_str = std::to_string(port);

  addrinfo hints{};
  hints.ai_family = AF_UNSPEC;  // IPv4 or IPv6, whichever resolves
  hints.ai_socktype = SOCK_STREAM;
  addrinfo* result = nullptr;
  if (const int rc = ::getaddrinfo(host_str.c_str(), port_str.c_str(), &hints, &result);
      rc != 0) {
    return std::unexpected(Error{error_class, "cannot resolve " + host_str + ": " +
                                                  ::gai_strerror(rc)});
  }

  Error last{error_class, "no address for " + host_str};
  for (addrinfo* ai = result; ai != nullptr; ai = ai->ai_next) {
    const int fd = ::socket(ai->ai_family, ai->ai_socktype, ai->ai_protocol);
    if (fd < 0) {
      last = errno_error(error_class, "socket");
      continue;
    }
    // Connect with a deadline rather than the kernel's default, which can be
    // minutes: a source that is unreachable should say so quickly.
    int flags = ::fcntl(fd, F_GETFL, 0);
    ::fcntl(fd, F_SETFL, flags | O_NONBLOCK);
    int rc = ::connect(fd, ai->ai_addr, ai->ai_addrlen);
    if (rc != 0 && errno == EINPROGRESS) {
      pollfd pfd{.fd = fd, .events = POLLOUT, .revents = 0};
      const int ready = ::poll(&pfd, 1, static_cast<int>(timeout.count()));
      if (ready == 1) {
        int err = 0;
        socklen_t len = sizeof(err);
        ::getsockopt(fd, SOL_SOCKET, SO_ERROR, &err, &len);
        if (err == 0) {
          rc = 0;
        } else {
          errno = err;
          rc = -1;
        }
      } else {
        errno = ready == 0 ? ETIMEDOUT : errno;
        rc = -1;
      }
    }
    if (rc != 0) {
      last = errno_error(error_class, "connect to " + host_str);
      ::close(fd);
      continue;
    }
    ::fcntl(fd, F_SETFL, flags);  // back to blocking for the protocol code
    // Replication is latency-sensitive and its writes are already batched, so
    // Nagle only adds delay.
    int one = 1;
    ::setsockopt(fd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
    ::freeaddrinfo(result);
    return std::unique_ptr<TcpStream>(new TcpStream(fd, error_class));
  }
  ::freeaddrinfo(result);
  return std::unexpected(last);
}

TcpStream::~TcpStream() { close(); }

int TcpStream::release() {
  const int fd = fd_;
  fd_ = -1;
  return fd;
}

void TcpStream::close() {
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
}

std::expected<std::size_t, Error> TcpStream::read_some(std::span<std::byte> out) {
  if (fd_ < 0) return std::unexpected(Error{cls_, "read on a closed socket"});
  while (true) {
    const auto n = ::recv(fd_, out.data(), out.size(), 0);
    if (n >= 0) return static_cast<std::size_t>(n);
    if (errno == EINTR) continue;  // a signal, not a failure
    return std::unexpected(errno_error(cls_, "recv"));
  }
}

std::expected<bool, Error> TcpStream::wait_readable(std::chrono::milliseconds timeout) {
  if (fd_ < 0) return std::unexpected(Error{cls_, "wait on a closed socket"});
  pollfd pfd{.fd = fd_, .events = POLLIN, .revents = 0};
  while (true) {
    const int ready = ::poll(&pfd, 1, static_cast<int>(timeout.count()));
    if (ready > 0) return true;
    if (ready == 0) return false;
    if (errno == EINTR) continue;
    return std::unexpected(errno_error(cls_, "poll"));
  }
}

std::expected<void, Error> TcpStream::write_all(std::string_view data) {
  if (fd_ < 0) return std::unexpected(Error{cls_, "write on a closed socket"});
  std::size_t sent = 0;
  while (sent < data.size()) {
    const auto n = ::send(fd_, data.data() + sent, data.size() - sent, 0);
    if (n > 0) {
      sent += static_cast<std::size_t>(n);
      continue;
    }
    if (n < 0 && errno == EINTR) continue;
    return std::unexpected(errno_error(cls_, "send"));
  }
  return {};
}

}  // namespace lb::net
