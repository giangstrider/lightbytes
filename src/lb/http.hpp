#pragma once

#include <atomic>
#include <cstdint>
#include <expected>
#include <functional>
#include <memory>
#include <string>
#include <thread>

#include "lb/error.hpp"

namespace lb {

// Minimal HTTP/1.1 listener for the admin surface (DESIGN §12): /metrics,
// /healthz. Deliberately tiny — this serves a handful of local scrapes, not
// user traffic, so a dependency-free blocking accept loop on one thread is the
// right size. It never touches the data path.
class AdminServer {
 public:
  using Handler = std::function<std::string(std::string_view path)>;

  // Binds and starts serving on 127.0.0.1:port. Port 7644 by default:
  // 9090 collides with Prometheus itself.
  static std::expected<AdminServer, Error> start(std::uint16_t port, Handler handler);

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

}  // namespace lb
