#pragma once

#include <chrono>
#include <cstddef>
#include <expected>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <cstdint>

#include "lb/error.hpp"

namespace lb::net {

// A byte stream.
//
// Exists so a protocol implementation is written once against bytes and then runs
// either in the clear or under TLS. MySQL needs exactly that: the connection starts
// as plaintext, the server's greeting is read, and only then is the same socket
// upgraded — so the protocol code cannot be written against one or the other.
class Stream {
 public:
  virtual ~Stream() = default;

  // Reads at least one byte. Returns 0 only at a clean end of stream.
  virtual std::expected<std::size_t, Error> read_some(std::span<std::byte> out) = 0;

  // Waits until a read would not block, or the deadline passes. False means the
  // deadline passed with nothing to read.
  //
  // Needed because a source must honour the poll timeout it is given: the pipeline's
  // flush timer, idle-watermark advance and caught-up check all live between polls, so
  // a source that blocks indefinitely stops all three.
  virtual std::expected<bool, Error> wait_readable(std::chrono::milliseconds timeout) = 0;
  virtual std::expected<void, Error> write_all(std::string_view data) = 0;
  virtual void close() = 0;

  // Fills `out` completely. A short read before the end is an error, because every
  // caller here knows how many bytes it is owed from a length prefix.
  std::expected<void, Error> read_exact(std::span<std::byte> out);
};

// Plain TCP over IPv4/IPv6, resolved by name.
class TcpStream final : public Stream {
 public:
  static std::expected<std::unique_ptr<TcpStream>, Error> connect(
      std::string_view host, std::uint16_t port,
      std::chrono::milliseconds timeout = std::chrono::seconds(10),
      ErrorClass error_class = ErrorClass::source_connectivity);

  ~TcpStream() override;
  TcpStream(const TcpStream&) = delete;
  TcpStream& operator=(const TcpStream&) = delete;

  std::expected<std::size_t, Error> read_some(std::span<std::byte> out) override;
  std::expected<void, Error> write_all(std::string_view data) override;
  std::expected<bool, Error> wait_readable(std::chrono::milliseconds timeout) override;
  void close() override;

  int fd() const { return fd_; }
  // Releases the descriptor to a caller that will own it — used when TLS takes
  // over the same connection.
  int release();

 private:
  TcpStream(int fd, ErrorClass cls) : fd_(fd), cls_(cls) {}

  int fd_ = -1;
  ErrorClass cls_ = ErrorClass::source_connectivity;
};

}  // namespace lb::net
