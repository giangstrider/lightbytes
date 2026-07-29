#pragma once

#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include "lb/net/tcp.hpp"

namespace lb::net {

// How much the client insists on.
enum class TlsMode {
  disabled,     // never upgrade
  preferred,    // upgrade if the server offers it, carry on if not
  required,     // upgrade, but do not check the certificate
  verify_ca,    // upgrade and require a trusted chain
  verify_full,  // upgrade, require a trusted chain, and check the hostname
};

std::string_view to_string(TlsMode mode);
// Parses a config value; nullopt when it names nothing.
std::optional<TlsMode> parse_tls_mode(std::string_view text);

// TLS over an already-connected socket.
//
// Taking over a live descriptor rather than dialling is what MySQL needs: the
// greeting arrives in the clear, and only then does the same connection upgrade.
class TlsStream final : public Stream {
 public:
  // Consumes `tcp` — on success it owns the descriptor, and on failure the socket
  // is closed, because a half-upgraded connection is not usable for anything.
  static std::expected<std::unique_ptr<TlsStream>, Error> wrap(
      std::unique_ptr<TcpStream> tcp, TlsMode mode, std::string_view hostname,
      std::string_view ca_file = {}, ErrorClass error_class = ErrorClass::source_connectivity);

  ~TlsStream() override;
  TlsStream(const TlsStream&) = delete;
  TlsStream& operator=(const TlsStream&) = delete;

  std::expected<std::size_t, Error> read_some(std::span<std::byte> out) override;
  std::expected<void, Error> write_all(std::string_view data) override;
  std::expected<bool, Error> wait_readable(std::chrono::milliseconds timeout) override;
  void close() override;

  // The negotiated protocol and cipher, for `--verbose` and `check`.
  std::string describe() const;

 private:
  TlsStream(void* ctx, void* ssl, int fd, ErrorClass cls)
      : ctx_(ctx), ssl_(ssl), fd_(fd), cls_(cls) {}

  void* ctx_ = nullptr;  // SSL_CTX*
  void* ssl_ = nullptr;  // SSL*
  int fd_ = -1;
  ErrorClass cls_ = ErrorClass::source_connectivity;
};

}  // namespace lb::net
