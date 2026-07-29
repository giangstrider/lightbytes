#include "lb/net/tls.hpp"

#include <openssl/err.h>
#include <openssl/ssl.h>
#include <openssl/x509v3.h>

#include <poll.h>
#include <unistd.h>

#include <cerrno>

namespace lb::net {
namespace {

std::string openssl_error() {
  std::string out;
  while (const unsigned long code = ERR_get_error()) {
    char buf[256];
    ERR_error_string_n(code, buf, sizeof(buf));
    if (!out.empty()) out += "; ";
    out += buf;
  }
  return out.empty() ? "unknown TLS error" : out;
}

}  // namespace

std::string_view to_string(TlsMode mode) {
  switch (mode) {
    case TlsMode::disabled: return "disabled";
    case TlsMode::preferred: return "preferred";
    case TlsMode::required: return "required";
    case TlsMode::verify_ca: return "verify-ca";
    case TlsMode::verify_full: return "verify-full";
  }
  return "unknown";
}

std::optional<TlsMode> parse_tls_mode(std::string_view text) {
  if (text == "disabled" || text == "off") return TlsMode::disabled;
  if (text == "preferred") return TlsMode::preferred;
  if (text == "required") return TlsMode::required;
  if (text == "verify-ca") return TlsMode::verify_ca;
  if (text == "verify-full") return TlsMode::verify_full;
  return std::nullopt;
}

std::expected<std::unique_ptr<TlsStream>, Error> TlsStream::wrap(
    std::unique_ptr<TcpStream> tcp, TlsMode mode, std::string_view hostname,
    std::string_view ca_file, ErrorClass error_class) {
  if (mode == TlsMode::disabled) {
    return std::unexpected(Error{error_class, "TLS upgrade requested with tls = disabled"});
  }
  const int fd = tcp->release();  // this object owns the descriptor from here on

  SSL_CTX* ctx = SSL_CTX_new(TLS_client_method());
  if (ctx == nullptr) {
    ::close(fd);
    return std::unexpected(Error{error_class, "cannot create a TLS context: " + openssl_error()});
  }
  // Anything below 1.2 is broken in ways that are not worth supporting.
  SSL_CTX_set_min_proto_version(ctx, TLS1_2_VERSION);

  const bool verify = mode == TlsMode::verify_ca || mode == TlsMode::verify_full;
  if (verify) {
    if (!ca_file.empty()) {
      if (SSL_CTX_load_verify_locations(ctx, std::string(ca_file).c_str(), nullptr) != 1) {
        SSL_CTX_free(ctx);
        ::close(fd);
        return std::unexpected(Error{ErrorClass::config, "cannot read the CA file '" +
                                                             std::string(ca_file) +
                                                             "': " + openssl_error()});
      }
    } else if (SSL_CTX_set_default_verify_paths(ctx) != 1) {
      SSL_CTX_free(ctx);
      ::close(fd);
      return std::unexpected(Error{error_class,
                                   "no CA trust store available for tls = " +
                                       std::string(to_string(mode)) + ": " + openssl_error()});
    }
    SSL_CTX_set_verify(ctx, SSL_VERIFY_PEER, nullptr);
  } else {
    // `required` encrypts without authenticating, which stops passive capture but
    // not an active attacker. That is a deliberate, named choice, not a default:
    // `verify_full` is what a production config should say.
    SSL_CTX_set_verify(ctx, SSL_VERIFY_NONE, nullptr);
  }

  SSL* ssl = SSL_new(ctx);
  if (ssl == nullptr) {
    SSL_CTX_free(ctx);
    ::close(fd);
    return std::unexpected(Error{error_class, "cannot create a TLS session: " + openssl_error()});
  }
  const std::string host(hostname);
  // SNI, so a server hosting several names presents the right certificate.
  SSL_set_tlsext_host_name(ssl, host.c_str());
  if (mode == TlsMode::verify_full) {
    // Hostname checking is separate from chain verification: without this, any
    // certificate a trusted CA ever issued would be accepted for this host.
    SSL_set1_host(ssl, host.c_str());
  }
  SSL_set_fd(ssl, fd);

  if (SSL_connect(ssl) != 1) {
    const auto detail = openssl_error();
    const long verify_result = SSL_get_verify_result(ssl);
    SSL_free(ssl);
    SSL_CTX_free(ctx);
    ::close(fd);
    std::string message = "TLS handshake failed: " + detail;
    if (verify_result != X509_V_OK) {
      message += " (certificate: " + std::string(X509_verify_cert_error_string(verify_result)) +
                 "; tls = " + std::string(to_string(mode)) + ")";
    }
    return std::unexpected(Error{error_class, message});
  }
  return std::unique_ptr<TlsStream>(new TlsStream(ctx, ssl, fd, error_class));
}

TlsStream::~TlsStream() { close(); }

void TlsStream::close() {
  if (ssl_ != nullptr) {
    SSL_shutdown(static_cast<SSL*>(ssl_));
    SSL_free(static_cast<SSL*>(ssl_));
    ssl_ = nullptr;
  }
  if (ctx_ != nullptr) {
    SSL_CTX_free(static_cast<SSL_CTX*>(ctx_));
    ctx_ = nullptr;
  }
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
}

std::expected<std::size_t, Error> TlsStream::read_some(std::span<std::byte> out) {
  auto* ssl = static_cast<SSL*>(ssl_);
  if (ssl == nullptr) return std::unexpected(Error{cls_, "read on a closed TLS stream"});
  while (true) {
    const int n = SSL_read(ssl, out.data(), static_cast<int>(out.size()));
    if (n > 0) return static_cast<std::size_t>(n);
    const int err = SSL_get_error(ssl, n);
    if (err == SSL_ERROR_ZERO_RETURN) return static_cast<std::size_t>(0);
    if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE) continue;
    return std::unexpected(Error{cls_, "TLS read failed: " + openssl_error()});
  }
}

std::expected<void, Error> TlsStream::write_all(std::string_view data) {
  auto* ssl = static_cast<SSL*>(ssl_);
  if (ssl == nullptr) return std::unexpected(Error{cls_, "write on a closed TLS stream"});
  std::size_t sent = 0;
  while (sent < data.size()) {
    const int n = SSL_write(ssl, data.data() + sent, static_cast<int>(data.size() - sent));
    if (n > 0) {
      sent += static_cast<std::size_t>(n);
      continue;
    }
    const int err = SSL_get_error(ssl, n);
    if (err == SSL_ERROR_WANT_READ || err == SSL_ERROR_WANT_WRITE) continue;
    return std::unexpected(Error{cls_, "TLS write failed: " + openssl_error()});
  }
  return {};
}

std::expected<bool, Error> TlsStream::wait_readable(std::chrono::milliseconds timeout) {
  auto* ssl = static_cast<SSL*>(ssl_);
  if (ssl == nullptr) return std::unexpected(Error{cls_, "wait on a closed TLS stream"});
  // A TLS record may already be decrypted and buffered, in which case the socket has
  // nothing pending and polling it would wait for data that has already arrived.
  if (SSL_pending(ssl) > 0) return true;
  pollfd pfd{.fd = fd_, .events = POLLIN, .revents = 0};
  while (true) {
    const int ready = ::poll(&pfd, 1, static_cast<int>(timeout.count()));
    if (ready > 0) return true;
    if (ready == 0) return false;
    if (errno == EINTR) continue;
    return std::unexpected(Error{cls_, "poll on a TLS stream failed"});
  }
}

std::string TlsStream::describe() const {
  auto* ssl = static_cast<SSL*>(ssl_);
  if (ssl == nullptr) return "closed";
  return std::string(SSL_get_version(ssl)) + " " + SSL_get_cipher(ssl);
}
}  // namespace lb::net
