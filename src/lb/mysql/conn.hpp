#pragma once

#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "lb/mysql/protocol.hpp"
#include "lb/net/tls.hpp"

namespace lb::mysql {

struct ConnConfig {
  std::string host = "127.0.0.1";
  std::uint16_t port = 3306;
  std::string user;
  std::string password;
  std::string database;
  net::TlsMode tls = net::TlsMode::preferred;
  std::string tls_ca_file;
  std::chrono::milliseconds connect_timeout{10000};
};

// A text result set: column names and rows of optional strings.
//
// Values arrive in the protocol's text form, which is the same rendering the
// server would print — so they go straight into the pipeline's text cells without
// reinterpretation, exactly as pgoutput's text format does.
struct ResultSet {
  std::vector<std::string> columns;
  std::vector<std::vector<std::optional<std::string>>> rows;

  std::size_t size() const { return rows.size(); }
  // Value at (row, column), or nullopt for NULL and out of range.
  std::optional<std::string> at(std::size_t row, std::size_t col) const;
  // First column of the first row — the shape most catalog probes want.
  std::optional<std::string> scalar() const;
};

// A MySQL connection.
//
// Owns the framing (sequence numbers, the 16 MiB continuation rule) so callers deal
// in payloads, and the login (capability negotiation, TLS upgrade, both auth
// plugins) so callers deal in queries.
class Conn {
 public:
  static std::expected<Conn, Error> connect(const ConnConfig& cfg,
                                            ErrorClass error_class = ErrorClass::source_connectivity);

  Conn(Conn&&) noexcept = default;
  Conn& operator=(Conn&&) noexcept = default;
  Conn(const Conn&) = delete;
  Conn& operator=(const Conn&) = delete;

  // COM_QUERY, collecting the whole result. For catalog probes and small reads;
  // the bulk paths stream instead.
  std::expected<ResultSet, Error> query(const std::string& sql);
  // COM_QUERY where no result set is expected.
  std::expected<void, Error> exec(const std::string& sql);

  // One `SHOW`-style variable, or nullopt when the server does not have it.
  std::expected<std::optional<std::string>, Error> variable(const std::string& name);

  const std::string& server_version() const { return handshake_.server_version; }
  // Server version as a comparable number: 8.0.36 -> 80036, matching how the
  // Postgres side reports its own.
  int server_version_num() const;
  bool is_mariadb() const;
  bool tls_active() const { return !tls_description_.empty(); }
  std::string tls_description() const;

  // --- framing, exposed because the binlog stream needs raw packets ---

  std::expected<void, Error> send_packet(std::string_view payload);
  // Reads one logical packet, joining continuations. The span is valid until the
  // next read.
  std::expected<std::span<const std::byte>, Error> read_packet();
  // Same, but returns an empty optional when nothing arrived before the deadline.
  std::expected<std::optional<std::span<const std::byte>>, Error> read_packet_until(
      std::chrono::milliseconds timeout);
  void reset_sequence(std::uint8_t value = 0) { sequence_ = value; }

 private:
  Conn(std::unique_ptr<net::Stream> stream, std::string tls_description, Handshake hs,
       ErrorClass cls)
      : stream_(std::move(stream)),
        tls_description_(std::move(tls_description)),
        handshake_(std::move(hs)),
        cls_(cls) {}

  static std::expected<Conn, Error> login(const ConnConfig& cfg, ErrorClass cls);
  std::expected<void, Error> finish_auth(const ConnConfig& cfg);

  std::unique_ptr<net::Stream> stream_;
  // Captured at login rather than kept as a second owning pointer to the same
  // stream — the description is all anything needs afterwards, and aliasing the
  // stream would double-free it.
  std::string tls_description_;
  Handshake handshake_;
  ErrorClass cls_ = ErrorClass::source_connectivity;
  std::uint8_t sequence_ = 0;
  std::string buffer_;  // the last packet read, joined

 public:
  net::Stream& stream() { return *stream_; }
};

}  // namespace lb::mysql
