#include "lb/mysql/conn.hpp"

#include <charconv>
#include <cstring>
#include <utility>

namespace lb::mysql {
namespace {

// Commands this client sends.
enum Command : std::uint8_t {
  kComQuery = 0x03,
};

// Replies the server can send during authentication.
enum AuthResponse : std::uint8_t {
  kAuthSwitchRequest = 0xFE,
  kAuthMoreData = 0x01,
};

// caching_sha2_password's two outcomes after the fast path.
enum CachingSha2 : std::uint8_t {
  kFastAuthSuccess = 0x03,
  kFullAuthRequired = 0x04,
};

}  // namespace

std::optional<std::string> ResultSet::at(std::size_t row, std::size_t col) const {
  if (row >= rows.size() || col >= rows[row].size()) return std::nullopt;
  return rows[row][col];
}

std::optional<std::string> ResultSet::scalar() const { return at(0, 0); }

// --- framing ----------------------------------------------------------------

std::expected<void, Error> Conn::send_packet(std::string_view payload) {
  // A payload of exactly 0xFFFFFF means "there is more", so anything that size or
  // larger is split and a final short packet terminates it. Without the trailing
  // empty packet a payload that happens to be an exact multiple would hang the
  // server waiting for a continuation.
  std::size_t offset = 0;
  do {
    const std::size_t chunk = std::min<std::size_t>(kMaxPayload, payload.size() - offset);
    std::string frame = encode_header(static_cast<std::uint32_t>(chunk), sequence_++);
    frame.append(payload.substr(offset, chunk));
    if (auto r = stream_->write_all(frame); !r) return r;
    offset += chunk;
  } while (offset < payload.size() || (payload.size() >= kMaxPayload && offset == payload.size()));
  return {};
}

std::expected<std::optional<std::span<const std::byte>>, Error> Conn::read_packet_until(
    std::chrono::milliseconds timeout) {
  // Only the FIRST byte is waited for: once a header has arrived the rest of the
  // packet is on its way, and abandoning it midway would leave the stream
  // desynchronised for every later read.
  auto ready = stream_->wait_readable(timeout);
  if (!ready) return std::unexpected(ready.error());
  if (!*ready) return std::optional<std::span<const std::byte>>{};
  auto packet = read_packet();
  if (!packet) return std::unexpected(packet.error());
  return std::optional<std::span<const std::byte>>(*packet);
}

std::expected<std::span<const std::byte>, Error> Conn::read_packet() {
  buffer_.clear();
  while (true) {
    std::byte header[kHeaderSize];
    if (auto r = stream_->read_exact(header); !r) return std::unexpected(r.error());
    const auto parsed = parse_header(header);
    if (!parsed) return std::unexpected(Error{ErrorClass::decode, "short MySQL packet header"});
    sequence_ = static_cast<std::uint8_t>(parsed->sequence + 1);

    const std::size_t start = buffer_.size();
    buffer_.resize(start + parsed->length);
    if (parsed->length > 0) {
      std::span<std::byte> into{reinterpret_cast<std::byte*>(buffer_.data() + start),
                                parsed->length};
      if (auto r = stream_->read_exact(into); !r) return std::unexpected(r.error());
    }
    // Exactly the maximum means a continuation follows.
    if (parsed->length < kMaxPayload) break;
  }
  return std::span<const std::byte>{reinterpret_cast<const std::byte*>(buffer_.data()),
                                    buffer_.size()};
}

// --- login ------------------------------------------------------------------

std::expected<Conn, Error> Conn::connect(const ConnConfig& cfg, ErrorClass error_class) {
  return login(cfg, error_class);
}

std::expected<Conn, Error> Conn::login(const ConnConfig& cfg, ErrorClass cls) {
  auto tcp = net::TcpStream::connect(cfg.host, cfg.port, cfg.connect_timeout, cls);
  if (!tcp) return std::unexpected(tcp.error());

  // The greeting arrives in the clear; TLS, if any, comes after it.
  Conn conn(std::move(*tcp), std::string{}, Handshake{}, cls);
  auto greeting = conn.read_packet();
  if (!greeting) return std::unexpected(greeting.error());
  if (is_err(*greeting)) {
    // A server can refuse before the handshake — too many connections, or the host
    // is blocked.
    return std::unexpected(error_from_packet(*greeting, cls));
  }
  auto hs = parse_handshake(*greeting);
  if (!hs) return std::unexpected(hs.error());
  conn.handshake_ = *hs;

  const bool want_tls = cfg.tls != net::TlsMode::disabled;
  const bool server_tls = hs->supports(kSSL);
  if (want_tls && !server_tls && cfg.tls != net::TlsMode::preferred) {
    return std::unexpected(Error{cls, "the server does not offer TLS, but tls = " +
                                          std::string(net::to_string(cfg.tls)) + " requires it"});
  }
  const bool use_tls = want_tls && server_tls;
  const auto caps = negotiate_capabilities(*hs, use_tls, !cfg.database.empty());

  if (use_tls) {
    // Send only the capability block, upgrade, then send the credentials over the
    // encrypted channel — never before it.
    const auto prelude = handshake_response(*hs, cfg.user, cfg.password, cfg.database,
                                            /*use_tls=*/true, caps);
    if (auto r = conn.send_packet(prelude); !r) return std::unexpected(r.error());

    // Hand the socket over. It is still a TcpStream at this point — nothing has
    // replaced it yet — and TlsStream::wrap takes ownership of the descriptor.
    auto* raw = dynamic_cast<net::TcpStream*>(conn.stream_.get());
    if (raw == nullptr) {
      return std::unexpected(Error{ErrorClass::internal, "TLS upgrade lost the socket"});
    }
    (void)conn.stream_.release();
    std::unique_ptr<net::TcpStream> owned(raw);
    auto tls = net::TlsStream::wrap(std::move(owned), cfg.tls, cfg.host, cfg.tls_ca_file, cls);
    if (!tls) return std::unexpected(tls.error());
    conn.tls_description_ = (*tls)->describe();
    conn.stream_ = std::move(*tls);
  }

  const auto response = handshake_response(*hs, cfg.user, cfg.password, cfg.database,
                                           /*use_tls=*/false, caps);
  if (auto r = conn.send_packet(response); !r) return std::unexpected(r.error());
  if (auto r = conn.finish_auth(cfg); !r) return std::unexpected(r.error());
  return conn;
}

std::expected<void, Error> Conn::finish_auth(const ConnConfig& cfg) {
  while (true) {
    auto reply = read_packet();
    if (!reply) return std::unexpected(reply.error());
    if (is_ok(*reply)) return {};
    if (is_err(*reply)) return std::unexpected(error_from_packet(*reply, ErrorClass::source_privilege));

    const auto tag = std::to_integer<std::uint8_t>((*reply)[0]);

    if (tag == kAuthSwitchRequest) {
      // The server wants a different plugin, and names it with a fresh scramble.
      Reader r(*reply);
      (void)r.u8();
      const std::string plugin(r.cstr());
      const auto rest = r.rest();
      // The new scramble is whatever follows the plugin name. Its trailing NUL is
      // not part of it — including it corrupts every hash computed from it.
      std::string scramble(reinterpret_cast<const char*>(rest.data()), rest.size());
      while (!scramble.empty() && scramble.back() == '\0') scramble.pop_back();
      std::string auth;
      if (plugin == "caching_sha2_password") {
        auth = caching_sha2_scramble(cfg.password, scramble);
      } else if (plugin == "mysql_native_password") {
        auth = native_password_scramble(cfg.password, scramble);
      } else {
        return std::unexpected(Error{
            ErrorClass::source_privilege,
            "the server asked for the '" + plugin +
                "' authentication plugin, which this client does not implement. Use a user "
                "created with caching_sha2_password or mysql_native_password."});
      }
      handshake_.auth_data = scramble;
      if (auto s = send_packet(auth); !s) return std::unexpected(s.error());
      continue;
    }

    if (tag == kAuthMoreData) {
      const auto status = (*reply).size() > 1 ? std::to_integer<std::uint8_t>((*reply)[1]) : 0;
      if (status == kFastAuthSuccess) continue;  // an OK packet follows
      if (status == kFullAuthRequired) {
        // The password is not in the server's cache, so it wants the real thing.
        // Over TLS the documented way is to send it in the clear, NUL-terminated;
        // the channel is what protects it.
        //
        // Without TLS the alternative is RSA: request the server's public key and
        // encrypt the password with it. That is deliberately not implemented — it
        // would be a second, rarely-exercised secret path, and refusing points at
        // the two configurations that are actually safe.
        if (!tls_active()) {
          return std::unexpected(Error{
              ErrorClass::source_privilege,
              "this user's password is not in the server's authentication cache, so "
              "caching_sha2_password requires either a TLS connection or RSA key exchange. "
              "Set tls = \"required\" (or stronger) on the source, or create the user with "
              "mysql_native_password."});
        }
        std::string plain(cfg.password);
        plain.push_back('\0');
        if (auto s = send_packet(plain); !s) return std::unexpected(s.error());
        continue;
      }
      return std::unexpected(Error{ErrorClass::source_privilege,
                                   "unexpected authentication status " + std::to_string(status)});
    }

    return std::unexpected(Error{ErrorClass::decode,
                                 "unexpected packet 0x" + std::to_string(tag) +
                                     " during authentication"});
  }
}

// --- queries ----------------------------------------------------------------

std::expected<ResultSet, Error> Conn::query(const std::string& sql) {
  reset_sequence(0);
  std::string cmd;
  cmd.push_back(static_cast<char>(kComQuery));
  cmd.append(sql);
  if (auto r = send_packet(cmd); !r) return std::unexpected(r.error());

  auto first = read_packet();
  if (!first) return std::unexpected(first.error());
  // `cls_`, not a hard-coded class. Every caller of `Conn::connect` is a SOURCE connection, and
  // an ErrorClass IS the process exit code (`source_connectivity` is 11, `sink_apply` is 17) — so
  // reporting a failed source query as a sink-apply failure tells an operator's script that their
  // destination is broken when their source is. That is why `login` takes a class at all; it was
  // stored and never read.
  if (is_err(*first)) return std::unexpected(error_from_packet(*first, cls_));

  ResultSet out;
  if (is_ok(*first)) return out;  // a statement with no result set

  Reader r(*first);
  const auto column_count = r.lenenc_int();
  if (!r.ok()) return std::unexpected(Error{ErrorClass::decode, "bad column count"});

  for (std::uint64_t i = 0; i < column_count; ++i) {
    auto def = read_packet();
    if (!def) return std::unexpected(def.error());
    // Column definition 41: catalog, schema, table, org_table, name, org_name...
    Reader d(*def);
    (void)d.lenenc_str();  // catalog
    (void)d.lenenc_str();  // schema
    (void)d.lenenc_str();  // table
    (void)d.lenenc_str();  // org_table
    out.columns.emplace_back(d.lenenc_str());
    if (!d.ok()) return std::unexpected(Error{ErrorClass::decode, "bad column definition"});
  }

  // With CLIENT_DEPRECATE_EOF the column definitions are not followed by an EOF
  // packet, so rows start immediately; without it there is one to skip.
  while (true) {
    auto row = read_packet();
    if (!row) return std::unexpected(row.error());
    if (is_err(*row)) return std::unexpected(error_from_packet(*row, cls_));
    if (is_eof(*row)) break;                      // classic end of rows
    if (is_ok(*row) && row->size() > 4) break;    // OK packet ending the result set
    if (row->empty()) continue;

    Reader rr(*row);
    std::vector<std::optional<std::string>> values;
    values.reserve(out.columns.size());
    for (std::size_t c = 0; c < out.columns.size(); ++c) {
      bool was_null = false;
      const auto value = rr.lenenc_str(&was_null);
      // NULL and the empty string are different values, and the protocol
      // distinguishes them with 0xFB — keep that distinction.
      values.push_back(was_null ? std::optional<std::string>{} : std::optional<std::string>(value));
    }
    if (!rr.ok()) return std::unexpected(Error{ErrorClass::decode, "bad result row"});
    out.rows.push_back(std::move(values));
  }
  return out;
}

std::expected<void, Error> Conn::exec(const std::string& sql) {
  auto r = query(sql);
  if (!r) return std::unexpected(r.error());
  return {};
}

std::expected<std::optional<std::string>, Error> Conn::variable(const std::string& name) {
  auto rs = query("SELECT @@GLOBAL." + name);
  if (!rs) {
    // An unknown system variable is a server error, not a transport failure, and
    // "the server does not have it" is a normal answer for a version probe.
    return std::optional<std::string>{};
  }
  return rs->scalar();
}

int Conn::server_version_num() const {
  int major = 0, minor = 0, patch = 0;
  const auto& v = handshake_.server_version;
  std::size_t pos = 0;
  auto next = [&](int& out) {
    std::size_t start = pos;
    while (pos < v.size() && v[pos] >= '0' && v[pos] <= '9') ++pos;
    std::from_chars(v.data() + start, v.data() + pos, out);
    if (pos < v.size() && (v[pos] == '.' || v[pos] == '-')) ++pos;
  };
  next(major);
  next(minor);
  next(patch);
  return major * 10000 + minor * 100 + patch;
}

bool Conn::is_mariadb() const {
  return handshake_.server_version.find("MariaDB") != std::string::npos ||
         handshake_.server_version.find("mariadb") != std::string::npos;
}

std::string Conn::tls_description() const {
  return tls_description_.empty() ? "off" : tls_description_;
}

}  // namespace lb::mysql
