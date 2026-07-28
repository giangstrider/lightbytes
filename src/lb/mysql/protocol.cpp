#include "lb/mysql/protocol.hpp"

#include <openssl/sha.h>

#include <algorithm>
#include <cstring>

namespace lb::mysql {
namespace {

std::string sha1(std::string_view data) {
  unsigned char out[SHA_DIGEST_LENGTH];
  SHA1(reinterpret_cast<const unsigned char*>(data.data()), data.size(), out);
  return std::string(reinterpret_cast<const char*>(out), SHA_DIGEST_LENGTH);
}

std::string sha256(std::string_view data) {
  unsigned char out[SHA256_DIGEST_LENGTH];
  SHA256(reinterpret_cast<const unsigned char*>(data.data()), data.size(), out);
  return std::string(reinterpret_cast<const char*>(out), SHA256_DIGEST_LENGTH);
}

std::string xor_bytes(std::string_view a, std::string_view b) {
  std::string out(a);
  for (std::size_t i = 0; i < out.size(); ++i) {
    out[i] = static_cast<char>(static_cast<unsigned char>(out[i]) ^
                               static_cast<unsigned char>(b[i % b.size()]));
  }
  return out;
}

std::unexpected<Error> malformed(const char* what) {
  return std::unexpected(
      Error{ErrorClass::decode, std::string("malformed MySQL packet: ") + what});
}

}  // namespace

// --- Reader -----------------------------------------------------------------

bool Reader::need(std::size_t n) {
  if (!ok_ || buf_.size() - pos_ < n) {
    ok_ = false;
    return false;
  }
  return true;
}

std::uint8_t Reader::u8() {
  if (!need(1)) return 0;
  return std::to_integer<std::uint8_t>(buf_[pos_++]);
}

std::uint16_t Reader::u16() {
  if (!need(2)) return 0;
  const auto a = std::to_integer<std::uint16_t>(buf_[pos_]);
  const auto b = std::to_integer<std::uint16_t>(buf_[pos_ + 1]);
  pos_ += 2;
  return static_cast<std::uint16_t>(a | (b << 8));
}

std::uint32_t Reader::u24() {
  if (!need(3)) return 0;
  std::uint32_t v = 0;
  for (int i = 0; i < 3; ++i) {
    v |= std::to_integer<std::uint32_t>(buf_[pos_ + static_cast<std::size_t>(i)]) << (8 * i);
  }
  pos_ += 3;
  return v;
}

std::uint32_t Reader::u32() {
  if (!need(4)) return 0;
  std::uint32_t v = 0;
  for (int i = 0; i < 4; ++i) {
    v |= std::to_integer<std::uint32_t>(buf_[pos_ + static_cast<std::size_t>(i)]) << (8 * i);
  }
  pos_ += 4;
  return v;
}

std::uint64_t Reader::u64() {
  if (!need(8)) return 0;
  std::uint64_t v = 0;
  for (int i = 0; i < 8; ++i) {
    v |= std::to_integer<std::uint64_t>(buf_[pos_ + static_cast<std::size_t>(i)]) << (8 * i);
  }
  pos_ += 8;
  return v;
}

std::uint64_t Reader::lenenc_int() {
  const auto first = u8();
  if (!ok_) return 0;
  if (first < 0xFB) return first;
  switch (first) {
    case 0xFC: return u16();
    case 0xFD: return u24();
    case 0xFE: return u64();
    default:
      // 0xFB is NULL in a row context and has no integer value; 0xFF never appears
      // here. Either means the caller misread the stream.
      ok_ = false;
      return 0;
  }
}

std::string_view Reader::lenenc_str(bool* was_null) {
  if (was_null != nullptr) *was_null = false;
  if (!need(1)) return {};
  if (std::to_integer<std::uint8_t>(buf_[pos_]) == 0xFB) {
    ++pos_;
    if (was_null != nullptr) *was_null = true;
    return {};
  }
  const auto len = lenenc_int();
  if (!ok_) return {};
  return fixed_str(len);
}

std::string_view Reader::fixed_str(std::size_t n) {
  if (!need(n)) return {};
  const auto* base = reinterpret_cast<const char*>(buf_.data());
  const std::string_view out(base + pos_, n);
  pos_ += n;
  return out;
}

std::span<const std::byte> Reader::bytes_span(std::size_t n) {
  if (!need(n)) return {};
  const auto out = buf_.subspan(pos_, n);
  pos_ += n;
  return out;
}

std::string_view Reader::cstr() {
  const auto* base = reinterpret_cast<const char*>(buf_.data());
  const auto* nul = static_cast<const char*>(
      std::memchr(base + pos_, '\0', buf_.size() - pos_));
  if (nul == nullptr) {
    ok_ = false;
    return {};
  }
  const std::string_view out(base + pos_, static_cast<std::size_t>(nul - (base + pos_)));
  pos_ = static_cast<std::size_t>(nul - base) + 1;
  return out;
}

std::span<const std::byte> Reader::rest() {
  const auto out = buf_.subspan(pos_);
  pos_ = buf_.size();
  return out;
}

void Reader::skip(std::size_t n) {
  if (need(n)) pos_ += n;
}

// --- Writer -----------------------------------------------------------------

void Writer::u8(std::uint8_t v) { out_.push_back(static_cast<char>(v)); }

void Writer::u16(std::uint16_t v) {
  u8(static_cast<std::uint8_t>(v & 0xFF));
  u8(static_cast<std::uint8_t>((v >> 8) & 0xFF));
}

void Writer::u24(std::uint32_t v) {
  for (int i = 0; i < 3; ++i) u8(static_cast<std::uint8_t>((v >> (8 * i)) & 0xFF));
}

void Writer::u32(std::uint32_t v) {
  for (int i = 0; i < 4; ++i) u8(static_cast<std::uint8_t>((v >> (8 * i)) & 0xFF));
}

void Writer::u64(std::uint64_t v) {
  for (int i = 0; i < 8; ++i) u8(static_cast<std::uint8_t>((v >> (8 * i)) & 0xFF));
}

void Writer::lenenc_int(std::uint64_t v) {
  if (v < 0xFB) {
    u8(static_cast<std::uint8_t>(v));
  } else if (v <= 0xFFFF) {
    u8(0xFC);
    u16(static_cast<std::uint16_t>(v));
  } else if (v <= 0xFFFFFF) {
    u8(0xFD);
    u24(static_cast<std::uint32_t>(v));
  } else {
    u8(0xFE);
    u64(v);
  }
}

void Writer::lenenc_str(std::string_view s) {
  lenenc_int(s.size());
  out_.append(s);
}

void Writer::bytes(std::string_view s) { out_.append(s); }

void Writer::cstr(std::string_view s) {
  out_.append(s);
  out_.push_back('\0');
}

void Writer::fill(std::size_t n, std::uint8_t value) {
  out_.append(n, static_cast<char>(value));
}

// --- framing ----------------------------------------------------------------

std::optional<PacketHeader> parse_header(std::span<const std::byte> bytes) {
  if (bytes.size() < kHeaderSize) return std::nullopt;
  PacketHeader h;
  h.length = std::to_integer<std::uint32_t>(bytes[0]) |
             (std::to_integer<std::uint32_t>(bytes[1]) << 8) |
             (std::to_integer<std::uint32_t>(bytes[2]) << 16);
  h.sequence = std::to_integer<std::uint8_t>(bytes[3]);
  return h;
}

std::string encode_header(std::uint32_t length, std::uint8_t sequence) {
  Writer w;
  w.u24(length);
  w.u8(sequence);
  return w.take();
}

// --- server packets ---------------------------------------------------------

bool is_ok(std::span<const std::byte> payload) {
  return !payload.empty() && std::to_integer<std::uint8_t>(payload[0]) == 0x00;
}

bool is_err(std::span<const std::byte> payload) {
  return !payload.empty() && std::to_integer<std::uint8_t>(payload[0]) == 0xFF;
}

bool is_eof(std::span<const std::byte> payload) {
  // An EOF packet is 0xFE and short; a length-encoded integer of 0xFE starts a
  // long value, so the length is what disambiguates them.
  return !payload.empty() && std::to_integer<std::uint8_t>(payload[0]) == 0xFE &&
         payload.size() < 9;
}

std::expected<ErrPacket, Error> parse_err(std::span<const std::byte> payload) {
  Reader r(payload);
  if (r.u8() != 0xFF) return malformed("expected an error packet");
  ErrPacket e;
  e.code = r.u16();
  if (!r.ok()) return malformed("error packet header");
  // Protocol 4.1 marks the SQL state with a '#'; older servers omit it.
  if (r.remaining() > 0 && payload[r.position()] == std::byte{'#'}) {
    r.skip(1);
    e.sql_state = std::string(r.fixed_str(5));
  }
  const auto rest = r.rest();
  e.message = std::string(reinterpret_cast<const char*>(rest.data()), rest.size());
  if (!r.ok()) return malformed("error packet body");
  return e;
}

Error error_from_packet(std::span<const std::byte> payload, ErrorClass cls) {
  auto e = parse_err(payload);
  if (!e) return e.error();
  return Error{cls, "MySQL error " + std::to_string(e->code) +
                        (e->sql_state.empty() ? "" : " (" + e->sql_state + ")") + ": " +
                        e->message};
}

std::expected<Handshake, Error> parse_handshake(std::span<const std::byte> payload) {
  Reader r(payload);
  Handshake h;
  h.protocol_version = r.u8();
  if (h.protocol_version != 10) {
    // Protocol 9 predates everything this client needs and is long gone.
    return std::unexpected(Error{ErrorClass::source_connectivity,
                                 "unsupported MySQL handshake protocol version " +
                                     std::to_string(h.protocol_version)});
  }
  h.server_version = std::string(r.cstr());
  h.connection_id = r.u32();
  const auto scramble_1 = r.fixed_str(8);
  r.skip(1);  // filler
  const auto caps_low = r.u16();
  if (!r.ok()) return malformed("handshake header");

  std::uint32_t caps = caps_low;
  if (r.remaining() > 0) {
    h.charset = r.u8();
    h.status_flags = r.u16();
    const auto caps_high = r.u16();
    caps |= static_cast<std::uint32_t>(caps_high) << 16;
    const auto auth_data_len = r.u8();
    r.skip(10);  // reserved
    // The second half of the scramble. The advertised length counts the trailing
    // NUL, and servers have disagreed about it, so take what is there rather than
    // trusting the count.
    const std::size_t want = auth_data_len > 8 ? static_cast<std::size_t>(auth_data_len) - 8 : 12;
    const auto have = std::min(want, r.remaining());
    const auto scramble_2 = r.fixed_str(have);
    h.auth_data = std::string(scramble_1) + std::string(scramble_2);
    // Trailing NUL is not part of the scramble.
    while (!h.auth_data.empty() && h.auth_data.back() == '\0') h.auth_data.pop_back();
    if ((caps & kPluginAuth) != 0 && r.remaining() > 0) {
      h.auth_plugin = std::string(r.cstr());
    }
  } else {
    h.auth_data = std::string(scramble_1);
  }
  h.capabilities = caps;
  if (!r.ok()) return malformed("handshake body");
  if (h.auth_plugin.empty()) h.auth_plugin = "mysql_native_password";
  return h;
}

// --- authentication ---------------------------------------------------------

std::string native_password_scramble(std::string_view password, std::string_view scramble) {
  if (password.empty()) return {};
  const auto stage1 = sha1(password);
  const auto stage2 = sha1(stage1);
  const auto token = sha1(std::string(scramble) + stage2);
  return xor_bytes(stage1, token);
}

std::string caching_sha2_scramble(std::string_view password, std::string_view scramble) {
  if (password.empty()) return {};
  const auto digest1 = sha256(password);
  const auto digest2 = sha256(digest1);
  const auto token = sha256(digest2 + std::string(scramble));
  return xor_bytes(digest1, token);
}

std::uint32_t negotiate_capabilities(const Handshake& server, bool want_tls, bool want_db) {
  std::uint32_t caps = kProtocol41 | kSecureConnection | kPluginAuth | kPluginAuthLenencData |
                       kLongPassword | kLongFlag | kTransactions | kDeprecateEof;
  if (want_db) caps |= kConnectWithDB;
  if (want_tls && server.supports(kSSL)) caps |= kSSL;
  // Never ask for LOCAL INFILE: it lets a server request a file from this client,
  // and nothing here needs it.
  caps &= ~static_cast<std::uint32_t>(kLocalFiles);
  return caps & (server.capabilities | kProtocol41 | kSecureConnection | kPluginAuth);
}

std::string handshake_response(const Handshake& server, std::string_view user,
                               std::string_view password, std::string_view database,
                               bool use_tls, std::uint32_t client_capabilities) {
  Writer w;
  w.u32(client_capabilities);
  w.u32(kMaxPayload);  // max packet size we will send
  w.u8(server.charset != 0 ? server.charset : 45);  // utf8mb4_general_ci
  w.fill(23);
  if (use_tls) {
    // A TLS handshake starts right after this truncated packet; the rest of the
    // login follows once the channel is encrypted.
    return w.take();
  }
  w.cstr(user);

  std::string auth;
  if (server.auth_plugin == "caching_sha2_password") {
    auth = caching_sha2_scramble(password, server.auth_data);
  } else {
    auth = native_password_scramble(password, server.auth_data);
  }
  if ((client_capabilities & kPluginAuthLenencData) != 0) {
    w.lenenc_str(auth);
  } else {
    w.u8(static_cast<std::uint8_t>(auth.size()));
    w.bytes(auth);
  }
  if ((client_capabilities & kConnectWithDB) != 0) w.cstr(database);
  if ((client_capabilities & kPluginAuth) != 0) w.cstr(server.auth_plugin);
  return w.take();
}

}  // namespace lb::mysql
