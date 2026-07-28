#pragma once

#include <cstdint>
#include <expected>
#include <optional>
#include <span>
#include <string>
#include <string_view>
#include <vector>

#include "lb/error.hpp"

namespace lb::mysql {

// MySQL client/server protocol, the pure parts: framing, the primitive encodings,
// the handshake, and the authentication scrambles.
//
// Hand-rolled rather than linked. The decisive argument is that the binlog event
// parser has to be written by hand either way — no usable non-GPL C decoder exists,
// and a connector library frames events while leaving TABLE_MAP, ROWS, NEWDECIMAL,
// temporal and JSON payloads as raw bytes — so a client library would save the easy
// half, add an LGPL static-linking obligation, and require a from-source build on
// musl (Alpine ships no static archive for it). Everything here is testable against
// golden bytes, which a library dependency is not.

// --- primitives -------------------------------------------------------------

// A cursor over one packet payload. Every accessor is bounds-checked and latches
// failure, so callers check ok() once at the end — the same discipline as the
// pgoutput reader, and the property the fuzzer will enforce.
class Reader {
 public:
  explicit Reader(std::span<const std::byte> buf) : buf_(buf) {}

  bool ok() const { return ok_; }
  std::size_t remaining() const { return buf_.size() - pos_; }
  std::size_t position() const { return pos_; }

  std::uint8_t u8();
  std::uint16_t u16();   // little-endian, as everything in this protocol is
  std::uint32_t u24();
  std::uint32_t u32();
  std::uint64_t u64();

  // Length-encoded integer: one leading byte selects the width.
  std::uint64_t lenenc_int();
  // Length-encoded string. Empty and NULL are distinguishable via `was_null`.
  std::string_view lenenc_str(bool* was_null = nullptr);
  std::string_view fixed_str(std::size_t n);
  // Same, as raw bytes — for binary payloads where a string_view would be
  // misleading (a UUID, a bitmap, a metadata blob).
  std::span<const std::byte> bytes_span(std::size_t n);
  // NUL-terminated; the view excludes the NUL.
  std::string_view cstr();
  // Everything left.
  std::span<const std::byte> rest();
  void skip(std::size_t n);

 private:
  bool need(std::size_t n);

  std::span<const std::byte> buf_;
  std::size_t pos_ = 0;
  bool ok_ = true;
};

// Builder for a packet payload.
class Writer {
 public:
  void u8(std::uint8_t v);
  void u16(std::uint16_t v);
  void u24(std::uint32_t v);
  void u32(std::uint32_t v);
  void u64(std::uint64_t v);
  void lenenc_int(std::uint64_t v);
  void lenenc_str(std::string_view s);
  void bytes(std::string_view s);
  void cstr(std::string_view s);
  void fill(std::size_t n, std::uint8_t value = 0);

  const std::string& data() const { return out_; }
  std::string take() { return std::move(out_); }

 private:
  std::string out_;
};

// --- framing ----------------------------------------------------------------

// Every packet is a 4-byte header: 3-byte little-endian length, then a sequence
// number the server and client alternate.
inline constexpr std::size_t kHeaderSize = 4;
// A payload of exactly 0xFFFFFF means "continued in the next packet", so a large
// result is several packets and the last one is short.
inline constexpr std::uint32_t kMaxPayload = 0xFFFFFF;

struct PacketHeader {
  std::uint32_t length = 0;
  std::uint8_t sequence = 0;
};

std::optional<PacketHeader> parse_header(std::span<const std::byte> bytes);
std::string encode_header(std::uint32_t length, std::uint8_t sequence);

// --- server packets ---------------------------------------------------------

// Capability flags, only the ones this client asserts or tests.
enum Capability : std::uint32_t {
  kLongPassword = 0x00000001,
  kFoundRows = 0x00000002,
  kLongFlag = 0x00000004,
  kConnectWithDB = 0x00000008,
  kLocalFiles = 0x00000080,
  kProtocol41 = 0x00000200,
  kSSL = 0x00000800,
  kTransactions = 0x00002000,
  kSecureConnection = 0x00008000,
  kPluginAuth = 0x00080000,
  kConnectAttrs = 0x00100000,
  kPluginAuthLenencData = 0x00200000,
  kDeprecateEof = 0x01000000,
};

struct Handshake {
  std::uint8_t protocol_version = 0;
  std::string server_version;
  std::uint32_t connection_id = 0;
  std::string auth_data;  // 20-byte scramble, the two halves joined
  std::uint32_t capabilities = 0;
  std::uint8_t charset = 0;
  std::uint16_t status_flags = 0;
  std::string auth_plugin;

  bool supports(Capability c) const { return (capabilities & c) != 0; }
};

std::expected<Handshake, Error> parse_handshake(std::span<const std::byte> payload);

struct ErrPacket {
  std::uint16_t code = 0;
  std::string sql_state;
  std::string message;
};

// 0x00 = OK, 0xFF = error, 0xFE = EOF (or an auth-switch request), 0x01 = auth
// more-data. The first byte is how a client tells them apart.
bool is_ok(std::span<const std::byte> payload);
bool is_err(std::span<const std::byte> payload);
bool is_eof(std::span<const std::byte> payload);
std::expected<ErrPacket, Error> parse_err(std::span<const std::byte> payload);

// Turns an error packet into this project's Error, so a server refusal reads the
// same as any other failure.
Error error_from_packet(std::span<const std::byte> payload, ErrorClass cls);

// --- authentication ---------------------------------------------------------

// `mysql_native_password`: SHA1(password) XOR SHA1(scramble + SHA1(SHA1(password)))
std::string native_password_scramble(std::string_view password, std::string_view scramble);

// `caching_sha2_password` fast path:
// SHA256(password) XOR SHA256(SHA256(SHA256(password)) + scramble)
std::string caching_sha2_scramble(std::string_view password, std::string_view scramble);

// The login packet body, given what the server offered.
std::string handshake_response(const Handshake& server, std::string_view user,
                               std::string_view password, std::string_view database,
                               bool use_tls, std::uint32_t client_capabilities);

// Capabilities this client asks for, given the server's.
std::uint32_t negotiate_capabilities(const Handshake& server, bool want_tls, bool want_db);

}  // namespace lb::mysql
