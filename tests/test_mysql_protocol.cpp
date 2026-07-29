// MySQL wire protocol: framing, primitives, handshake, auth scrambles.
//
// The auth scrambles are checked against the algorithm reimplemented in Python
// from MySQL's documented definition, not against bytes chosen here — a scramble
// that is wrong in a self-consistent way would otherwise pass and then fail only
// against a live server, with "access denied" as the only clue.

#include "lb/mysql/protocol.hpp"

#include <cstdio>
#include <filesystem>
#include <span>
#include <string>
#include <vector>

#include "lb_test.hpp"

namespace {

std::span<const std::byte> bytes_of(const std::string& s) {
  return {reinterpret_cast<const std::byte*>(s.data()), s.size()};
}

std::string hex(std::string_view s) {
  static const char* kHex = "0123456789abcdef";
  std::string out;
  for (const char c : s) {
    out.push_back(kHex[static_cast<unsigned char>(c) >> 4]);
    out.push_back(kHex[static_cast<unsigned char>(c) & 0x0F]);
  }
  return out;
}

// Runs `expr` in Python and returns its stdout, or nullopt without the venv.
std::optional<std::string> python(const std::string& code) {
  const char* py = "/tmp/lbverify/bin/python";
  if (!std::filesystem::exists(py)) return std::nullopt;
  const std::string cmd = std::string(py) + " -c \"" + code + "\" 2>&1";
  std::string out;
  if (FILE* pipe = ::popen(cmd.c_str(), "r")) {
    char buf[512];
    while (std::fgets(buf, sizeof(buf), pipe) != nullptr) out += buf;
    ::pclose(pipe);
  }
  while (!out.empty() && (out.back() == '\n' || out.back() == '\r')) out.pop_back();
  return out;
}

}  // namespace

LB_TEST(mysql_packet_header_round_trips) {
  const auto encoded = lb::mysql::encode_header(0x123456, 7);
  LB_CHECK(encoded.size() == 4);
  const auto parsed = lb::mysql::parse_header(bytes_of(encoded));
  LB_CHECK(parsed.has_value());
  if (parsed) {
    LB_CHECK(parsed->length == 0x123456);
    LB_CHECK(parsed->sequence == 7);
  }
  // Three little-endian length bytes, then the sequence.
  LB_CHECK(static_cast<unsigned char>(encoded[0]) == 0x56);
  LB_CHECK(static_cast<unsigned char>(encoded[2]) == 0x12);
  // A truncated header is not a header.
  LB_CHECK(!lb::mysql::parse_header(bytes_of(std::string("\x01\x02\x03"))).has_value());
}

LB_TEST(mysql_length_encoded_integers_cover_every_width) {
  struct Case {
    std::uint64_t value;
    std::size_t encoded_size;
  };
  for (const auto& c : std::vector<Case>{{0, 1}, {250, 1}, {251, 3}, {0xFFFF, 3},
                                         {0x10000, 4}, {0xFFFFFF, 4}, {0x1000000, 9},
                                         {0xFFFFFFFFFFFFFFFFULL, 9}}) {
    lb::mysql::Writer w;
    w.lenenc_int(c.value);
    LB_CHECK(w.data().size() == c.encoded_size);
    lb::mysql::Reader r(bytes_of(w.data()));
    LB_CHECK(r.lenenc_int() == c.value);
    LB_CHECK(r.ok());
    LB_CHECK(r.remaining() == 0);
  }
  // 251 must not use the one-byte form: 0xFB means NULL in a row.
  lb::mysql::Writer w;
  w.lenenc_int(251);
  LB_CHECK(static_cast<unsigned char>(w.data()[0]) == 0xFC);
}

LB_TEST(mysql_length_encoded_strings_distinguish_null_from_empty) {
  lb::mysql::Writer w;
  w.lenenc_str("");
  w.lenenc_str("hello");
  std::string body = w.take();
  body.insert(body.begin(), '\xFB');  // a NULL, ahead of the two strings

  lb::mysql::Reader r(bytes_of(body));
  bool was_null = false;
  const auto a = r.lenenc_str(&was_null);
  LB_CHECK(was_null);
  LB_CHECK(a.empty());
  const auto b = r.lenenc_str(&was_null);
  LB_CHECK(!was_null);
  LB_CHECK(b.empty());  // empty, and explicitly not NULL
  const auto c = r.lenenc_str(&was_null);
  LB_CHECK(!was_null && c == "hello");
  LB_CHECK(r.ok());
}

LB_TEST(mysql_reader_never_reads_past_the_buffer) {
  const std::string short_buf = "\x01\x02";
  lb::mysql::Reader r(bytes_of(short_buf));
  (void)r.u8();
  (void)r.u32();  // asks for more than is there
  LB_CHECK(!r.ok());
  // Once it has failed it stays failed, so a caller can check once at the end.
  (void)r.u8();
  LB_CHECK(!r.ok());

  lb::mysql::Reader r2(bytes_of(short_buf));
  LB_CHECK(r2.cstr().empty());  // no NUL anywhere
  LB_CHECK(!r2.ok());
}

LB_TEST(mysql_handshake_is_parsed_from_a_real_server_greeting) {
  // Captured shape of a MySQL 8.0 initial handshake: protocol 10, version string,
  // connection id, split scramble, capabilities in two halves, auth plugin name.
  std::string p;
  p.push_back('\x0a');                       // protocol version 10
  p += "8.0.36";
  p.push_back('\0');
  p += std::string("\x2a\x00\x00\x00", 4);   // connection id 42
  p += "ABCDEFGH";                            // scramble, first 8
  p.push_back('\0');                          // filler
  p += std::string("\x0d\xa2", 2);           // capability flags, low 16
  p.push_back('\x2d');                        // charset 45 (utf8mb4)
  p += std::string("\x02\x00", 2);           // status flags
  // High 16 bits: kPluginAuth (0x0008) | kDeprecateEof (0x0100). Without
  // kPluginAuth the server is saying it will not name a plugin, and the parser
  // must then fall back to mysql_native_password — so this byte decides which
  // scramble gets computed.
  p += std::string("\x08\x01", 2);
  p.push_back('\x15');                        // auth data length 21
  p += std::string(10, '\0');                 // reserved
  p += "IJKLMNOPQRST";                        // scramble, remaining 12
  p.push_back('\0');
  p += "caching_sha2_password";
  p.push_back('\0');

  const auto h = lb::mysql::parse_handshake(bytes_of(p));
  LB_CHECK(h.has_value());
  if (!h) return;
  LB_CHECK(h->protocol_version == 10);
  LB_CHECK(h->server_version == "8.0.36");
  LB_CHECK(h->connection_id == 42);
  // The scramble is the two halves joined, with no trailing NUL — using 21 bytes
  // here would corrupt every password hash.
  LB_CHECK(h->auth_data == "ABCDEFGHIJKLMNOPQRST");
  LB_CHECK(h->auth_data.size() == 20);
  LB_CHECK(h->auth_plugin == "caching_sha2_password");
  LB_CHECK(h->charset == 45);
  LB_CHECK(h->supports(lb::mysql::kProtocol41));
  LB_CHECK(h->supports(lb::mysql::kPluginAuth));
  LB_CHECK(!h->supports(lb::mysql::kSSL));
}

LB_TEST(mysql_handshake_without_plugin_auth_falls_back_to_native_password) {
  // A server that does not advertise kPluginAuth names no plugin, and the client
  // must assume mysql_native_password rather than leaving it blank — a blank plugin
  // means no scramble is computed at all.
  std::string p;
  p.push_back('\x0a');
  p += "5.7.44";
  p.push_back('\0');
  p += std::string("\x01\x00\x00\x00", 4);
  p += "ABCDEFGH";
  p.push_back('\0');
  p += std::string("\x0d\xa2", 2);
  p.push_back('\x2d');
  p += std::string("\x02\x00", 2);
  p += std::string("\x00\x00", 2);  // no kPluginAuth
  p.push_back('\x15');
  p += std::string(10, '\0');
  p += "IJKLMNOPQRST";
  p.push_back('\0');

  const auto h = lb::mysql::parse_handshake(bytes_of(p));
  LB_CHECK(h.has_value());
  if (h) {
    LB_CHECK(h->auth_plugin == "mysql_native_password");
    LB_CHECK(h->auth_data == "ABCDEFGHIJKLMNOPQRST");
  }
}

LB_TEST(mysql_handshake_rejects_an_ancient_protocol) {
  const std::string p = std::string("\x09", 1) + "4.0.0";
  const auto h = lb::mysql::parse_handshake(bytes_of(p));
  LB_CHECK(!h.has_value());
}

LB_TEST(mysql_packet_kinds_are_told_apart_by_their_first_byte) {
  LB_CHECK(lb::mysql::is_ok(bytes_of(std::string("\x00\x00\x00", 3))));
  LB_CHECK(lb::mysql::is_err(bytes_of(std::string("\xff\x15\x04", 3))));
  LB_CHECK(lb::mysql::is_eof(bytes_of(std::string("\xfe\x00\x00\x02\x00", 5))));
  // A long length-encoded integer also starts 0xFE, so length is what
  // disambiguates an EOF packet from row data.
  LB_CHECK(!lb::mysql::is_eof(bytes_of(std::string("\xfe\x01\x02\x03\x04\x05\x06\x07\x08\x09", 10))));
}

LB_TEST(mysql_error_packet_yields_code_state_and_message) {
  std::string p;
  p.push_back('\xff');
  p += std::string("\x15\x04", 2);  // 1045
  p += "#28000";
  p += "Access denied for user 'lb'@'localhost'";

  const auto e = lb::mysql::parse_err(bytes_of(p));
  LB_CHECK(e.has_value());
  if (e) {
    LB_CHECK(e->code == 1045);
    LB_CHECK(e->sql_state == "28000");
    LB_CHECK(e->message.find("Access denied") == 0);
  }
  // And it becomes a normal Error, so a server refusal reads like any failure.
  const auto err = lb::mysql::error_from_packet(bytes_of(p), lb::ErrorClass::source_privilege);
  LB_CHECK(err.cls == lb::ErrorClass::source_privilege);
  LB_CHECK(err.message.find("1045") != std::string::npos);
  LB_CHECK(err.message.find("28000") != std::string::npos);
}

LB_TEST(mysql_native_password_matches_the_documented_algorithm) {
  const std::string password = "s3cr3t-pa55";
  const std::string scramble = "ABCDEFGHIJKLMNOPQRST";
  const auto ours = hex(lb::mysql::native_password_scramble(password, scramble));

  // SHA1(pw) XOR SHA1(scramble + SHA1(SHA1(pw))), independently in Python.
  const auto theirs = python(
      "import hashlib;"
      "pw=b'" + password + "';sc=b'" + scramble + "';"
      "s1=hashlib.sha1(pw).digest();s2=hashlib.sha1(s1).digest();"
      "tok=hashlib.sha1(sc+s2).digest();"
      "print(bytes(a^b for a,b in zip(s1,tok)).hex())");
  if (!theirs) {
    std::printf("    SKIP native_password cross-check (venv absent)\n");
    return;
  }
  if (ours != *theirs) std::printf("    ours=%s theirs=%s\n", ours.c_str(), theirs->c_str());
  LB_CHECK(ours == *theirs);
  LB_CHECK(ours.size() == 40);  // 20 bytes
  // An empty password sends nothing at all, rather than a hash of "".
  LB_CHECK(lb::mysql::native_password_scramble("", scramble).empty());
}

LB_TEST(mysql_caching_sha2_matches_the_documented_algorithm) {
  const std::string password = "s3cr3t-pa55";
  const std::string scramble = "ABCDEFGHIJKLMNOPQRST";
  const auto ours = hex(lb::mysql::caching_sha2_scramble(password, scramble));

  // SHA256(pw) XOR SHA256(SHA256(SHA256(pw)) + scramble) — note the scramble comes
  // second here, unlike native_password, which is an easy thing to get backwards.
  const auto theirs = python(
      "import hashlib;"
      "pw=b'" + password + "';sc=b'" + scramble + "';"
      "d1=hashlib.sha256(pw).digest();d2=hashlib.sha256(d1).digest();"
      "tok=hashlib.sha256(d2+sc).digest();"
      "print(bytes(a^b for a,b in zip(d1,tok)).hex())");
  if (!theirs) {
    std::printf("    SKIP caching_sha2 cross-check (venv absent)\n");
    return;
  }
  if (ours != *theirs) std::printf("    ours=%s theirs=%s\n", ours.c_str(), theirs->c_str());
  LB_CHECK(ours == *theirs);
  LB_CHECK(ours.size() == 64);  // 32 bytes
  LB_CHECK(lb::mysql::caching_sha2_scramble("", scramble).empty());
  // The two plugins must not agree: they are different algorithms over the same
  // inputs, and confusing them is a silent auth failure.
  LB_CHECK(lb::mysql::caching_sha2_scramble(password, scramble) !=
           lb::mysql::native_password_scramble(password, scramble));
}

LB_TEST(mysql_capabilities_never_ask_for_local_infile) {
  lb::mysql::Handshake server;
  server.capabilities = 0xFFFFFFFF;  // a server offering everything
  const auto caps = lb::mysql::negotiate_capabilities(server, /*want_tls=*/false, /*want_db=*/true);
  // LOCAL INFILE lets the server ask this client for a file. Nothing here needs it,
  // so it is never requested.
  LB_CHECK((caps & lb::mysql::kLocalFiles) == 0);
  LB_CHECK((caps & lb::mysql::kProtocol41) != 0);
  LB_CHECK((caps & lb::mysql::kConnectWithDB) != 0);
  LB_CHECK((caps & lb::mysql::kSSL) == 0);  // not asked for

  const auto tls = lb::mysql::negotiate_capabilities(server, /*want_tls=*/true, /*want_db=*/false);
  LB_CHECK((tls & lb::mysql::kSSL) != 0);
  LB_CHECK((tls & lb::mysql::kConnectWithDB) == 0);
}

LB_TEST(mysql_capabilities_do_not_claim_what_the_server_lacks) {
  lb::mysql::Handshake server;
  server.capabilities = lb::mysql::kProtocol41 | lb::mysql::kSecureConnection;
  const auto caps = lb::mysql::negotiate_capabilities(server, /*want_tls=*/true, /*want_db=*/true);
  // The server did not offer TLS, so asking for it would just fail the handshake.
  LB_CHECK((caps & lb::mysql::kSSL) == 0);
  LB_CHECK((caps & lb::mysql::kDeprecateEof) == 0);
}

LB_TEST(mysql_handshake_response_has_the_shape_the_server_expects) {
  lb::mysql::Handshake server;
  server.capabilities = 0xFFFFFFFF;
  server.charset = 45;
  server.auth_data = "ABCDEFGHIJKLMNOPQRST";
  server.auth_plugin = "caching_sha2_password";
  const auto caps = lb::mysql::negotiate_capabilities(server, false, true);
  const auto body = lb::mysql::handshake_response(server, "lb", "pw", "app", false, caps);

  lb::mysql::Reader r(bytes_of(body));
  LB_CHECK(r.u32() == caps);
  LB_CHECK(r.u32() == lb::mysql::kMaxPayload);
  LB_CHECK(r.u8() == 45);
  r.skip(23);
  LB_CHECK(r.cstr() == "lb");
  bool null = false;
  const auto auth = r.lenenc_str(&null);
  LB_CHECK(auth.size() == 32);  // caching_sha2 scramble
  LB_CHECK(r.cstr() == "app");
  LB_CHECK(r.cstr() == "caching_sha2_password");
  LB_CHECK(r.ok());
  LB_CHECK(r.remaining() == 0);
}

LB_TEST(mysql_tls_handshake_response_is_truncated_before_the_credentials) {
  // With TLS the first response carries only the capability block: the rest of the
  // login goes over the encrypted channel, so a password must never appear here.
  lb::mysql::Handshake server;
  server.capabilities = 0xFFFFFFFF;
  server.charset = 45;
  server.auth_data = "ABCDEFGHIJKLMNOPQRST";
  const auto caps = lb::mysql::negotiate_capabilities(server, true, true);
  const auto body = lb::mysql::handshake_response(server, "lb", "sekrit", "app", true, caps);
  LB_CHECK(body.size() == 32);
  LB_CHECK(body.find("sekrit") == std::string::npos);
  LB_CHECK(body.find("lb") == std::string::npos);
}

LB_TEST(mysql_parsers_survive_mutated_and_random_input) {
  // A deterministic stand-in for the fuzzer, so these parsers are exercised against
  // hostile bytes in builds without libFuzzer — and under ASan, where an over-read
  // becomes a failure rather than a silent read of adjacent memory. These packets
  // arrive before authentication completes, so the peer sending them is untrusted.
  //
  // Fixed LCG rather than a real PRNG: a failure here must reproduce.
  std::uint64_t seed = 0xD1B54A32D192ED03ULL;
  const auto next = [&seed]() -> std::uint8_t {
    seed = seed * 6364136223846793005ULL + 1442695040888963407ULL;
    return static_cast<std::uint8_t>(seed >> 33);
  };

  const auto exercise = [](const std::string& buf) {
    const auto payload = bytes_of(buf);
    (void)lb::mysql::parse_header(payload);
    if (auto hs = lb::mysql::parse_handshake(payload)) {
      (void)lb::mysql::native_password_scramble("pw", hs->auth_data);
      (void)lb::mysql::caching_sha2_scramble("pw", hs->auth_data);
      (void)lb::mysql::negotiate_capabilities(*hs, true, true);
    }
    (void)lb::mysql::is_ok(payload);
    (void)lb::mysql::is_eof(payload);
    if (lb::mysql::is_err(payload)) (void)lb::mysql::parse_err(payload);
    lb::mysql::Reader r(payload);
    while (r.ok() && r.remaining() > 0) {
      switch (r.u8() % 7) {
        case 0: (void)r.u16(); break;
        case 1: (void)r.u24(); break;
        case 2: (void)r.u32(); break;
        case 3: (void)r.u64(); break;
        case 4: (void)r.lenenc_int(); break;
        case 5: (void)r.lenenc_str(); break;
        default: (void)r.cstr(); break;
      }
    }
  };

  for (int i = 0; i < 3000; ++i) {
    std::string buf;
    const int len = next() % 96;
    for (int j = 0; j < len; ++j) buf.push_back(static_cast<char>(next()));
    exercise(buf);
  }

  // A well-formed handshake, then every truncation and single-byte mutation of it:
  // a truncated greeting is exactly what a hostile or broken peer sends.
  std::string good;
  good.push_back('\x0a');
  good += "8.0.36";
  good.push_back('\0');
  good += std::string("\x2a\x00\x00\x00", 4);
  good += "ABCDEFGH";
  good.push_back('\0');
  good += std::string("\x0d\xa2", 2);
  good.push_back('\x2d');
  good += std::string("\x02\x00", 2);
  good += std::string("\x08\x01", 2);
  good.push_back('\x15');
  good += std::string(10, '\0');
  good += "IJKLMNOPQRST";
  good.push_back('\0');
  good += "caching_sha2_password";
  good.push_back('\0');

  for (std::size_t cut = 0; cut <= good.size(); ++cut) exercise(good.substr(0, cut));
  for (std::size_t pos = 0; pos < good.size(); ++pos) {
    for (int k = 0; k < 3; ++k) {
      std::string m = good;
      m[pos] = static_cast<char>(next());
      exercise(m);
    }
  }
  LB_CHECK(true);  // reaching here without a crash or sanitizer report is the assertion
}
