#include "lb/pgoutput/frame.hpp"

#include <cstring>
#include <vector>

#include "lb_test.hpp"

namespace {

std::vector<std::byte> frame_of(char tag, std::size_t total_len) {
  std::vector<std::byte> f(total_len, std::byte{0});
  f[0] = static_cast<std::byte>(tag);
  return f;
}

}  // namespace

LB_TEST(frame_rejects_empty) {
  const auto r = lb::pgoutput::classify({});
  LB_CHECK(!r.has_value());
  if (!r) LB_CHECK(r.error().cls == lb::ErrorClass::decode);
}

LB_TEST(frame_rejects_unknown_tag) {
  const auto f = frame_of('Z', 32);
  const auto r = lb::pgoutput::classify(f);
  LB_CHECK(!r.has_value());
}

LB_TEST(frame_accepts_minimal_begin) {
  // Begin: tag + finalLSN(8) + commitTs(8) + xid(4) = 21 bytes
  const auto f = frame_of('B', 21);
  const auto r = lb::pgoutput::classify(f);
  LB_CHECK(r.has_value());
  if (r) LB_CHECK(r->type == lb::pgoutput::MsgType::begin);
}

LB_TEST(frame_rejects_truncated_begin) {
  const auto f = frame_of('B', 20);
  LB_CHECK(!lb::pgoutput::classify(f).has_value());
}

LB_TEST(frame_min_lengths_cover_all_tags) {
  const char tags[] = {'B', 'M', 'C', 'O', 'R', 'Y', 'I', 'U', 'D', 'T',
                       'S', 'E', 'c', 'A', 'b', 'P', 'K', 'r', 'p'};
  for (const char t : tags) {
    LB_CHECK(lb::pgoutput::is_known(static_cast<std::uint8_t>(t)));
    const auto min = lb::pgoutput::min_length(static_cast<lb::pgoutput::MsgType>(t));
    LB_CHECK(min >= 1);
    // At exactly min length the frame classifies; below it, it is rejected.
    LB_CHECK(lb::pgoutput::classify(frame_of(t, min)).has_value());
    if (min > 1) LB_CHECK(!lb::pgoutput::classify(frame_of(t, min - 1)).has_value());
  }
}

LB_TEST(frame_stream_stop_is_one_byte) {
  const auto f = frame_of('E', 1);
  const auto r = lb::pgoutput::classify(f);
  LB_CHECK(r.has_value());
  if (r) LB_CHECK(r->type == lb::pgoutput::MsgType::stream_stop);
}

LB_TEST(big_endian_loaders) {
  const std::byte bytes[] = {std::byte{0x12}, std::byte{0x34}, std::byte{0x56}, std::byte{0x78},
                             std::byte{0x9A}, std::byte{0xBC}, std::byte{0xDE}, std::byte{0xF0}};
  LB_CHECK(lb::pgoutput::load_be16(bytes) == 0x1234u);
  LB_CHECK(lb::pgoutput::load_be32(bytes) == 0x12345678u);
  LB_CHECK(lb::pgoutput::load_be64(bytes) == 0x123456789ABCDEF0ull);
}
