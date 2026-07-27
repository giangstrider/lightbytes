#include "lb/format/parquet.hpp"

#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>

#include "lb_test.hpp"

namespace {

std::string write_sample(const std::string& path, lb::format::ParquetWriter::Compression comp) {
  lb::format::ParquetWriter w({"id", "email", "note"}, comp);
  const std::string a = "1", b = "alice@x.io", c = "hello";
  const std::string d = "2", e = "bob@x.io";
  const std::string f = "3", g = "tab\there \"quoted\" and ünïcodé";
  w.append_row({&a, &b, &c});
  w.append_row({&d, &e, nullptr});          // NULL in the last column
  w.append_row({&f, nullptr, &g});          // NULL in the middle
  const std::string bytes = w.finish();
  std::ofstream out(path, std::ios::binary | std::ios::trunc);
  out.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  return bytes;
}

}  // namespace

LB_TEST(parquet_has_magic_and_footer) {
  const auto path = (std::filesystem::temp_directory_path() / "lb_plain.parquet").string();
  const auto bytes = write_sample(path, lb::format::ParquetWriter::Compression::none);
  LB_CHECK(bytes.size() > 12);
  LB_CHECK(bytes.compare(0, 4, "PAR1") == 0);
  LB_CHECK(bytes.compare(bytes.size() - 4, 4, "PAR1") == 0);
}

LB_TEST(parquet_zstd_variant_is_smaller_on_repetitive_data) {
  lb::format::ParquetWriter plain({"v"}, lb::format::ParquetWriter::Compression::none);
  lb::format::ParquetWriter zstd({"v"}, lb::format::ParquetWriter::Compression::zstd);
  const std::string repetitive(2000, 'a');
  for (int i = 0; i < 50; ++i) {
    plain.append_row({&repetitive});
    zstd.append_row({&repetitive});
  }
  LB_CHECK(zstd.finish().size() < plain.finish().size());
}

LB_TEST(parquet_rle_levels_roundtrip_shape) {
  // All present: a single run of 3 -> varint(3<<1)=0x06, value 1.
  const auto all_set = lb::format::encode_rle_levels({1, 1, 1});
  LB_CHECK(all_set.size() == 2);
  LB_CHECK(static_cast<unsigned char>(all_set[0]) == 0x06);
  LB_CHECK(all_set[1] == 1);

  // Alternating values produce one run each.
  const auto alternating = lb::format::encode_rle_levels({1, 0, 1});
  LB_CHECK(alternating.size() == 6);
}

// The real check: pyarrow must be able to read what we wrote. Skipped (not
// failed) when the verification venv is absent, so the suite still runs on a
// machine without it.
LB_TEST(parquet_is_readable_by_pyarrow) {
  const char* python = "/tmp/lbverify/bin/python";
  if (!std::filesystem::exists(python)) {
    std::printf("    SKIP pyarrow verification (%s not present)\n", python);
    return;
  }
  for (const auto comp : {lb::format::ParquetWriter::Compression::none,
                          lb::format::ParquetWriter::Compression::zstd}) {
    const std::string name =
        comp == lb::format::ParquetWriter::Compression::zstd ? "lb_zstd" : "lb_plain";
    const auto path = (std::filesystem::temp_directory_path() / (name + ".parquet")).string();
    write_sample(path, comp);

    const std::string script =
        std::string(python) + " -c \"" +
        "import pyarrow.parquet as pq;"
        "t = pq.read_table('" + path + "');"
        "assert t.num_rows == 3, t.num_rows;"
        "assert t.column_names == ['id','email','note'], t.column_names;"
        "c = t.to_pydict();"
        "assert c['id'] == ['1','2','3'], c['id'];"
        "assert c['email'] == ['alice@x.io','bob@x.io',None], c['email'];"
        "assert c['note'][1] is None and c['note'][0] == 'hello', c['note'];"
        "assert 'ünïcodé' in c['note'][2], c['note'][2];"
        "print('pyarrow-ok')\" 2>&1";

    std::string output;
    if (FILE* pipe = ::popen(script.c_str(), "r")) {
      char buf[512];
      while (std::fgets(buf, sizeof(buf), pipe) != nullptr) output += buf;
      ::pclose(pipe);
    }
    const bool ok = output.find("pyarrow-ok") != std::string::npos;
    if (!ok) std::printf("    pyarrow said: %s\n", output.c_str());
    LB_CHECK(ok);
  }
}
