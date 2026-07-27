# Setup on a fresh machine

Everything needed to build, test, and continue development.

## 1. Toolchain

**macOS**

```sh
brew install cmake libpq openssl@3 curl zstd
# libpq is keg-only, so CMake needs pointing at it (see the build step below)
```

**Ubuntu / Debian**

```sh
sudo apt-get update
sudo apt-get install -y build-essential cmake libpq-dev libssl-dev libcurl4-openssl-dev libzstd-dev
```

A C++23 compiler is required: GCC 13+, Clang 16+, or Apple Clang 15+.

## 2. Build and test

```sh
git clone https://github.com/giangstrider/lightbytes.git
cd lightbytes

cmake -B build                                        # Linux
cmake -B build -DPostgreSQL_ROOT=$(brew --prefix libpq)   # macOS

cmake --build build -j
ctest --test-dir build --output-on-failure
./build/lightbytes check --offline --config config/lightbytes.example.toml
```

Expect ~73 unit tests passing. Four of them cross-check against pyarrow/pyjwt
and will report `SKIP` until step 3.

## 3. Verification venv (optional but recommended)

Enables the independent checks on the Parquet writer and JWT signer. Without
it those tests skip rather than fail, so the suite still goes green — which
means a fresh machine can pass without ever exercising them. Worth setting up.

```sh
python3 -m venv /tmp/lbverify
/tmp/lbverify/bin/pip install pyarrow pyjwt cryptography
```

The path `/tmp/lbverify` is hard-coded in the tests.

## 4. Integration rigs (Docker)

These need Docker and pull `postgres:13`–`postgres:17` images (~2 GB total,
plus room for container data — budget **10 GB free disk**; the original
development machine hit exactly this wall).

```sh
for r in check cdc snapshot ddl; do
  tests/integration/run_${r}_rig.sh ./build/lightbytes || echo "FAIL: $r"
done
```

Per-version:

```sh
PG_VERSION=13 tests/integration/run_cdc_rig.sh ./build/lightbytes
PG_VERSION=13 tests/integration/run_snapshot_rig.sh ./build/lightbytes
```

Knobs: `PG_VERSION`, `SRC_PORT`, `DST_PORT`, `RESTARTS` (cdc), `ROWS` (snapshot).

If Docker misbehaves, `docker system prune -a --volumes` reclaims the images
and container data these rigs leave behind.

## 5. Sanitizers and fuzzing

```sh
cmake -B build-asan -DCMAKE_BUILD_TYPE=Debug -DLB_SANITIZE=address && \
  cmake --build build-asan -j && ctest --test-dir build-asan --output-on-failure

cmake -B build-tsan -DCMAKE_BUILD_TYPE=Debug -DLB_SANITIZE=thread && \
  cmake --build build-tsan -j && ctest --test-dir build-tsan --output-on-failure

# libFuzzer needs real clang (Apple Clang does not ship it)
cmake -B build-fuzz -DCMAKE_CXX_COMPILER=clang++ -DLB_FUZZ=ON -DLB_BUILD_TESTS=OFF && \
  cmake --build build-fuzz -j --target fuzz_pgoutput && \
  ./build-fuzz/fuzz_pgoutput -runs=200000 -max_len=4096
```

## 6. Try it against a real pair of databases

```sh
docker run -d --name lb-src -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p 55001:5432 postgres:17 -c wal_level=logical -c max_replication_slots=4 -c max_wal_senders=4
docker run -d --name lb-dst -e POSTGRES_PASSWORD=lb -e POSTGRES_USER=lb -e POSTGRES_DB=app \
  -p 55002:5432 postgres:17

docker exec -i lb-src psql -U lb -d app <<'SQL'
CREATE TABLE public.users (id bigint PRIMARY KEY, email text, bio text);
INSERT INTO public.users SELECT g, 'u'||g||'@x.io', repeat('b',500)||g FROM generate_series(1,1000) g;
SQL

cat > /tmp/pipe.toml <<'TOML'
[source.postgres]
dsn         = "postgres://lb:lb@127.0.0.1:55001/app"
publication = "lightbytes_pub"
slot        = "lightbytes_demo"
[sink.postgres]
dsn = "postgres://lb:lb@127.0.0.1:55002/app"
[tables]
include = ["public.*"]
TOML

./build/lightbytes setup-source --config /tmp/pipe.toml
./build/lightbytes check        --config /tmp/pipe.toml
./build/lightbytes snapshot     --config /tmp/pipe.toml --verbose
./build/lightbytes run          --config /tmp/pipe.toml --until-caught-up --verbose
./build/lightbytes status       --config /tmp/pipe.toml
```

Leave `run` going without `--until-caught-up` and `curl localhost:7644/metrics`
in another shell to watch it stream.

## 7. Snowflake (experimental)

The HTTP paths have never run against a real account. To be the first:

1. Create a user with key-pair auth:
   ```sql
   ALTER USER lightbytes SET RSA_PUBLIC_KEY='MIIBIjANBg...';
   ```
   Generate the pair with
   `openssl genpkey -algorithm RSA -out rsa_key.p8 -pkeyopt rsa_keygen_bits:2048`
   and derive the public half with `openssl rsa -in rsa_key.p8 -pubout`.
2. Create an external stage on an S3 bucket you control (the SQL API cannot
   PUT to internal stages — that constraint is why SigV4 is in the codebase).
3. Fill in `[sink.snowflake]` in the config.
4. Expect to debug endpoint shapes and response parsing. Everything *below*
   the HTTP layer — Parquet, JWT, SigV4, SQL generation — is already verified.

The highest-value next step there is a rig like the Postgres ones, so the
sink stops being unverified.
