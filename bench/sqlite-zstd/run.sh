#!/bin/sh
# Builds the sqlite-zstd extension from its crates.io tarball and runs
# the benchmark. The tarball's own Cargo.lock pins zstd-sys
# 2.0.1+zstd.1.5.2; newer zstd-sys releases no longer compile
# sqlite-zstd 0.3.5's zstd-safe dependency.
set -eu
cd "$(dirname "$0")"
WORK="${TMPDIR:-/tmp}/rustlog-sqlite-zstd-ext"
mkdir -p "$WORK"
if [ ! -f "$WORK/libsqlite_zstd.so" ]; then
  curl -sL https://crates.io/api/v1/crates/sqlite-zstd/0.3.5/download -o "$WORK/sqlite-zstd.crate"
  tar -xzf "$WORK/sqlite-zstd.crate" -C "$WORK"
  (cd "$WORK/sqlite-zstd-0.3.5" && cargo build --release --features build_extension)
  cp "$WORK/sqlite-zstd-0.3.5/target/release/libsqlite_zstd.so" "$WORK/"
fi
cargo run --release -- "${1:-100000}" "$WORK/libsqlite_zstd.so"
