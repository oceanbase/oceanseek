#!/bin/sh
# Copyright (c) 2026 OceanBase.
# SPDX-License-Identifier: Apache-2.0
#
# Build target/release/oceanfs. A statically linked program starts in half the time, and every
# command starts one. Without a static C library, this falls back to an ordinary build.
set -e
cd "$(dirname "$0")"
host=$(rustc -vV | sed -n 's/^host: //p')
case $host in
*-linux-gnu)
    flags="-C target-feature=+crt-static -C relocation-model=static"
    # A target separates these flags from build scripts, which must stay dynamic.
    if RUSTFLAGS="$flags" cargo build --release --locked --target "$host"; then
        mkdir -p target/release
        cp "target/$host/release/oceanfs" target/release/oceanfs.new
        mv target/release/oceanfs.new target/release/oceanfs
        exit 0
    fi
    echo "No static C library found. Building a dynamically linked program." >&2
    ;;
esac
cargo build --release --locked
