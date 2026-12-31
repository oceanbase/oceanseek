#!/bin/sh
# Build target/release/oceanfs, linked statically if possible.
#
# Most of the time of a command such as `fork` goes into starting its process, and much of
# that into loading the C library. A static program saves this. It needs a static C
# library, which Debian and Ubuntu install along with the compiler and others package
# separately (glibc-static). Without one, this builds the same program linked dynamically.
set -eu
cd "$(dirname "$0")"
host=$(rustc -vV | sed -n 's/^host: //p')
flags="-C target-feature=+crt-static -C relocation-model=static"

probe=$(mktemp -d)
trap 'rm -rf "$probe"' EXIT
if echo 'fn main() {}' | rustc $flags --crate-name probe -o "$probe/probe" - 2>/dev/null && "$probe/probe"; then
    # With --target the flags do not apply to procedural macros, which cannot be static.
    RUSTFLAGS="$flags" cargo build --release --target "$host"
    mkdir -p target/release
    cp -f "target/$host/release/oceanfs" target/release/oceanfs
else
    echo "build.sh: no static C library found, linking dynamically" >&2
    cargo build --release
fi
echo "built $PWD/target/release/oceanfs"
