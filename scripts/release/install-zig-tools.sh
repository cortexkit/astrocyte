#!/usr/bin/env bash
# Install the pinned Linux build tools and print their bin directories.
set -euo pipefail

zig_version=0.15.2
zigbuild_version=0.23.0
arch=$(uname -m)
case "$arch" in
  x86_64)
    zig_sha=02aa270f183da276e5b5920b1dac44a63f1a49e55050ebde3aecc9eb82f93239
    zigbuild_sha=c636e4f72b6f40a40ddf0414c8c6056f78b87eea3be0edf01f08d65fa028a373
    ;;
  aarch64)
    zig_sha=958ed7d1e00d0ea76590d27666efbf7a932281b3d7ba0c6b01b0ff26498f667f
    zigbuild_sha=5917d5416884cba0f23c2653016f7f2df2ec04e74eb6b259598fecc066f8c429
    ;;
  *) echo "unsupported Zig tool host architecture: $arch" >&2; exit 1 ;;
esac

directory=$1
mkdir -p "$directory"
cd "$directory"
zig="zig-$arch-linux-$zig_version"
zigbuild="cargo-zigbuild-$arch-unknown-linux-gnu"
curl --fail --silent --show-error --location --retry 3 -o "$zig.tar.xz" \
  "https://ziglang.org/download/$zig_version/$zig.tar.xz"
curl --fail --silent --show-error --location --retry 3 -o "$zigbuild.tar.xz" \
  "https://github.com/rust-cross/cargo-zigbuild/releases/download/v$zigbuild_version/$zigbuild.tar.xz"
sha256sum --check >&2 <<EOF
$zig_sha  $zig.tar.xz
$zigbuild_sha  $zigbuild.tar.xz
EOF
tar -xJf "$zig.tar.xz"
tar -xJf "$zigbuild.tar.xz"
printf '%s\n' "$PWD/$zig" "$PWD/$zigbuild"
