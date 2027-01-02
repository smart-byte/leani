#!/bin/sh
set -eu

if [ "$#" -ne 1 ]; then
  echo "usage: $0 INSTALLATION_DIRECTORY" >&2
  exit 2
fi

version=0.9.154
case "$(uname -s)-$(uname -m)" in
  Darwin-*) platform=universal-apple-darwin; checksum=0418664e66de28e13d9e2cf8c3e0db947b2f59c6d5133c593538aef4e23f4ca8 ;;
  Linux-x86_64) platform=x86_64-unknown-linux-gnu; checksum=4168dffaa1d41dd9490c7027e4f59fe654d0a139cebcc96bf418d42c7c4b0e31 ;;
  *) echo "use cargo install cargo-nextest --version $version --locked on this platform" >&2; exit 1 ;;
esac

work_directory=$(mktemp -d)
trap 'rm -rf "$work_directory"' EXIT HUP INT TERM
package="cargo-nextest-$version-$platform.tar.gz"
curl --fail --silent --show-error --location \
  "https://github.com/nextest-rs/nextest/releases/download/cargo-nextest-$version/$package" \
  --output "$work_directory/$package"
if command -v sha256sum >/dev/null 2>&1; then
  printf '%s  %s\n' "$checksum" "$work_directory/$package" | sha256sum -c -
else
  printf '%s  %s\n' "$checksum" "$work_directory/$package" | shasum -a 256 -c -
fi
tar -xzf "$work_directory/$package" -C "$work_directory"
mkdir -p "$1"
install -m 755 "$work_directory/cargo-nextest" "$1/cargo-nextest"
