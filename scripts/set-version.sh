#!/usr/bin/env bash
# Stamp a release version into the workspace, so every binary reports it in
# --version. The release workflow runs this on its checkout; the committed
# version stays as it is.
#
#   scripts/set-version.sh 0.1.3
set -euo pipefail

version="${1:?usage: set-version.sh X.Y.Z}"
version="${version#v}"
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+$ ]] || { echo "not a version: $version" >&2; exit 1; }
cd "$(dirname "$0")/.."

# Every crate takes `version.workspace = true`: one line to change.
awk -v v="$version" '
  /^\[workspace\.package\]/ { p = 1; print; next }
  /^\[/ { p = 0 }
  p && /^version = "/ { print "version = \"" v "\""; p = 0; next }
  { print }
' Cargo.toml > Cargo.toml.tmp && mv Cargo.toml.tmp Cargo.toml

# Keep Cargo.lock in step, so `cargo build --locked` still works.
awk -v v="$version" '
  /^name = "cheaptable(-[a-z]+)*"$/ { ours = 1; print; next }
  ours && /^version = "/ { print "version = \"" v "\""; ours = 0; next }
  { ours = (ours && $0 != "") ? ours : 0; print }
' Cargo.lock > Cargo.lock.tmp && mv Cargo.lock.tmp Cargo.lock

grep -q "^version = \"$version\"" Cargo.toml || { echo "Cargo.toml was not stamped" >&2; exit 1; }
echo "stamped version $version"
