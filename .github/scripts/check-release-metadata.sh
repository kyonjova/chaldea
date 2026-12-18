#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"

version="$(sed -n 's/^version = "\(.*\)"$/\1/p' uplink/Cargo.toml | head -n 1)"
lock_version="$(awk '
  /^name = "chaldea-uplink"$/ {
    getline
    if ($0 ~ /^version = "/) {
      gsub(/^version = "|"$/, "", $0)
      print
      exit
    }
  }
' uplink/Cargo.lock)"
aurora_version="$(sed -En 's/^[[:space:]]*"version": "([^"]*)",$/\1/p' aurora/package.json | head -n 1)"

fail() {
  echo "release metadata check failed: $*" >&2
  exit 1
}

[ -n "$version" ] || fail "could not read version from uplink/Cargo.toml"
[ -n "$lock_version" ] || fail "could not read chaldea-uplink version from uplink/Cargo.lock"
[ -n "$aurora_version" ] || fail "could not read version from aurora/package.json"

[ "$version" = "$lock_version" ] || fail "uplink/Cargo.toml ($version) != uplink/Cargo.lock ($lock_version)"
[ "$version" = "$aurora_version" ] || fail "uplink/Cargo.toml ($version) != aurora/package.json ($aurora_version)"

awk -v needle="## [$version]" 'index($0, needle) == 1 { found = 1 } END { exit !found }' CHANGELOG.md \
  || fail "CHANGELOG.md has no '## [$version]' section"

if [ "${GITHUB_REF_TYPE:-}" = "tag" ]; then
  tag="${GITHUB_REF_NAME:?GITHUB_REF_NAME is required for tag checks}"
  [ "$tag" = "v$version" ] || fail "tag '$tag' does not match version '$version' (expected v$version)"
  [ -s "docs/release-notes/$tag.md" ] || fail "missing docs/release-notes/$tag.md for tag $tag"
fi

echo "Release metadata OK: v$version (Uplink + Aurora, CHANGELOG section present)"
