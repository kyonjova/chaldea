#!/usr/bin/env bash
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"

fail() {
  echo "release metadata check failed: $*" >&2
  exit 1
}

[ ! -e uplink/Cargo.lock ] || fail "stale uplink/Cargo.lock exists; workspace lockfile must live at Cargo.lock"

version="$(awk '
  /^\[workspace\.package\]/ { in_sec = 1; next }
  /^\[/ { in_sec = 0 }
  in_sec && /^version = "/ {
    gsub(/^version = "|"$/, "", $0)
    print
    exit
  }
' Cargo.toml)"

lock_version_for() {
  local pkg="$1"
  awk -v pkg="$pkg" '
    $0 == "name = \"" pkg "\"" {
      getline
      if ($0 ~ /^version = "/) {
        gsub(/^version = "|"$/, "", $0)
        print
        exit
      }
    }
  ' Cargo.lock
}

aurora_version="$(sed -En 's/^[[:space:]]*"version": "([^"]*)",$/\1/p' aurora/package.json | head -n 1)"

[ -n "$version" ] || fail "could not read [workspace.package].version from Cargo.toml"
[ -n "$aurora_version" ] || fail "could not read version from aurora/package.json"

for pkg in chaldea-uplink chaldea-prism chaldea-gateway; do
  lock_version="$(lock_version_for "$pkg")"
  [ -n "$lock_version" ] || fail "could not read $pkg version from Cargo.lock"
  [ "$version" = "$lock_version" ] || fail "Cargo.toml ($version) != Cargo.lock $pkg ($lock_version)"
done

[ "$version" = "$aurora_version" ] || fail "Cargo.toml ($version) != aurora/package.json ($aurora_version)"

awk '
  /^\[profile\.release\]/ { in_sec = 1; next }
  /^\[/ { in_sec = 0 }
  in_sec && /^[[:space:]]*panic[[:space:]]*=[[:space:]]*"unwind"([[:space:]]*(#.*)?)?$/ { found = 1 }
  END { exit !found }
' Cargo.toml || fail "root Cargo.toml [profile.release] must set panic = \"unwind\""

for member_toml in uplink/Cargo.toml crates/chaldea-prism/Cargo.toml gateway/Cargo.toml; do
  if grep -Eq '^[[:space:]]*\[profile\.' "$member_toml"; then
    fail "$member_toml must not define [profile.*] sections (Cargo ignores member profiles)"
  fi
done

uplink_tree="$(cargo tree -p chaldea-uplink --locked)" \
  || fail "cargo tree -p chaldea-uplink --locked failed"
if printf '%s\n' "$uplink_tree" | grep -Eq 'rusqlite|libsqlite3-sys'; then
  fail "chaldea-uplink dependency tree must not contain rusqlite or libsqlite3-sys"
fi

awk -v needle="## [$version]" 'index($0, needle) == 1 { found = 1 } END { exit !found }' CHANGELOG.md \
  || fail "CHANGELOG.md has no '## [$version]' section"

if [ "${GITHUB_REF_TYPE:-}" = "tag" ]; then
  tag="${GITHUB_REF_NAME:?GITHUB_REF_NAME is required for tag checks}"
  [ "$tag" = "v$version" ] || fail "tag '$tag' does not match version '$version' (expected v$version)"
  [ -s "docs/release-notes/$tag.md" ] || fail "missing docs/release-notes/$tag.md for tag $tag"
fi

echo "Release metadata OK: v$version (Rust workspace + Aurora, release profile, Uplink isolation, CHANGELOG)"
