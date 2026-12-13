#!/usr/bin/env bash
# Build release archives locally. This script never uploads or runs omp-bridge.
set -euo pipefail

fail() {
  printf 'package: %s\n' "$*" >&2
  exit 1
}

[[ $# -eq 1 ]] || fail 'usage: bash scripts/package.sh /absolute/fresh/output-dir'
case "$1" in
  /*) output=$1 ;;
  *) fail 'output directory must be absolute' ;;
esac

script_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)
project_dir=$(cd -- "$script_dir/.." && pwd -P)
[[ "$PWD" -ef "$project_dir" ]] || fail 'run this script from the project root'
for source_file in go.mod LICENSE NOTICE README.md; do
  [[ -f "$source_file" ]] || fail "missing $source_file"
done
command -v go >/dev/null || fail 'Go 1.23 or newer is required'
if command -v sha256sum >/dev/null; then
  checksum=(sha256sum)
else
  command -v shasum >/dev/null || fail 'sha256sum or shasum is required'
  checksum=(shasum -a 256)
fi

# Normalize archive ownership without depending on the builder's login name.
# Both GNU tar (Linux) and bsdtar (macOS) are supported.
tar_version=$(tar --version)
case "$tar_version" in
  *'GNU tar'*) tar_options=(--format=ustar --owner=0 --group=0 --numeric-owner) ;;
  *bsdtar*) tar_options=(--format=ustar --uid 0 --gid 0 --uname root --gname root) ;;
  *) fail 'GNU tar or bsdtar is required' ;;
esac
export COPYFILE_DISABLE=1

[[ ! -L "$output" ]] || fail 'output directory must not be a symlink'
if [[ -e "$output" ]]; then
  [[ -d "$output" ]] || fail 'output path is not a directory'
else
  mkdir -p -- "$output"
fi
output=$(cd -- "$output" && pwd -P)
[[ -z $(find "$output"/. ! -name . -prune -print) ]] || fail 'output directory must be empty (including hidden files)'

# Only these explicitly named scratch files are removed, never user output.
members=(omp-bridge LICENSE NOTICE README.md GO-LICENSE)
scratch=$(mktemp -d /tmp/omp-release-XXXXXXXX)
cleanup() {
  local member
  for member in "${members[@]}"; do
    rm -f -- "$scratch/stage/$member" "$scratch/verify/$member"
  done
  rmdir -- "$scratch/stage" "$scratch/verify" "$scratch"
}
trap cleanup EXIT
mkdir -- "$scratch/stage" "$scratch/verify"
cp -- LICENSE NOTICE README.md "$scratch/stage/"
# This is the license of the actual compiler selected by Go, not a stale copy.
go version
goroot=$(go env GOROOT)
go_license="$goroot/LICENSE"
# Arch's Go package stores its license separately from this exact GOROOT.
if [[ "$goroot" == /usr/lib/go && ! -e "$go_license" && -f /usr/share/licenses/go/LICENSE && -s /usr/share/licenses/go/LICENSE ]]; then
  go_license=/usr/share/licenses/go/LICENSE
fi
[[ -f "$go_license" && -s "$go_license" ]] || fail 'selected Go toolchain has no nonempty LICENSE'
cp -- "$go_license" "$scratch/stage/GO-LICENSE"
chmod 644 "$scratch/stage/LICENSE" "$scratch/stage/NOTICE" "$scratch/stage/README.md" "$scratch/stage/GO-LICENSE"
expected_members=$(printf '%s\n' "${members[@]}")
archives=()

for target_os in linux darwin; do
  for target_arch in amd64 arm64; do
    archive="omp-bridge_${target_os}_${target_arch}.tar.gz"
    printf 'Building %s/%s\n' "$target_os" "$target_arch"
    CGO_ENABLED=0 GOOS="$target_os" GOARCH="$target_arch" GOWORK=off GOFLAGS='' \
      go build -trimpath -buildvcs=false -o "$scratch/stage/omp-bridge" .
    chmod 755 "$scratch/stage/omp-bridge"
    tar "${tar_options[@]}" -czf "$output/$archive" -C "$scratch/stage" -- "${members[@]}"
    [[ $(tar -tzf "$output/$archive") == "$expected_members" ]] || fail "unexpected archive entries: $archive"
    tar -xzf "$output/$archive" -C "$scratch/verify"
    [[ -x "$scratch/verify/omp-bridge" ]] || fail "binary is not executable: $archive"
    for member in "${members[@]}"; do
      [[ -f "$scratch/verify/$member" && ! -L "$scratch/verify/$member" ]] || fail "invalid archive member: $member"
      cmp -- "$scratch/stage/$member" "$scratch/verify/$member"
      rm -- "$scratch/verify/$member"
    done
    archives+=("$archive")
  done
done

(
  cd -- "$output"
  "${checksum[@]}" "${archives[@]}" > SHA256SUMS
  "${checksum[@]}" -c SHA256SUMS
)
printf 'Created four verified archives and SHA256SUMS in %s\n' "$output"
