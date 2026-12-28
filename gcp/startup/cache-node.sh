#!/usr/bin/env bash
# Run once on an isolated x64 builder cloned from the unregistered runner image.
set -euo pipefail
trap 'echo "GHBUILD-FAILED-line-$LINENO" | tee /dev/ttyS0' ERR

version=26.15.1
release=26.15.1-50210310702
sha256=79366ecefb2fcb19866c9ce13e0af0a8d8ed5f8865898f804f624eeeadc50eb1
archive="node-$version-linux-x64.tar.gz"
root=/actions-runner
tools="$root/_work/_tool"
target="$tools/node/$version"

cd "$root"
test "$(uname -m)" = x86_64
test ! -e .runner
test ! -e .credentials
test ! -e "$target"
sudo -Hu runner test -w _diag
test "$(sudo -Hu runner ./bin/Runner.Listener --version)" = "2.339.1"
echo GHBUILD-START | tee /dev/ttyS0

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
curl --retry 3 --max-time 120 -fsSL "https://github.com/actions/node-versions/releases/download/$release/$archive" -o "$tmp/$archive"
echo "$sha256  $tmp/$archive" | sha256sum --check -
echo GHBUILD-ARCHIVE-VERIFIED | tee /dev/ttyS0
install -d -o runner -g runner "$root/_work" "$tools" "$tools/node" "$target" "$target/x64"
tar --no-same-owner --extract --gzip --file "$tmp/$archive" --directory "$target/x64" --exclude=setup.sh
bin="$target/x64/bin"
test "$(sudo -Hu runner "$bin/node" --version)" = "v$version"
test "$(sudo -Hu runner "$bin/node" "$bin/npm" --version)" = "11.21.3"
# setup-node only accepts a complete tool cache entry. Other versions still use its download fallback.
touch "$target/x64.complete"
rm -f "$tmp/$archive"
sync
echo GHBUILD-READY-node-26.15.1 | tee /dev/ttyS0
systemctl --no-block poweroff
