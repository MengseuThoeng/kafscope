#!/bin/sh
# Builds the UI once, then one binary per platform with the UI inside, packed
# into dist/ with a checksum file. Needs Node and Go.
# Usage: scripts/build-release.sh v0.1.0
set -eu
version=$1
root=$(cd "$(dirname "$0")/.." && pwd)
out=$root/dist
rm -rf "$out" && mkdir -p "$out"

(cd "$root/frontend" && npm ci --no-fund --no-audit && npm run build)
web=$root/backend/internal/web/dist
find "$web" -mindepth 1 ! -name .gitkeep -exec rm -rf {} +
cp -R "$root/frontend/dist/." "$web/"

for platform in linux/amd64 linux/arm64 darwin/amd64 darwin/arm64 windows/amd64 windows/arm64; do
  os=${platform%/*} arch=${platform#*/}
  name=kafscope_${version#v}_${os}_${arch}
  dir=$out/$name
  exe=kafscope
  [ "$os" = windows ] && exe=kafscope.exe
  mkdir -p "$dir"
  (cd "$root/backend" && CGO_ENABLED=0 GOOS=$os GOARCH=$arch \
    go build -trimpath -ldflags "-s -w -X main.version=$version" -o "$dir/$exe" ./cmd/kafscope)
  cp "$root/LICENSE" "$root/README.md" "$dir/"
  if [ "$os" = windows ]; then
    (cd "$out" && zip -qr "$name.zip" "$name")
  else
    tar -C "$out" -czf "$out/$name.tar.gz" "$name"
  fi
  rm -rf "$dir"
done

(cd "$out" && sha256sum kafscope_* > checksums.txt)
ls -l "$out"
