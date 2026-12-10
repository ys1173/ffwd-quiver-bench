#!/usr/bin/env bash
# Build the kit's two images for linux/amd64 and linux/arm64, push them to the registry, and
# pin their digests in kit/images.json. Maintainers only; customers just pull.
#
#   QUIVER_SRC=../quiver QUIVER_REV=2fdc7ee LOADER_TAG=0.1.0 tools/publish-images.sh
#
# QUIVER_SRC  a Quiver source checkout at QUIVER_REV (not part of this repo)
# REGISTRY    default ghcr.io/ys1173
# Needs `docker login` to the registry with permission to push (GHCR: a token with
# write:packages). On an arm64 Mac the amd64 builds run under emulation and take a while.
# A per-arch image already built locally (qbench/quiver:<rev>-<arch>, <loader>:<tag>-<arch>)
# is reused; delete it to force a rebuild.
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"; ROOT="$(cd "$HERE/.." && pwd)"
REG="${REGISTRY:-ghcr.io/ys1173}"
: "${QUIVER_SRC:?set QUIVER_SRC to a Quiver checkout}" "${QUIVER_REV:?set QUIVER_REV}" "${LOADER_TAG:?set LOADER_TAG}"
Q="$REG/ffwd-quiver"; L="$REG/ffwd-quiver-bench-loader"
say(){ echo "[publish $(date +%H:%M:%S)] $*"; }

have(){ docker image inspect "$1" >/dev/null 2>&1; }
for arch in arm64 amd64; do
  have "$Q:$QUIVER_REV-$arch" || { say "building Quiver $QUIVER_REV for $arch";
    docker buildx build --platform "linux/$arch" -f "$HERE/quiver.Dockerfile" --build-arg QUIVER_REV="$QUIVER_REV" \
      -t "$Q:$QUIVER_REV-$arch" --load "$QUIVER_SRC"; }
  have "$L:$LOADER_TAG-$arch" || { say "building the loader for $arch";
    docker buildx build --platform "linux/$arch" -t "$L:$LOADER_TAG-$arch" --load "$ROOT/kit/loaders"; }
done
for img in "$Q:$QUIVER_REV" "$L:$LOADER_TAG"; do
  for arch in arm64 amd64; do
    got=$(docker image inspect -f '{{.Architecture}}' "$img-$arch"); [ "$got" = "$arch" ] || { echo "$img-$arch is $got"; exit 1; }
    say "pushing $img-$arch"; docker push -q "$img-$arch" >/dev/null
  done
  say "creating the multi-arch tag $img"
  # The source annotation on the index links the package to the repo (GHCR), so a private
  # package is readable by the repo's collaborators.
  docker buildx imagetools create -t "$img" \
    --annotation "index:org.opencontainers.image.source=${SOURCE_URL:-https://github.com/ys1173/ffwd-quiver-bench}" \
    --annotation "index:org.opencontainers.image.description=${img##*/}, part of ffwd-quiver-bench" \
    "$img-arm64" "$img-amd64"
done
digest(){ docker buildx imagetools inspect "$1" --format '{{json .Manifest}}' | python3 -c 'import json,sys; print(json.load(sys.stdin)["digest"])'; }
QD=$(digest "$Q:$QUIVER_REV"); LD=$(digest "$L:$LOADER_TAG")
python3 - "$ROOT/kit/images.json" "$Q:$QUIVER_REV@$QD" "$QUIVER_REV" "$L:$LOADER_TAG@$LD" "$LOADER_TAG" <<'PY'
import json, sys
p, q, qv, l, lv = sys.argv[1:]
json.dump({"quiver": {"ref": q, "version": qv}, "loader": {"ref": l, "version": lv}}, open(p, "w"), indent=2)
open(p, "a").write("\n")
PY
say "pinned in kit/images.json:"; cat "$ROOT/kit/images.json"
