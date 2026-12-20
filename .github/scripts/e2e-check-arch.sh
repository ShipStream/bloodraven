#!/usr/bin/env bash
# Fail an E2E job whose runner or images are not the architecture it was
# asked to test.
#
#   e2e-check-arch.sh runner <amd64|arm64>
#   e2e-check-arch.sh images <amd64|arm64>
#
# An image of the wrong architecture loads into kind without complaint and
# only fails later as "exec format error" in a crash-looping pod, and an
# arm64 gate that silently ran amd64 images (an artifact from the wrong
# producer, a runner label that stopped meaning arm64) would pass without
# testing arm64 at all. Both are caught here, before the cluster exists.
set -euo pipefail

usage() { echo "usage: $0 runner|images amd64|arm64" >&2; exit 2; }
[ $# -eq 2 ] || usage
what="$1" want="$2"
case "$want" in amd64|arm64) ;; *) echo "::error::unsupported E2E architecture '$want' (amd64 or arm64)" >&2; exit 2 ;; esac

case "$what" in
  runner)
    case "$(uname -m)" in
      x86_64) have=amd64 ;;
      aarch64|arm64) have=arm64 ;;
      *) have="$(uname -m)" ;;
    esac
    if [ "$have" != "$want" ]; then
      echo "::error::runner is $have, the job was asked to test $want" >&2
      exit 1
    fi
    echo "runner architecture: $have"
    ;;
  images)
    # The images make e2e-images builds and _e2e.yml loads into kind.
    images=(bloodraven:playground bloodraven-sidecar:playground bloodraven-sidecar:playground-next
      bloodraven-counter:playground bloodraven-dashboard:playground bloodraven-dns-webhook:playground)
    bad=0
    for img in "${images[@]}"; do
      # A prebuilt artifact from before the -next tag existed lacks it;
      # _e2e.yml tags it from bloodraven-sidecar:playground afterwards.
      if ! docker image inspect "$img" >/dev/null 2>&1; then
        if [ "$img" = bloodraven-sidecar:playground-next ]; then
          echo "$img: not present"
          continue
        fi
        echo "::error::$img is not in the local image store" >&2
        bad=1
        continue
      fi
      have="$(docker image inspect --format '{{.Os}}/{{.Architecture}}' "$img")"
      echo "$img: $have"
      if [ "$have" != "linux/$want" ]; then
        echo "::error::$img is $have, the job was asked to test linux/$want" >&2
        bad=1
      fi
    done
    exit "$bad"
    ;;
  *) usage ;;
esac
