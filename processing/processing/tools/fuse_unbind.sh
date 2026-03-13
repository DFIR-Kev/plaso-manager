#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo "Usage: fuse_unbind.sh <target_dir>" >&2
  exit 1
fi

DST=$(realpath "$1")

if mountpoint -q "${DST}"; then
  systemd-run --collect --unit="fuse-unbind-$(basename "${DST}")" \
    --description="Unbind ${DST}" \
    /bin/umount "${DST}"
fi

