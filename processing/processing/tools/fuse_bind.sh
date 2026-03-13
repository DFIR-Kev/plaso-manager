#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "Usage: fuse_bind.sh <source_mount> <target_dir>" >&2
  exit 1
fi

SRC=$(realpath "$1")
DST=$(realpath -m "$2")

if [[ ! -d "${SRC}" ]]; then
  echo "[!] Source ${SRC} does not exist or is not a directory." >&2
  exit 2
fi

mkdir -p "${DST}"
systemd-run --collect --unit="fuse-bind-$(basename "${DST}")" \
  --description="Bind ${SRC} to ${DST}" \
  /bin/mount --bind "${SRC}" "${DST}"

