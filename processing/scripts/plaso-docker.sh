#!/usr/bin/env bash
# located at /usr/local/bin/plaso-docker.sh
set -euo pipefail
IMAGE="${TS_LOG2TIMELINE_IMAGE:-log2timeline/plaso:20250918}"
DATA_ROOT="${TS_DATA_ROOT:-/mnt/timesketch_data}"
TEMP_ROOT="${TS_TEMP_ROOT:-/tmp/plaso}"
MAPPINGS_SRC="${TS_OPENSEARCH_MAPPINGS:-/etc/timesketch/plaso.mappings}"

mkdir -p "${DATA_ROOT}" "${TEMP_ROOT}"

docker_args=(
  --rm
  -u "$(id -u)":"$(id -g)"
  -v "${PWD}:/data"
  -v "${DATA_ROOT}:${DATA_ROOT}"
  -v "${TEMP_ROOT}:${TEMP_ROOT}"
  -v /mnt/plaso:/mnt/plaso
  -v /tmp:/tmp
  -v /etc/localtime:/etc/localtime:ro
  --add-host "timesketch-poc-opensearch-cluster:10.19.160.54"
)

if [[ -f "${MAPPINGS_SRC}" ]]; then
  docker_args+=(-v "${MAPPINGS_SRC}:/etc/timesketch/plaso.mappings:ro")
fi

if [[ -d /opt/plaso/data ]]; then
  docker_args+=(-v /opt/plaso/data:/opt/plaso/data:ro)
fi

docker run "${docker_args[@]}" "${IMAGE}" "$@"