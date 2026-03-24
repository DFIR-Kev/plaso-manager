#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
REPO_ROOT=$(realpath "${SCRIPT_DIR}/../..")
ENV_FILE_DEFAULT="${REPO_ROOT}/.timesketch_env"

if [[ $(id -u) -ne 0 ]]; then
  echo "[!] Please run this script as root (sudo)." >&2
  exit 1
fi

if ! command -v lsb_release >/dev/null 2>&1; then
  echo "[!] lsb_release not found; ensure this is an Ubuntu host." >&2
  exit 1
fi

DISTRO=$(lsb_release -is)
if [[ "${DISTRO}" != "Ubuntu" ]]; then
  echo "[!] This script targets Ubuntu; detected ${DISTRO}." >&2
  exit 1
fi

APT_PACKAGES=(
  software-properties-common
  ca-certificates
  curl
  gnupg
  lsb-release
  unzip
  p7zip-full
  p7zip-rar
  fuse-zip
  fuse3
  libarchive-tools
  tmux
  cifs-utils
  keyutils
  sleuthkit
  parallel
  zip
  git
  python3
  python3-pip
  python3-venv
  mono-complete
  jq
  # Build dependencies for mount-zip
  libboost-container-dev
  libicu-dev
  libfuse3-dev
  libzip-dev
  g++
  pkg-config
  make
  pandoc
  autoconf
  automake
  libtool
  libssl-dev
  libewf-dev
  libxml2-dev
  libre2-dev
  util-linux-extra
  flex
  bison
  build-essential
  archivemount
)

echo "[*] Updating apt cache..."
apt-get update -y
echo "[*] Installing apt dependencies..."
DEBIAN_FRONTEND=noninteractive apt-get install -y "${APT_PACKAGES[@]}"

# Ensure FUSE allows allow_other mounts.
if [[ ! -f /etc/fuse.conf ]]; then
  touch /etc/fuse.conf
fi
if ! grep -q "^user_allow_other" /etc/fuse.conf; then
  echo "user_allow_other" >> /etc/fuse.conf
  echo "[*] Enabled user_allow_other in /etc/fuse.conf."
fi

# Build mount-zip from source (required for IZE archive mounting).
MOUNT_ZIP_ROOT="/opt/mount-zip"
MOUNT_ZIP_REPO="https://github.com/google/mount-zip.git"
if ! command -v mount-zip >/dev/null 2>&1; then
  echo "[*] Building mount-zip from source..."
  if [[ ! -d "${MOUNT_ZIP_ROOT}/.git" ]]; then
    rm -rf "${MOUNT_ZIP_ROOT}"
    git clone "${MOUNT_ZIP_REPO}" "${MOUNT_ZIP_ROOT}"
  else
    git -C "${MOUNT_ZIP_ROOT}" pull --ff-only
  fi
  cd "${MOUNT_ZIP_ROOT}"
  make clean 2>/dev/null || true
  make
  make install
  cd - >/dev/null
  echo "[*] mount-zip built and installed."
else
  echo "[*] mount-zip already available in PATH."
fi

# Ensure statx is available (using tclahr/statx utility)
if ! command -v statx >/dev/null 2>&1; then
  echo "[!] statx not found; building from https://github.com/tclahr/statx ..."
  STATX_SRC="/tmp/statx-src"
  rm -rf "${STATX_SRC}"
  git clone https://github.com/tclahr/statx "${STATX_SRC}"
  if gcc -O2 -o /usr/local/bin/statx "${STATX_SRC}/statx.c"; then
    chmod 0755 /usr/local/bin/statx
    echo "[*] statx built and installed."
  else
    echo "[!] statx build failed; please check gcc/toolchain availability."
  fi
  rm -rf "${STATX_SRC}"
  if command -v statx >/dev/null 2>&1; then
    echo "[*] statx available at $(command -v statx)"
  else
    echo "[!] statx still not found after build; please check build logs."
  fi
fi

# Build bulk_extractor from source (not packaged on Ubuntu 24.04).
BULK_ROOT="/opt/bulk_extractor"
BULK_REPO="https://github.com/simsong/bulk_extractor.git"
if ! command -v bulk_extractor >/dev/null 2>&1; then
  echo "[*] Building bulk_extractor from source (this may take a while)..."
  rm -rf "${BULK_ROOT}"
  git clone --recurse-submodules "${BULK_REPO}" "${BULK_ROOT}"
  pushd "${BULK_ROOT}" >/dev/null
  ./bootstrap.sh
  ./configure
  make -j"$(nproc)"
  make install
  popd >/dev/null
  echo "[*] bulk_extractor built and installed."
else
  echo "[*] bulk_extractor already available in PATH."
fi

# Install .NET 9 runtime for the processing user (per SANS EZ Tools guide).
DOTNET_INSTALL_SCRIPT="/tmp/dotnet-install.sh"
DOTNET_CHANNEL="9.0"
if [[ ! -f "${DOTNET_INSTALL_SCRIPT}" ]]; then
  curl -sSL https://builds.dotnet.microsoft.com/dotnet/scripts/v1/dotnet-install.sh -o "${DOTNET_INSTALL_SCRIPT}"
  chmod +x "${DOTNET_INSTALL_SCRIPT}"
fi

DOTNET_BIN="/root/.dotnet/dotnet"
PROCESS_USER="${SUDO_USER:-}"
if [[ -n "${PROCESS_USER}" && "${PROCESS_USER}" != "root" ]]; then
  PROCESS_HOME=$(eval echo "~${PROCESS_USER}")
else
  PROCESS_HOME="/root"
fi
if [[ -n "${PROCESS_USER}" && "${PROCESS_USER}" != "root" ]]; then
  DOTNET_HOME="/home/${PROCESS_USER}/.dotnet"
  runuser -u "${PROCESS_USER}" -- "${DOTNET_INSTALL_SCRIPT}" --channel "${DOTNET_CHANNEL}"
  DOTNET_BIN="${DOTNET_HOME}/dotnet"
else
  "${DOTNET_INSTALL_SCRIPT}" --channel "${DOTNET_CHANNEL}"
fi

if [[ -x "${DOTNET_BIN}" ]]; then
  ln -sf "${DOTNET_BIN}" /usr/local/bin/dotnet
  echo "[*] .NET ${DOTNET_CHANNEL} installed; dotnet binary symlinked to /usr/local/bin/dotnet"
else
  echo "[!] dotnet binary not found after installation. Check ${DOTNET_BIN}."
fi
rm -f "${DOTNET_INSTALL_SCRIPT}"

if ! command -v docker >/dev/null 2>&1; then
  echo "[*] Docker not found, installing docker.io..."
  apt-get install -y docker.io
  systemctl enable --now docker
fi

if ! getent group docker >/dev/null 2>&1; then
  groupadd docker
fi
if [[ -n "${PROCESS_USER}" && "${PROCESS_USER}" != "root" ]]; then
  if id -u "${PROCESS_USER}" >/dev/null 2>&1; then
    usermod -aG docker "${PROCESS_USER}"
    echo "[*] Added ${PROCESS_USER} to the 'docker' group (log out/in to apply)."
  else
    echo "[!] ${PROCESS_USER} not found; skipping docker group membership."
  fi
else
  echo "[!] Could not detect a non-root user to add to the docker group. Run 'usermod -aG docker <user>'."
fi

PLASO_IMAGES=(
  "log2timeline/plaso:20260119"
)
echo "[*] Pulling log2timeline Docker images..."
for PLASO_IMAGE in "${PLASO_IMAGES[@]}"; do
  echo "[*] Pulling ${PLASO_IMAGE##*:}..."
  docker pull "${PLASO_IMAGE}"
done

# Use the newer image for extracting tag files (default for wrapper script)
PLASO_IMAGE="log2timeline/plaso:20260119"
TAG_DIR="/opt/plaso/data"
mkdir -p "${TAG_DIR}"
TAG_CONTAINER=$(docker create "${PLASO_IMAGE}" /bin/true 2>/dev/null) || TAG_CONTAINER=""
if [[ -n "${TAG_CONTAINER}" ]]; then
  copy_tag_file() {
    local tag_name="$1"
    local dest="${TAG_DIR}/${tag_name}"
    if [[ -f "${dest}" ]]; then
      echo "[*] Reusing existing ${dest}."
      return
    fi
    local copied="false"
    for candidate in \
      "/usr/share/plaso/${tag_name}" \
      "/usr/share/plaso/data/${tag_name}" \
      "/usr/local/lib/python3.12/dist-packages/plaso/data/${tag_name}" \
      "/usr/lib/python3/dist-packages/plaso/data/${tag_name}"
    do
      if docker cp "${TAG_CONTAINER}:${candidate}" "${dest}" >/dev/null 2>&1; then
        chmod 0644 "${dest}"
        echo "[*] Cached ${tag_name} to ${dest}"
        copied="true"
        break
      fi
    done
    if [[ "${copied}" != "true" ]]; then
      echo "[!] Unable to locate ${tag_name} inside ${PLASO_IMAGE}; please place it in ${dest} manually if you require tagging."
      rm -f "${dest}"
    fi
  }
  copy_tag_file "tag_windows.txt"
  copy_tag_file "tag_linux.txt"
  # Extract mappings from Plaso Docker image
  echo "[*] Extracting plaso.mappings from ${PLASO_IMAGE}..."
  dest="/etc/timesketch/plaso.mappings"
  mkdir -p "$(dirname "${dest}")"
  copied="false"
  for candidate in \
    "/etc/timesketch/plaso.mappings" \
    "/usr/share/plaso/data/plaso.mappings" \
    "/usr/local/lib/python3.12/dist-packages/plaso/data/plaso.mappings" \
    "/usr/lib/python3/dist-packages/plaso/data/plaso.mappings"
  do
    if docker run --rm "${PLASO_IMAGE}" cat "${candidate}" > "${dest}" 2>/dev/null && [[ -s "${dest}" ]]; then
      chmod 0644 "${dest}"
      echo "[*] Cached OpenSearch mappings file to ${dest} (from ${candidate})"
      copied="true"
      break
    fi
  done
  if [[ "${copied}" != "true" ]]; then
    echo "[!] Unable to extract plaso.mappings from ${PLASO_IMAGE}; please place it at ${dest} manually."
  fi
  docker rm "${TAG_CONTAINER}" >/dev/null 2>&1 || true
else
  echo "[!] Failed to cache Plaso tag files; docker create ${PLASO_IMAGE} did not succeed."
  echo "[!] Unable to extract plaso.mappings from ${PLASO_IMAGE}; please place it at /etc/timesketch/plaso.mappings manually."
fi

# Copy custom mapping files to /mnt/timesketch_data/ for pod accessibility
echo "[*] Installing custom mapping files to /mnt/timesketch_data/..."
mkdir -p "/mnt/timesketch_data"

# Copy Linux-specific mappings
if [[ -f "${REPO_ROOT}/processing/scripts/ts_upload/mappings/linux/custom_mapping.json" ]]; then
  cp "${REPO_ROOT}/processing/scripts/ts_upload/mappings/linux/custom_mapping.json" "/mnt/timesketch_data/linux_plaso_custom_mapping.json"
  chmod 0644 "/mnt/timesketch_data/linux_plaso_custom_mapping.json"
  echo "[*] Installed linux_plaso_custom_mapping.json to /mnt/timesketch_data/"
else
  echo "[!] Linux custom mapping file not found at ${REPO_ROOT}/processing/scripts/ts_upload/mappings/linux/custom_mapping.json"
fi

if [[ -f "${REPO_ROOT}/processing/scripts/ts_upload/mappings/linux/ingest_preprocessor.json" ]]; then
  cp "${REPO_ROOT}/processing/scripts/ts_upload/mappings/linux/ingest_preprocessor.json" "/mnt/timesketch_data/linux_plaso_ingest_preprocessor.json"
  chmod 0644 "/mnt/timesketch_data/linux_plaso_ingest_preprocessor.json"
  echo "[*] Installed linux_plaso_ingest_preprocessor.json to /mnt/timesketch_data/"
else
  echo "[!] Linux ingest preprocessor file not found at ${REPO_ROOT}/processing/scripts/ts_upload/mappings/linux/ingest_preprocessor.json"
fi

# Copy optional Windows-specific mappings (used when TS_WINDOWS_* paths are configured)
if [[ -f "${REPO_ROOT}/processing/scripts/ts_upload/mappings/windows/custom_mapping.json" ]]; then
  cp "${REPO_ROOT}/processing/scripts/ts_upload/mappings/windows/custom_mapping.json" "/mnt/timesketch_data/windows_plaso_custom_mapping.json"
  chmod 0644 "/mnt/timesketch_data/windows_plaso_custom_mapping.json"
  echo "[*] Installed windows_plaso_custom_mapping.json to /mnt/timesketch_data/"
else
  echo "[!] Windows custom mapping file not found at ${REPO_ROOT}/processing/scripts/ts_upload/mappings/windows/custom_mapping.json"
fi

if [[ -f "${REPO_ROOT}/processing/scripts/ts_upload/mappings/windows/ingest_preprocessor.json" ]]; then
  cp "${REPO_ROOT}/processing/scripts/ts_upload/mappings/windows/ingest_preprocessor.json" "/mnt/timesketch_data/windows_plaso_ingest_preprocessor.json"
  chmod 0644 "/mnt/timesketch_data/windows_plaso_ingest_preprocessor.json"
  echo "[*] Installed windows_plaso_ingest_preprocessor.json to /mnt/timesketch_data/"
else
  echo "[!] Windows ingest preprocessor file not found at ${REPO_ROOT}/processing/scripts/ts_upload/mappings/windows/ingest_preprocessor.json"
fi

# Copy Hayabusa-specific mappings
if [[ -f "${REPO_ROOT}/processing/scripts/ts_upload/mappings/hayabusa/hayabusa_custom_mapping.json" ]]; then
  # Copy to /mnt/timesketch_data/ for pod accessibility
  cp "${REPO_ROOT}/processing/scripts/ts_upload/mappings/hayabusa/hayabusa_custom_mapping.json" "/mnt/timesketch_data/hayabusa_custom_mapping.json"
  chmod 0644 "/mnt/timesketch_data/hayabusa_custom_mapping.json"
  echo "[*] Installed hayabusa_custom_mapping.json to /mnt/timesketch_data/"
  # Also copy to /etc/timesketch/ for plaso container accessibility (mounted via plaso-docker.sh)
  mkdir -p "/etc/timesketch"
  cp "${REPO_ROOT}/processing/scripts/ts_upload/mappings/hayabusa/hayabusa_custom_mapping.json" "/etc/timesketch/hayabusa_custom_mapping.json"
  chmod 0644 "/etc/timesketch/hayabusa_custom_mapping.json"
  echo "[*] Installed hayabusa_custom_mapping.json to /etc/timesketch/ (accessible to plaso container)"
else
  echo "[!] Hayabusa custom mapping file not found at ${REPO_ROOT}/processing/scripts/ts_upload/mappings/hayabusa/hayabusa_custom_mapping.json"
fi

HAYABUSA_VERSION="3.7.0"
HAYABUSA_ROOT="/opt/hayabusa"
HAYABUSA_ARCHIVE="hayabusa-${HAYABUSA_VERSION}-lin-x64-musl.zip"
HAYABUSA_URL="https://github.com/Yamato-Security/hayabusa/releases/download/v${HAYABUSA_VERSION}/${HAYABUSA_ARCHIVE}"

if [[ ! -d "${HAYABUSA_ROOT}" ]]; then
  echo "[*] Installing Hayabusa ${HAYABUSA_VERSION}..."
  mkdir -p "${HAYABUSA_ROOT}"
  curl -L "${HAYABUSA_URL}" -o "/tmp/${HAYABUSA_ARCHIVE}"
  unzip -oq "/tmp/${HAYABUSA_ARCHIVE}" -d "${HAYABUSA_ROOT}"
  rm "/tmp/${HAYABUSA_ARCHIVE}"
else
  echo "[*] Hayabusa already present at ${HAYABUSA_ROOT}"
fi

DFIS_ROOT="/opt/dfis"
PTT_CUSTOM_SOURCE="${REPO_ROOT}/processing/scripts/dfis/ptt-custom.sh"
if [[ ! -d "${DFIS_ROOT}/.git" ]]; then
  echo "[*] Cloning halpomeranz/dfis..."
  rm -rf "${DFIS_ROOT}"
  git clone https://github.com/halpomeranz/dfis "${DFIS_ROOT}"
else
  echo "[*] Updating halpomeranz/dfis..."
  # Stash local changes to ptt.sh if they exist, then pull
  if git -C "${DFIS_ROOT}" diff --quiet ptt.sh 2>/dev/null; then
    git -C "${DFIS_ROOT}" pull --ff-only
  else
    echo "[*] Stashing local changes to ptt.sh before updating..."
    git -C "${DFIS_ROOT}" stash push -m "Stashing ptt.sh for update" ptt.sh || true
    git -C "${DFIS_ROOT}" pull --ff-only
  fi
fi

# Copy our custom ptt.sh over the downloaded one
if [[ -f "${PTT_CUSTOM_SOURCE}" ]]; then
  echo "[*] Installing custom ptt.sh from ${PTT_CUSTOM_SOURCE}..."
  cp "${PTT_CUSTOM_SOURCE}" "${DFIS_ROOT}/ptt.sh"
  chmod +x "${DFIS_ROOT}/ptt.sh"
else
  echo "[!] Warning: Custom ptt.sh not found at ${PTT_CUSTOM_SOURCE}"
fi

MFTE_ROOT="/opt/MFTECmd"
MFTE_ARCHIVE_URL="https://download.ericzimmermanstools.com/net9/MFTECmd.zip"
if [[ ! -f "${MFTE_ROOT}/MFTECmd.dll" ]]; then
  echo "[*] Downloading MFTECmd (net9 build)..."
  mkdir -p "${MFTE_ROOT}"
  curl -L "${MFTE_ARCHIVE_URL}" -o /tmp/MFTECmd.zip
  unzip -oq /tmp/MFTECmd.zip -d "${MFTE_ROOT}"
  rm /tmp/MFTECmd.zip
else
  echo "[*] MFTECmd already available at ${MFTE_ROOT}/MFTECmd.dll"
fi

VENV_PATH="/opt/timesketch-processing-venv"
if [[ ! -d "${VENV_PATH}" ]]; then
  echo "[*] Creating Python virtual environment at ${VENV_PATH}..."
  python3 -m venv "${VENV_PATH}"
fi

echo "[*] Upgrading pip and installing Python dependencies..."
"${VENV_PATH}/bin/pip" install --upgrade pip
"${VENV_PATH}/bin/pip" install --upgrade \
  boto3 \
  botocore \
  timesketch-api-client \
  timesketch-import-client \
  timesketch-cli-client \
  requests \
  tqdm

if ! command -v 7zz >/dev/null 2>&1; then
  echo "[*] Installing 7zz native binary..."
  TMP_7Z="/tmp/7z.tar.xz"
  curl -L https://www.7-zip.org/a/7z2408-linux-x64.tar.xz -o "${TMP_7Z}"
  tar -xf "${TMP_7Z}" -C /tmp
  install -m 0755 /tmp/7zz /usr/local/bin/7zz
  rm -f "${TMP_7Z}" /tmp/7zz
fi

TOOLBIN="/usr/local/bin"
WRAPPER="${TOOLBIN}/plaso-docker.sh"
SOURCE_WRAPPER="${REPO_ROOT}/processing/scripts/plaso-docker.sh"

if [[ -f "${SOURCE_WRAPPER}" ]]; then
  echo "[*] Installing plaso-docker.sh from ${SOURCE_WRAPPER}..."
  cp "${SOURCE_WRAPPER}" "${WRAPPER}"
  chmod +x "${WRAPPER}"
else
  echo "[!] Warning: Source plaso-docker.sh not found at ${SOURCE_WRAPPER}. Generating fallback..."
  cat > "${WRAPPER}" <<'EOF'
#!/usr/bin/env bash
# ... fallback content ...
set -euo pipefail
IMAGE="${TS_LOG2TIMELINE_IMAGE:-log2timeline/plaso:20260119}"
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
  -v /tmp:/tmp
  -v /etc/localtime:/etc/localtime:ro
)

if [[ -f "${MAPPINGS_SRC}" ]]; then
  docker_args+=(-v "${MAPPINGS_SRC}:/etc/timesketch/plaso.mappings:ro")
fi

if [[ -d /opt/plaso/data ]]; then
  docker_args+=(-v /opt/plaso/data:/opt/plaso/data:ro)
fi

docker run "${docker_args[@]}" "${IMAGE}" "$@"
EOF
  chmod +x "${WRAPPER}"
fi

PROFILE_SNIPPET="/etc/profile.d/timesketch-processing.sh"
cat > "${PROFILE_SNIPPET}" <<EOF
# Added by processing/install_prereqs.sh
export PATH="${HAYABUSA_ROOT}:\${PATH}"
export PATH="${DFIS_ROOT}:\${PATH}"
export PATH="${VENV_PATH}/bin:\${PATH}"
EOF
chmod 644 "${PROFILE_SNIPPET}"
echo "[*] PATH additions written to ${PROFILE_SNIPPET}."

# Install FUSE helper scripts and sudoers rule.
# These scripts use systemd-run to create transient bind mounts for mount-zip FUSE mounts,
# allowing non-root users to access FUSE-mounted IZE archives within Docker containers.
if ! command -v systemd-run >/dev/null 2>&1; then
  echo "[!] systemd-run not found; fuse bind helpers require systemd." >&2
  exit 1
fi

echo "[*] Installing FUSE bind/unbind helper scripts..."
install -m 0755 "${SCRIPT_DIR}/tools/fuse_bind.sh" /usr/local/bin/fuse-bind
install -m 0755 "${SCRIPT_DIR}/tools/fuse_unbind.sh" /usr/local/bin/fuse-unbind

# Verify scripts are executable and show usage when called incorrectly
if [[ ! -x /usr/local/bin/fuse-bind ]]; then
  echo "[!] fuse-bind is not executable." >&2
  exit 1
fi
if [[ ! -x /usr/local/bin/fuse-unbind ]]; then
  echo "[!] fuse-unbind is not executable." >&2
  exit 1
fi

# Test that scripts output usage when called without arguments
FUSE_BIND_OUTPUT=$(/usr/local/bin/fuse-bind 2>&1 || true)
if ! echo "${FUSE_BIND_OUTPUT}" | grep -qi "usage"; then
  echo "[!] fuse-bind script verification failed (expected usage message)." >&2
  echo "    Output: ${FUSE_BIND_OUTPUT}" >&2
  exit 1
fi

FUSE_UNBIND_OUTPUT=$(/usr/local/bin/fuse-unbind 2>&1 || true)
if ! echo "${FUSE_UNBIND_OUTPUT}" | grep -qi "usage"; then
  echo "[!] fuse-unbind script verification failed (expected usage message)." >&2
  echo "    Output: ${FUSE_UNBIND_OUTPUT}" >&2
  exit 1
fi
echo "[*] FUSE helper scripts verified."

if [[ -n "${PROCESS_USER}" && "${PROCESS_USER}" != "root" ]]; then
  cat > /etc/sudoers.d/timesketch-processing-fuse <<EOF
# Allow ${PROCESS_USER} to run fuse-bind and fuse-unbind without password
# These scripts create transient systemd units for bind mounts of FUSE filesystems
${PROCESS_USER} ALL=(root) NOPASSWD: /usr/local/bin/fuse-bind, /usr/local/bin/fuse-unbind
EOF
  chmod 440 /etc/sudoers.d/timesketch-processing-fuse
  echo "[*] Added sudoers entry for ${PROCESS_USER} to run fuse helpers without password."
  echo "[*] FUSE helpers: fuse-bind <source> <target> | fuse-unbind <target>"
else
  echo "[!] Could not detect a non-root user; fuse helpers require sudo access."
  echo "[!] Run 'visudo' and add: <user> ALL=(root) NOPASSWD: /usr/local/bin/fuse-bind, /usr/local/bin/fuse-unbind"
fi

# Provision ~/.zip_pass if the password is available.
if [[ -z "${TS_IZE_PASSWORD:-}" && -f "${ENV_FILE_DEFAULT}" ]]; then
  TS_IZE_PASSWORD=$(bash -c "set -a; source '${ENV_FILE_DEFAULT}' >/dev/null 2>&1; printf '%s' \"\${TS_IZE_PASSWORD:-}\"")
fi
if [[ -n "${TS_IZE_PASSWORD:-}" ]]; then
  ZIP_PASS_PATH="${PROCESS_HOME}/.zip_pass"
  install -m 600 /dev/null "${ZIP_PASS_PATH}"
  printf '%s\n' "${TS_IZE_PASSWORD}" > "${ZIP_PASS_PATH}"
  chown "${PROCESS_USER:-root}:${PROCESS_USER:-root}" "${ZIP_PASS_PATH}"
  echo "[*] Wrote ${ZIP_PASS_PATH} for mount-zip."
else
  echo "[i] TS_IZE_PASSWORD not provided; skipped ~/.zip_pass provisioning."
fi

# Create NAS directories for pipelines.
DATA_ROOT="${TS_DATA_ROOT:-/mnt/timesketch_data}"
WINDOWS_WATCH="${TS_WINDOWS_WATCH_DIR:-${DATA_ROOT}/windows_1_zip}"
LINUX_WATCH="${TS_LINUX_WATCH_DIR:-${DATA_ROOT}/linux_1_zip}"
mkdir -p \
  "${DATA_ROOT}" \
  "${WINDOWS_WATCH}" \
  "${LINUX_WATCH}" \
  "${DATA_ROOT}/windows_4_hayabusa" \
  "${DATA_ROOT}/windows_9_plaso" \
  "${DATA_ROOT}/windows_10_iso_jsonl" \
  "${DATA_ROOT}/linux_4_plaso" \
  "${DATA_ROOT}/linux_5_iso_jsonl" \
  "${DATA_ROOT}/state"
echo "[*] Ensured pipeline directories exist under ${DATA_ROOT}."

# Render example environment file if missing.
ENV_EXAMPLE="${REPO_ROOT}/.timesketch_env.example"
if [[ ! -f "${ENV_EXAMPLE}" ]]; then
  cat > "${ENV_EXAMPLE}" <<'EOF'
# Example Timesketch processing environment
TS_TIMESKETCH_URL="https://timesketch.example.com"
TS_TIMESKETCH_USERNAME="timesketch"
TS_TIMESKETCH_PASSWORD=""
TS_TIMESKETCH_AUTH_MODE="userpass"
TS_TIMESKETCH_TOKEN=""
TS_WINDOWS_SKETCH_ID="7"
TS_LINUX_SKETCH_ID="8"
TS_MACOS_SKETCH_ID=""
TS_OTHER_SKETCH_ID=""
TS_HAYABUSA_SKETCH_ID=""
TS_IZE_PASSWORD=""
TS_DATA_ROOT="/mnt/timesketch_data"
TS_TEMP_ROOT="/tmp/plaso"
TS_WINDOWS_BUCKET=""
TS_WINDOWS_PREFIX=""
TS_LINUX_BUCKET=""
TS_LINUX_PREFIX=""
TS_UPLOAD_MODE="opensearch_ts"
TS_JSONL_EXPORT_ONLY="false"
EOF
  echo "[*] Wrote ${ENV_EXAMPLE}. Copy to .timesketch_env.local (or set TS_ENV_FILE) and update credentials."
fi

# Create systemd unit templates (disabled by default).
create_watch_unit() {
  local platform="$1"
  local interval="$2"
  local unit="/etc/systemd/system/timesketch-watch-${platform}.service"
  cat > "${unit}" <<EOF
[Unit]
Description=Timesketch ${platform^} pipeline watcher
After=network-online.target docker.service
Wants=network-online.target docker.service

[Service]
User=${PROCESS_USER:-root}
Group=${PROCESS_USER:-root}
WorkingDirectory=${REPO_ROOT}
Environment=PYTHONPATH=${REPO_ROOT}
Environment=TS_ENV_FILE=${ENV_FILE_DEFAULT}
ExecStart=${VENV_PATH}/bin/python -m processing.cli watch-${platform} --interval ${interval}
Restart=on-failure
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF
  chmod 644 "${unit}"
  echo "[*] Created ${unit} (enable via 'systemctl enable --now $(basename "${unit}")' when ready)."
}

create_watch_unit "windows" 600
create_watch_unit "linux" 900
systemctl daemon-reload

# Make all necessary scripts executable
echo "[*] Making scripts executable..."
chmod +x "${REPO_ROOT}/deployment/deploy/get-osdfir-creds.sh" 2>/dev/null || true
chmod +x "${REPO_ROOT}/deployment/deploy/osdfir-deploy.sh" 2>/dev/null || true
chmod +x "${REPO_ROOT}/scripts/tools/cleanup_timesketch_timeline.sh" 2>/dev/null || true
chmod +x "${SCRIPT_DIR}/install_prereqs.sh" 2>/dev/null || true
# Make sure ptt.sh is executable
chmod +x "${DFIS_ROOT}/ptt.sh" 2>/dev/null || true

echo "[*] Installation complete."
echo "    Hayabusa root: ${HAYABUSA_ROOT}"
echo "    DFIS root: ${DFIS_ROOT}"
echo "    MFTECmd: ${MFTE_ROOT}/MFTECmd.dll (run via 'dotnet /opt/MFTECmd/MFTECmd.dll')"
echo "    dotnet binary: ${DOTNET_BIN} (symlinked to /usr/local/bin/dotnet)"
echo "    Python venv: ${VENV_PATH} (activate before running CLI)"

