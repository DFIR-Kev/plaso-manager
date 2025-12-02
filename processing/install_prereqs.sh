#!/usr/bin/env bash
set -euo pipefail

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
  mount-zip
  libarchive-tools
  git
  python3
  python3-pip
  python3-venv
  mono-complete
  jq
  awscli
)

echo "[*] Updating apt cache..."
apt-get update -y
echo "[*] Installing apt dependencies..."
DEBIAN_FRONTEND=noninteractive apt-get install -y "${APT_PACKAGES[@]}"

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

echo "[*] Pulling log2timeline 20240826 Docker image..."
docker pull log2timeline/plaso:20240826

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
if [[ ! -d "${DFIS_ROOT}/.git" ]]; then
  echo "[*] Cloning halpomeranz/dfis..."
  rm -rf "${DFIS_ROOT}"
  git clone https://github.com/halpomeranz/dfis "${DFIS_ROOT}"
else
  echo "[*] Updating halpomeranz/dfis..."
  git -C "${DFIS_ROOT}" pull --ff-only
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
cat > "${WRAPPER}" <<'EOF'
#!/usr/bin/env bash
set -euo pipefail
IMAGE="${TS_LOG2TIMELINE_IMAGE:-log2timeline/plaso:20240826}"
DATA_ROOT="${TS_DATA_ROOT:-/mnt/timesketch_data}"
TEMP_ROOT="${TS_TEMP_ROOT:-/tmp/plaso}"

mkdir -p "${DATA_ROOT}" "${TEMP_ROOT}"

docker run --rm \
  -u "$(id -u)":"$(id -g)" \
  -v "${PWD}:/data" \
  -v "${DATA_ROOT}:${DATA_ROOT}" \
  -v "${TEMP_ROOT}:${TEMP_ROOT}" \
  -v /etc/localtime:/etc/localtime:ro \
  "${IMAGE}" "$@"
EOF
chmod +x "${WRAPPER}"

PROFILE_SNIPPET="/etc/profile.d/timesketch-processing.sh"
cat > "${PROFILE_SNIPPET}" <<EOF
# Added by processing/install_prereqs.sh
export PATH="${HAYABUSA_ROOT}:\${PATH}"
export PATH="${DFIS_ROOT}:\${PATH}"
export PATH="${VENV_PATH}/bin:\${PATH}"
EOF
chmod 644 "${PROFILE_SNIPPET}"
echo "[*] PATH additions written to ${PROFILE_SNIPPET}."

echo "[*] Installation complete."
echo "    Hayabusa root: ${HAYABUSA_ROOT}"
echo "    DFIS root: ${DFIS_ROOT}"
echo "    MFTECmd: ${MFTE_ROOT}/MFTECmd.dll (run via 'dotnet /opt/MFTECmd/MFTECmd.dll')"
echo "    dotnet binary: ${DOTNET_BIN} (symlinked to /usr/local/bin/dotnet)"
echo "    Python venv: ${VENV_PATH} (activate before running CLI)"

