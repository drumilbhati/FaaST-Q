#!/usr/bin/env bash
# Download and extract the public Microsoft Azure Functions trace datasets used
# for open-loop replay evaluation in FaaST-Q (see docs/EVALUATION_METHODOLOGY.md):
#
#   1. AzureFunctionsInvocationTrace2021 (18.4 MB .rar -> exact end_timestamp & duration)
#   2. AzureFunctionsDataset2019         (143 MB .tar.xz -> app_memory_percentiles.anon.d*.csv)
#
# Data is placed under <repo-root>/data/azure/ (gitignored) by default.
# Attribution: Microsoft Azure Public Dataset (CC-BY), https://github.com/Azure/AzurePublicDataset

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"
OUT_DIR="${REPO_ROOT}/data/azure"

URL_2021="https://github.com/Azure/AzurePublicDataset/raw/master/data/AzureFunctionsInvocationTraceForTwoWeeksJan2021.rar"
URL_2019="https://github.com/Azure/AzurePublicDataset/releases/download/dataset-functions-2019/azurefunctions_dataset2019_azurefunctions-dataset2019.tar.xz"

ARCHIVE_2021="AzureFunctionsInvocationTraceForTwoWeeksJan2021.rar"
FILE_2021="AzureFunctionsInvocationTraceForTwoWeeksJan2021.txt"
ARCHIVE_2019="azurefunctions-dataset2019.tar.xz"

DO_2021=1
DO_2019=1
ALL_2019=0
KEEP_ARCHIVES=0
FORCE=0

usage() {
  cat <<EOF
Usage: $(basename "$0") [options]

Options:
  --dir <path>      Output directory (default: data/azure)
  --2021-only       Download only AzureFunctionsInvocationTrace2021
  --2019-only       Download only AzureFunctionsDataset2019 memory files
  --all-2019        Extract all files from 2019 archive (default: app_memory_percentiles only)
  --keep-archives   Keep downloaded .rar / .tar.xz archives after extraction
  --force           Re-download and re-extract even if target files already exist
  -h, --help        Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dir)
      OUT_DIR="$2"
      shift 2
      ;;
    --2021-only)
      DO_2021=1
      DO_2019=0
      shift
      ;;
    --2019-only)
      DO_2021=0
      DO_2019=1
      shift
      ;;
    --all-2019)
      ALL_2019=1
      shift
      ;;
    --keep-archives)
      KEEP_ARCHIVES=1
      shift
      ;;
    --force)
      FORCE=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

require_cmd() {
  if ! command -v "$1" >/dev/null 2>&1; then
    echo "Error: required command '$1' not found on PATH." >&2
    exit 1
  fi
}

download_file() {
  local url="$1"
  local dest="$2"
  local tmp="${dest}.part"

  if [[ -f "${dest}" && "${FORCE}" -eq 0 ]]; then
    echo "Already downloaded: ${dest}"
    return 0
  fi

  echo "Downloading ${url} -> ${dest}"
  rm -f "${tmp}"
  curl -fL --retry 3 --retry-delay 2 --progress-bar -o "${tmp}" "${url}"
  mv "${tmp}" "${dest}"
}

extract_rar() {
  local archive="$1"
  local dest_dir="$2"

  # Prefer unar / unrar / 7z over bsdtar: macOS bsdtar (libarchive) rejects
  # RAR5 archives with large dictionaries ("Declared dictionary size is not supported").
  if command -v unar >/dev/null 2>&1; then
    echo "Extracting ${archive} with unar..."
    unar -force-overwrite -o "${dest_dir}" "${archive}"
  elif command -v unrar >/dev/null 2>&1; then
    echo "Extracting ${archive} with unrar..."
    unrar x -o+ "${archive}" "${dest_dir}/"
  elif command -v 7zz >/dev/null 2>&1; then
    echo "Extracting ${archive} with 7zz..."
    7zz x -y "-o${dest_dir}" "${archive}"
  elif command -v 7z >/dev/null 2>&1; then
    echo "Extracting ${archive} with 7z..."
    7z x -y "-o${dest_dir}" "${archive}"
  elif command -v bsdtar >/dev/null 2>&1; then
    echo "Extracting ${archive} with bsdtar..."
    bsdtar -xf "${archive}" -C "${dest_dir}"
  else
    echo "Error: no RAR5 extractor found. Install one with: brew install unar (macOS) or apt install unar / p7zip-full (Linux)." >&2
    exit 1
  fi
}

require_cmd curl
mkdir -p "${OUT_DIR}"

if [[ "${DO_2021}" -eq 1 ]]; then
  target_2021="${OUT_DIR}/${FILE_2021}"
  if [[ -f "${target_2021}" && "${FORCE}" -eq 0 ]]; then
    echo "Already extracted: ${target_2021}"
  else
    archive_path="${OUT_DIR}/${ARCHIVE_2021}"
    download_file "${URL_2021}" "${archive_path}"
    extract_rar "${archive_path}" "${OUT_DIR}"
    if [[ ! -f "${target_2021}" ]]; then
      echo "Error: expected ${target_2021} after extraction, not found." >&2
      exit 1
    fi
    if [[ "${KEEP_ARCHIVES}" -eq 0 ]]; then
      rm -f "${archive_path}"
    fi
  fi
fi

if [[ "${DO_2019}" -eq 1 ]]; then
  require_cmd tar
  dir_2019="${OUT_DIR}/dataset2019"
  mkdir -p "${dir_2019}"

  if [[ -f "${dir_2019}/app_memory_percentiles.anon.d01.csv" && "${FORCE}" -eq 0 && "${ALL_2019}" -eq 0 ]]; then
    echo "Already extracted: ${dir_2019}/app_memory_percentiles.anon.d*.csv"
  else
    archive_path="${OUT_DIR}/${ARCHIVE_2019}"
    download_file "${URL_2019}" "${archive_path}"
    if [[ "${ALL_2019}" -eq 1 ]]; then
      echo "Extracting full AzureFunctionsDataset2019 archive into ${dir_2019}..."
      tar -xJf "${archive_path}" -C "${dir_2019}"
    else
      echo "Extracting app_memory_percentiles.anon.d*.csv into ${dir_2019}..."
      tar -xJf "${archive_path}" -C "${dir_2019}" --wildcards '*app_memory_percentiles.anon.d*.csv' 2>/dev/null \
        || tar -xJf "${archive_path}" -C "${dir_2019}" '*app_memory_percentiles.anon.d*.csv'
    fi
    if [[ ! -f "${dir_2019}/app_memory_percentiles.anon.d01.csv" ]]; then
      echo "Error: expected app_memory_percentiles.anon.d01.csv under ${dir_2019}." >&2
      exit 1
    fi
    if [[ "${KEEP_ARCHIVES}" -eq 0 ]]; then
      rm -f "${archive_path}"
    fi
  fi
fi

echo ""
echo "Azure trace datasets ready under: ${OUT_DIR}"
ls -lh "${OUT_DIR}"
if [[ -d "${OUT_DIR}/dataset2019" ]]; then
  ls -lh "${OUT_DIR}/dataset2019" | head -n 20
fi
