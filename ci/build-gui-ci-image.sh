#!/bin/bash
# =============================================================================
# ci/build-gui-ci-image.sh — build the base disk image of the gui-ci template (9092)
#
# Runs on the CI builder VM as root (`ssh builder bash -s < this script`). It needs
# no access to the PVE host and no token: it only produces an image file.
# publish-template.sh (from the private CI tooling repo) uploads and imports it
# through the least-privilege PVE API; ci/provision-gui-ci.sh then installs
# everything on the booted staging VM. Weekly job: ci/Jenkinsfile.template-refresh.
#
# Result: ${OUT_DIR}/gui-ci.qcow2 — the VANILLA Debian 12 (bookworm) genericcloud
# amd64 image, resized to ${DISK_SIZE}. No offline customisation.
#
# Env: DISK_SIZE (16G), WORK_DIR (/srv/ci-build/gui-ci), OUT_DIR (/srv/ci-build/out/gui-ci)
# Exit: 0 built, 1 failed, 2 usage.
# =============================================================================

set -euo pipefail

DISK_SIZE="${DISK_SIZE:-16G}"
WORK_DIR="${WORK_DIR:-/srv/ci-build/gui-ci}"
OUT_DIR="${OUT_DIR:-/srv/ci-build/out/gui-ci}"
IMAGE_BASE="${IMAGE_BASE:-https://cloud.debian.org/images/cloud/bookworm/latest}"
IMAGE_FILENAME="debian-12-genericcloud-amd64.qcow2"

[[ ${DISK_SIZE} =~ ^[0-9]+G$ ]] || { echo "ERROR: DISK_SIZE must look like 16G" >&2; exit 2; }
case "${WORK_DIR}" in /?*) ;; *) echo "ERROR: WORK_DIR must be an absolute path" >&2; exit 2 ;; esac
case "${OUT_DIR}" in /?*) ;; *) echo "ERROR: OUT_DIR must be an absolute path" >&2; exit 2 ;; esac

command -v qemu-img >/dev/null 2>&1 || DEBIAN_FRONTEND=noninteractive apt-get install -y -qq qemu-utils
command -v curl >/dev/null 2>&1 || DEBIAN_FRONTEND=noninteractive apt-get install -y -qq curl

mkdir -p "${WORK_DIR}" "${OUT_DIR}"

# shellcheck disable=SC2317  # invoked via trap
cleanup() {
    local rc=$?
    trap - EXIT
    cd /
    rm -rf --one-file-system "${WORK_DIR:?}/tmp-build" 2>/dev/null || true
    exit "${rc}"
}
trap cleanup EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
trap 'exit 129' HUP

rm -rf --one-file-system "${WORK_DIR:?}/tmp-build"
mkdir -p "${WORK_DIR}/tmp-build"
cd "${WORK_DIR}/tmp-build"

echo "=== Step 1: Download ${IMAGE_FILENAME} + SHA512SUMS ==="
curl -fsSL --retry 3 -o "${IMAGE_FILENAME}" "${IMAGE_BASE}/${IMAGE_FILENAME}"
curl -fsSL --retry 3 -o SHA512SUMS "${IMAGE_BASE}/SHA512SUMS"

echo "=== Step 2: Verify SHA512 ==="
EXPECTED=$(awk -v f="${IMAGE_FILENAME}" '$2 == f {print $1}' SHA512SUMS)
[ -n "${EXPECTED}" ] || { echo "ERROR: ${IMAGE_FILENAME} not listed in SHA512SUMS" >&2; exit 1; }
echo "${EXPECTED}  ${IMAGE_FILENAME}" | sha512sum -c - || { echo "ERROR: SHA512 mismatch" >&2; exit 1; }

echo "=== Step 3: Resize to ${DISK_SIZE} ==="
cp "${IMAGE_FILENAME}" gui-ci.qcow2
qemu-img resize gui-ci.qcow2 "${DISK_SIZE}"
qemu-img check gui-ci.qcow2 >/dev/null

echo "=== Step 4: Publish to ${OUT_DIR} ==="
mv -f gui-ci.qcow2 "${OUT_DIR}/gui-ci.qcow2.tmp"
mv -f "${OUT_DIR}/gui-ci.qcow2.tmp" "${OUT_DIR}/gui-ci.qcow2"
ls -l "${OUT_DIR}/gui-ci.qcow2"
echo "gui-ci base image ready"
