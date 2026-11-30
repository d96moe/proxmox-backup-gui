#!/bin/bash
# =============================================================================
# setup-gui-ci-template.sh — builds the gui-ci VM template (default ID 9092)
# used by ci/Jenkinsfile.integration.
#
# This script is the ONLY supported way to build the template. Everything the
# integration job needs must be installed here — never by hand on a template.
# (The previous template was finished by hand, which hid stale steps in this
# script for months; 2026-11-29.) It is rebuilt weekly by
# ci/Jenkinsfile.template-refresh so a broken step shows up within a week.
#
# What the template contains:
#   - Proxmox VE + Proxmox Backup Server (no-subscription), Debian 12 cloud image
#   - eth0 on the CI VLAN (bridge vmbr1, 192.168.9.250) — static, set up by ci-eth0.service
#   - internal bridge vmbr0 10.10.0.1/24 with NAT, for the GUI container
#   - directory storage ci-local, PBS datastore ci-pbs, PBS user gui-test@pbs
#   - Mosquitto (MQTT broker for the agent)
#   - LXC 300 (10.10.0.100): proxmox-backup-gui from the repo's main branch, enabled
#   - /opt/ci/proxmox-backup-gui (git checkout) and /opt/ci-venv (pytest + Playwright)
#
# Build flow (a failed build never touches the live template):
#   1. build + verify into STAGE_ID (default 9093)
#   2. only when every check passes: replace TEMPLATE_ID with a full clone of STAGE_ID
#
# Run on the PVE host as root:  bash setup-gui-ci-template.sh
# Overrides (env): TEMPLATE_ID, STAGE_ID, VM_STORAGE, JENKINS_LXC_ID, VM_IP, VM_GW, BRIDGE
# =============================================================================

set -euo pipefail

# ── Configuration ─────────────────────────────────────────────────────────────
TEMPLATE_ID="${TEMPLATE_ID:-9092}"
STAGE_ID="${STAGE_ID:-9093}"
VM_NAME="gui-integration-ci"
VM_CORES=2
VM_MEMORY=3072           # MB — PVE + PBS + the GUI LXC
VM_DISK="16G"
VM_STORAGE="${VM_STORAGE:-local-lvm}"
BRIDGE="${BRIDGE:-vmbr1}"              # CI VLAN bridge
VM_IP="${VM_IP:-192.168.9.250}"        # must match VM_IP in Jenkinsfile.integration
VM_GW="${VM_GW:-192.168.9.1}"
NAMESERVER="8.8.8.8"
JENKINS_LXC_ID="${JENKINS_LXC_ID:-200}"
CLOUD_IMAGE_URL="https://cloud.debian.org/images/cloud/bookworm/latest/debian-12-genericcloud-amd64.qcow2"
CLOUD_IMAGE_PATH="/var/lib/vz/template/iso/debian-12-genericcloud-amd64.qcow2"
REPO_SSH="git@github.com:d96moe/proxmox-backup-gui.git"
# Test-only credentials of the throwaway CI node (not used anywhere else).
CI_ROOT_PW="ci-build-temp"
CI_PBS_PW="gui-test-pw"

[ "$(id -u)" -eq 0 ] || { echo "ERROR: run as root on the PVE host"; exit 2; }
[ "${STAGE_ID}" != "${TEMPLATE_ID}" ] || { echo "ERROR: STAGE_ID must differ from TEMPLATE_ID"; exit 64; }

step() { echo; echo "=== $* ==="; }

# ── Keys from the Jenkins LXC (temporary copies, removed on exit) ─────────────
WORK=$(mktemp -d /tmp/gui-ci-template.XXXXXX)
cleanup() {
    local rc=$?
    rm -rf "${WORK}"
    # A failed build keeps staging VM for inspection, but stopped: it holds the
    # integration job's IP while running.
    if [ "${rc}" -ne 0 ] && qm status "${STAGE_ID}" 2>/dev/null | grep -q running; then
        echo "Build failed (rc=${rc}) — stopping staging VM ${STAGE_ID}"
        qm stop "${STAGE_ID}" --skiplock 1 || true
    fi
}
trap cleanup EXIT

step "Fetching Jenkins keys from LXC ${JENKINS_LXC_ID}"
JENKINS_PUBKEY=$(pct exec "${JENKINS_LXC_ID}" -- cat /var/lib/jenkins/.ssh/id_ed25519.pub)
[ -n "${JENKINS_PUBKEY}" ] || { echo "ERROR: cannot read Jenkins pubkey"; exit 1; }
pct pull "${JENKINS_LXC_ID}" /var/lib/jenkins/.ssh/id_ed25519 "${WORK}/build_key"
pct pull "${JENKINS_LXC_ID}" /var/lib/jenkins/.ssh/deploy_backup_gui "${WORK}/deploy_key"
chmod 600 "${WORK}/build_key" "${WORK}/deploy_key"
echo "${JENKINS_PUBKEY}" > "${WORK}/jenkins.pub"

# ── Fresh cloud image every build (an old cached image = weeks of drift) ──────
step "Downloading current Debian 12 cloud image"
wget -q -O "${CLOUD_IMAGE_PATH}.new" "${CLOUD_IMAGE_URL}"
mv -f "${CLOUD_IMAGE_PATH}.new" "${CLOUD_IMAGE_PATH}"

# ── Create the staging VM ─────────────────────────────────────────────────────
destroy_vm() {
    local id="$1"
    if qm status "${id}" &>/dev/null; then
        echo "  removing VM ${id}"
        qm stop "${id}" --skiplock 1 2>/dev/null || true
        qm destroy "${id}" --purge 1 --skiplock 1
    fi
}

step "Creating staging VM ${STAGE_ID}"
destroy_vm "${STAGE_ID}"
# cpuunits 50 (default 100; HA + the Windows daily driver have 200): CI yields the CPU under contention (2026-11-30).
qm create "${STAGE_ID}" \
    --cpuunits 50 \
    --name "${VM_NAME}-stage" \
    --cores "${VM_CORES}" --memory "${VM_MEMORY}" --cpu cputype=host \
    --net0 "virtio,bridge=${BRIDGE}" \
    --serial0 socket --vga serial0 \
    --ostype l26 --agent enabled=1
qm importdisk "${STAGE_ID}" "${CLOUD_IMAGE_PATH}" "${VM_STORAGE}" --format raw
qm set "${STAGE_ID}" \
    --scsihw virtio-scsi-pci \
    --scsi0 "${VM_STORAGE}:vm-${STAGE_ID}-disk-0,discard=on" \
    --ide2 "${VM_STORAGE}:cloudinit" \
    --boot order=scsi0 \
    --ipconfig0 "ip=${VM_IP}/24,gw=${VM_GW}" \
    --nameserver "${NAMESERVER}" \
    --ciuser root --cipassword "${CI_ROOT_PW}" \
    --sshkeys "${WORK}/jenkins.pub"
qm resize "${STAGE_ID}" scsi0 "${VM_DISK}"
qm start "${STAGE_ID}"

SSH_OPTS="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=5 \
-o BatchMode=yes -o ServerAliveInterval=30 -o ServerAliveCountMax=20 -i ${WORK}/build_key"
SSH="ssh ${SSH_OPTS} root@${VM_IP}"

wait_ssh() {
    local tries="$1"
    for i in $(seq 1 "${tries}"); do
        ${SSH} true 2>/dev/null && { echo "  SSH ready"; return 0; }
        sleep 5; echo "  waiting for SSH ${i}/${tries}..."
    done
    echo "ERROR: no SSH to ${VM_IP}"; return 1
}

# Run a remote script with the build settings exported into it.
remote() {
    ${SSH} "export VM_IP='${VM_IP}' VM_GW='${VM_GW}' NAMESERVER='${NAMESERVER}' \
        CI_ROOT_PW='${CI_ROOT_PW}' CI_PBS_PW='${CI_PBS_PW}' REPO_SSH='${REPO_SSH}' \
        PUBKEY='${JENKINS_PUBKEY}'; bash -s"
}

step "Waiting for SSH on ${VM_IP}"
wait_ssh 36
# cloud-init runs apt itself on first boot — let it finish before we touch apt.
${SSH} "cloud-init status --wait >/dev/null 2>&1 || true"

# ── Base OS prep ──────────────────────────────────────────────────────────────
step "Base OS prep (hostname, cloud-init, SSH keys)"
echo "${JENKINS_PUBKEY}" | ${SSH} "mkdir -p /root/.ssh && chmod 700 /root/.ssh && cat > /root/.ssh/authorized_keys_ci && chmod 600 /root/.ssh/authorized_keys_ci"
remote << 'REMOTE'
set -euo pipefail
hostnamectl set-hostname gui-ci.local
# pve-cluster refuses to start if the node name resolves to 127.x — handled by
# /usr/local/sbin/ci-fix-hosts below (now and on every boot).

# cloud-init must not rewrite /etc/hosts on clones. A cloud.cfg.d override is
# NOT enough: the user-data PVE generates sets manage_etc_hosts: true and wins,
# and every boot wrote "127.0.1.1 <vm-name>" -> pve-cluster refused to start
# (template-refresh #2, 2026-11-30). Drop the module itself.
cat > /etc/cloud/cloud.cfg.d/99-ci-overrides.cfg << 'EOF'
manage_etc_hosts: false
manage_resolv_conf: false
EOF
sed -i 's/manage_etc_hosts: true/manage_etc_hosts: false/' /etc/cloud/cloud.cfg
sed -i -E '/^[[:space:]]*-[[:space:]]*update_etc_hosts[[:space:]]*$/d' /etc/cloud/cloud.cfg
! grep -q update_etc_hosts /etc/cloud/cloud.cfg || { echo "ERROR: update_etc_hosts still in cloud.cfg"; exit 1; }
echo "nameserver ${NAMESERVER}" > /etc/resolv.conf

# Installing PVE turns /root/.ssh/authorized_keys into a symlink into /etc/pve
# (FUSE, only there while pve-cluster runs). A second real key file keeps SSH
# working when pve-cluster is down.
grep -q authorized_keys_ci /etc/ssh/sshd_config \
    || echo "AuthorizedKeysFile .ssh/authorized_keys .ssh/authorized_keys_ci" >> /etc/ssh/sshd_config

# Belt and braces: on every boot, after the root fs is writable and after
# cloud-init, replace any line for the node name with the real IP, before
# pve-cluster starts. (DefaultDependencies=no ran it while / was still
# read-only, so it silently did nothing — template-refresh #2.)
cat > /usr/local/sbin/ci-fix-hosts << EOF
#!/bin/sh
sed -i -E '/[[:space:]]gui-ci(\.local)?([[:space:]]|\$)/d' /etc/hosts
echo '${VM_IP} gui-ci.local gui-ci' >> /etc/hosts
EOF
chmod 755 /usr/local/sbin/ci-fix-hosts
cat > /etc/systemd/system/pve-fix-hosts.service << 'EOF'
[Unit]
Description=Ensure the node name resolves to the real IP for pve-cluster
After=local-fs.target cloud-init.service
Before=pve-cluster.service

[Service]
Type=oneshot
ExecStart=/usr/local/sbin/ci-fix-hosts
RemainAfterExit=yes

[Install]
WantedBy=multi-user.target
EOF
systemctl enable pve-fix-hosts.service
/usr/local/sbin/ci-fix-hosts
REMOTE

# ── PVE + PBS packages ────────────────────────────────────────────────────────
step "Installing Proxmox VE + PBS + test dependencies (5-10 min)"
remote << 'REMOTE'
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
APT="apt-get -o DPkg::Lock::Timeout=600"

${APT} update -qq
${APT} install -y -qq gnupg2 wget ca-certificates

echo "deb [arch=amd64] http://download.proxmox.com/debian/pve bookworm pve-no-subscription" \
    > /etc/apt/sources.list.d/pve.list
echo "deb [arch=amd64] http://download.proxmox.com/debian/pbs bookworm pbs-no-subscription" \
    > /etc/apt/sources.list.d/pbs.list
rm -f /etc/apt/sources.list.d/pve-enterprise.list /etc/apt/sources.list.d/pbs-enterprise.list
wget -qO /etc/apt/trusted.gpg.d/proxmox-release-bookworm.gpg \
    https://enterprise.proxmox.com/debian/proxmox-release-bookworm.gpg

${APT} update -qq
${APT} -y full-upgrade

echo "postfix postfix/mailname string gui-ci.local"         | debconf-set-selections
echo "postfix postfix/main_mailer_type string 'Local only'" | debconf-set-selections
${APT} install -y \
    proxmox-ve postfix open-iscsi chrony \
    proxmox-backup-server \
    python3 python3-pip python3-venv git curl \
    mosquitto \
    qemu-guest-agent

# The packages re-add the enterprise repos (401 without a subscription).
rm -f /etc/apt/sources.list.d/pve-enterprise.list /etc/apt/sources.list.d/pbs-enterprise.list
${APT} remove -y linux-image-amd64 'linux-image-6.1*' 2>/dev/null || true
update-grub

# PVE uses ifupdown; networkd-wait-online would stall every boot.
systemctl disable systemd-networkd-wait-online.service 2>/dev/null || true
systemctl mask systemd-networkd-wait-online.service
REMOTE

step "Rebooting into the PVE kernel"
${SSH} reboot || true
sleep 20
wait_ssh 36

# ── PVE services, network, storage ────────────────────────────────────────────
step "PVE services + Jenkins key"
remote << 'REMOTE'
set -euo pipefail
# No manual hosts fix here: the boot-time unit must have done it, or the
# template would only work while this script holds its hand.
systemctl is-active --quiet pve-fix-hosts || { systemctl status pve-fix-hosts --no-pager; cat /etc/hosts; exit 1; }
systemctl reset-failed pve-cluster || true
systemctl start pve-cluster || { journalctl -u pve-cluster -n 30 --no-pager; exit 1; }
systemctl start pvedaemon pveproxy pvestatd
pvecm updatecerts --force >/dev/null 2>&1 || true
grep -qF "${PUBKEY}" /etc/pve/priv/authorized_keys || echo "${PUBKEY}" >> /etc/pve/priv/authorized_keys
# root@pam password used by hosts.json in LXC 300 (pve_password)
echo "root:${CI_ROOT_PW}" | chpasswd
REMOTE

step "Network (ci-eth0 / ci-bridge), storage, PBS datastore + user"
remote << 'REMOTE'
set -euo pipefail
# PVE owns /etc/network/interfaces — leave it alone and bring the interfaces
# up with two oneshot units instead.
cat > /etc/systemd/system/ci-eth0.service << EOF
[Unit]
Description=CI external interface (eth0) static IP
After=network-pre.target
Before=network.target
Wants=network-pre.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/bash -c "ip link set eth0 up; \
  ip addr add ${VM_IP}/24 dev eth0 2>/dev/null || true; \
  ip route add default via ${VM_GW} dev eth0 2>/dev/null || true; \
  rm -f /etc/resolv.conf; echo nameserver ${NAMESERVER} > /etc/resolv.conf"

[Install]
WantedBy=multi-user.target
EOF

# Internal bridge for the GUI container, NATed out through eth0.
cat > /etc/systemd/system/ci-bridge.service << 'EOF'
[Unit]
Description=CI internal bridge (vmbr0) for LXC containers
After=network.target
Wants=network.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStart=/bin/bash -c "ip link add vmbr0 type bridge 2>/dev/null || true; \
  ip link set vmbr0 up; \
  ip addr add 10.10.0.1/24 dev vmbr0 2>/dev/null || true; \
  iptables -t nat -C POSTROUTING -s 10.10.0.0/24 -o eth0 -j MASQUERADE 2>/dev/null \
    || iptables -t nat -A POSTROUTING -s 10.10.0.0/24 -o eth0 -j MASQUERADE"
ExecStop=/bin/bash -c "iptables -t nat -D POSTROUTING -s 10.10.0.0/24 -o eth0 -j MASQUERADE 2>/dev/null || true; \
  ip link del vmbr0 2>/dev/null || true"

[Install]
WantedBy=multi-user.target
EOF
echo "net.ipv4.ip_forward=1" > /etc/sysctl.d/99-ci.conf
sysctl -q -p /etc/sysctl.d/99-ci.conf
systemctl daemon-reload
systemctl enable --now ci-eth0.service ci-bridge.service

mkdir -p /mnt/ci-storage/template/cache /mnt/ci-pbs
pvesm status --storage ci-local >/dev/null 2>&1 \
    || pvesm add dir ci-local --path /mnt/ci-storage --content vztmpl,rootdir,images
proxmox-backup-manager datastore list --output-format json | grep -q '"ci-pbs"' \
    || proxmox-backup-manager datastore create ci-pbs /mnt/ci-pbs
proxmox-backup-manager user list --output-format json | grep -q '"gui-test@pbs"' \
    || proxmox-backup-manager user create gui-test@pbs --password "${CI_PBS_PW}"
proxmox-backup-manager acl update /datastore/ci-pbs DatastoreAdmin --auth-id gui-test@pbs

pveam update >/dev/null
TMPL=$(pveam available --section system | awk '/debian-12-standard/ {print $2}' | sort -V | tail -1)
[ -n "${TMPL}" ] || { echo "ERROR: no debian-12-standard LXC template available"; exit 1; }
pveam download ci-local "${TMPL}"
REMOTE

# ── Repo checkout + GUI container ─────────────────────────────────────────────
step "Cloning proxmox-backup-gui (deploy key)"
scp ${SSH_OPTS} "${WORK}/deploy_key" "root@${VM_IP}:/root/.ssh/deploy_backup_gui"
remote << 'REMOTE'
set -euo pipefail
chmod 600 /root/.ssh/deploy_backup_gui
grep -q deploy_backup_gui /root/.ssh/config 2>/dev/null || cat >> /root/.ssh/config << 'EOF'
Host github.com
    IdentityFile /root/.ssh/deploy_backup_gui
    StrictHostKeyChecking accept-new
EOF
mkdir -p /opt/ci
rm -rf /opt/ci/proxmox-backup-gui
git clone -q "${REPO_SSH}" /opt/ci/proxmox-backup-gui
git -C /opt/ci/proxmox-backup-gui log -1 --oneline
REMOTE

step "Creating GUI container LXC 300 (10.10.0.100)"
remote << 'REMOTE'
set -euo pipefail
TMPL=$(pveam list ci-local | awk '/debian-12-standard/ {print $1}' | sort -V | tail -1)
[ -n "${TMPL}" ] || { echo "ERROR: no debian-12 template in ci-local"; exit 1; }
pct create 300 "${TMPL}" \
    --hostname proxmox-backup-gui \
    --memory 256 \
    --rootfs ci-local:2 \
    --net0 name=eth0,bridge=vmbr0,ip=10.10.0.100/24,gw=10.10.0.1 \
    --nameserver "${NAMESERVER}" \
    --unprivileged 1 --features nesting=0 \
    --onboot 1 --start 1
for i in $(seq 1 30); do pct exec 300 -- true 2>/dev/null && break; sleep 2; done

pct exec 300 -- bash -c "export DEBIAN_FRONTEND=noninteractive
    apt-get -o DPkg::Lock::Timeout=300 update -qq
    apt-get -o DPkg::Lock::Timeout=300 install -y -qq python3 python3-pip python3-venv curl"

# Whole backend/ + frontend/ trees: a hand-maintained file list went stale as
# the app grew and the service crash-looped (2026-11-29).
pct exec 300 -- mkdir -p /opt/proxmox-backup-gui
tar -C /opt/ci/proxmox-backup-gui -cf - backend frontend requirements.txt \
    | pct exec 300 -- tar -C /opt/proxmox-backup-gui -xf -
pct exec 300 -- bash -c "python3 -m venv /opt/proxmox-backup-gui/.venv &&
    /opt/proxmox-backup-gui/.venv/bin/pip install -q -r /opt/proxmox-backup-gui/requirements.txt"

pct exec 300 -- bash -c "cat > /etc/systemd/system/proxmox-backup-gui.service << 'EOF'
[Unit]
Description=Proxmox Backup GUI
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
WorkingDirectory=/opt/proxmox-backup-gui/backend
ExecStart=/opt/proxmox-backup-gui/.venv/bin/python app.py
Restart=on-failure
RestartSec=5
Environment=PORT=5000

[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload && systemctl enable proxmox-backup-gui"

# hosts.json is a list, not {"hosts": [...]}
cat > /tmp/hosts.json << EOF
[
  {
    "id": "ci",
    "label": "CI Integration",
    "pve_url": "https://10.10.0.1:8006",
    "pve_user": "root@pam",
    "pve_password": "${CI_ROOT_PW}",
    "pbs_url": "https://10.10.0.1:8007",
    "pbs_user": "gui-test@pbs",
    "pbs_password": "${CI_PBS_PW}",
    "pbs_datastore": "ci-pbs",
    "verify_ssl": false
  }
]
EOF
pct push 300 /tmp/hosts.json /opt/proxmox-backup-gui/backend/hosts.json
rm -f /tmp/hosts.json
pct exec 300 -- systemctl start proxmox-backup-gui
REMOTE

# ── Test runner venv on the PVE node ──────────────────────────────────────────
step "Test venv /opt/ci-venv (pytest + Playwright + backend requirements)"
remote << 'REMOTE'
set -euo pipefail
python3 -m venv /opt/ci-venv
/opt/ci-venv/bin/pip install -q --upgrade pip
/opt/ci-venv/bin/pip install -q pytest pytest-timeout requests playwright
/opt/ci-venv/bin/pip install -q -r /opt/ci/proxmox-backup-gui/requirements.txt
rm -f /etc/apt/sources.list.d/pve-enterprise.list /etc/apt/sources.list.d/pbs-enterprise.list
/opt/ci-venv/bin/playwright install chromium --with-deps
echo 'export PATH=/opt/ci-venv/bin:$PATH' > /etc/profile.d/ci-venv.sh
REMOTE

# ── Verify — after a reboot, because that is what every clone does ───────────
step "Reboot + verify (clone boot path)"
${SSH} reboot || true
sleep 20
wait_ssh 36
remote << 'REMOTE'
set -uo pipefail
FAIL=0
check() {  # check "<description>" <command...>
    local d="$1"; shift
    if "$@" >/dev/null 2>&1; then echo "  OK   ${d}"; else echo "  FAIL ${d}"; FAIL=1; fi
}
wait_for() {  # wait_for <seconds> <command...>
    local t="$1"; shift
    for _ in $(seq 1 "${t}"); do "$@" >/dev/null 2>&1 && return 0; sleep 1; done; return 1
}
wait_for 120 systemctl is-active --quiet pveproxy
for u in pve-fix-hosts ci-eth0 ci-bridge pve-cluster pvedaemon pveproxy pvestatd \
         proxmox-backup proxmox-backup-proxy mosquitto; do
    check "service ${u} active" systemctl is-active --quiet "${u}"
done
check "hostname resolves to ${VM_IP}"   bash -c "getent hosts gui-ci | grep -q '${VM_IP}'"
check "no loopback line for gui-ci"     bash -c "! grep -E '^127\.' /etc/hosts | grep -q gui-ci"
check "cloud-init hosts module removed" bash -c "! grep -q update_etc_hosts /etc/cloud/cloud.cfg"
check "default route via ${VM_GW}"      bash -c "ip route show default | grep -q 'via ${VM_GW}'"
check "internet (download.proxmox.com)" curl -fsS -o /dev/null --max-time 15 http://download.proxmox.com/
check "PVE API :8006"                   curl -ks -o /dev/null --max-time 10 https://127.0.0.1:8006/
check "PBS API :8007"                   curl -ks -o /dev/null --max-time 10 https://127.0.0.1:8007/
check "storage ci-local active"         bash -c "pvesm status --storage ci-local | grep -q active"
check "PBS datastore ci-pbs"            bash -c "proxmox-backup-manager datastore list --output-format json | grep -q '\"ci-pbs\"'"
check "PBS user gui-test@pbs"           bash -c "proxmox-backup-manager user list --output-format json | grep -q '\"gui-test@pbs\"'"
check "LXC 300 auto-started"            wait_for 60 bash -c "pct status 300 | grep -q running"
check "GUI answers on 10.10.0.100:5000" wait_for 90 curl -s -o /dev/null --max-time 5 http://10.10.0.100:5000/
check "LXC 300 internet via NAT"        pct exec 300 -- curl -fsS -o /dev/null --max-time 15 http://deb.debian.org/
check "no enterprise repos"             bash -c "! ls /etc/apt/sources.list.d/ | grep -q enterprise"
check "ci-venv imports"                 /opt/ci-venv/bin/python -c "import pytest, requests, playwright, paho.mqtt, flask"
check "Playwright chromium launches"    /opt/ci-venv/bin/python -c "
from playwright.sync_api import sync_playwright
with sync_playwright() as p: p.chromium.launch().close()"
[ "${FAIL}" -eq 0 ] || { echo "VERIFY FAILED"; exit 1; }
echo "All template checks passed"
REMOTE

# ── Seal, convert, swap into place ────────────────────────────────────────────
step "Sealing staging VM"
remote << 'REMOTE'
pct stop 300 2>/dev/null || true
cloud-init clean --logs 2>/dev/null || true
truncate -s 0 /etc/machine-id
rm -f /root/.bash_history
sync
REMOTE
${SSH} poweroff || true
for _ in $(seq 1 60); do qm status "${STAGE_ID}" | grep -q stopped && break; sleep 2; done
qm status "${STAGE_ID}" | grep -q stopped || qm stop "${STAGE_ID}"
qm template "${STAGE_ID}"

step "Replacing template ${TEMPLATE_ID} with the verified build"
destroy_vm "${TEMPLATE_ID}"
qm clone "${STAGE_ID}" "${TEMPLATE_ID}" --name "${VM_NAME}" --full 1
qm template "${TEMPLATE_ID}"
destroy_vm "${STAGE_ID}"

echo
echo "=== Template ${TEMPLATE_ID} (${VM_NAME}) built and verified ==="
echo "  consumer : ci/Jenkinsfile.integration (TEMPLATE_ID=${TEMPLATE_ID}, VM_IP=${VM_IP})"
echo "  rebuild  : ci/Jenkinsfile.template-refresh, or  bash ci/setup-gui-ci-template.sh  on the PVE host"
