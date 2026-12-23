# CI & Testing

## Contents

- [Overview](#overview)
- [How It Works](#how-it-works)
- [Test Infrastructure](#test-infrastructure)
- [What the Tests Verify](#what-the-tests-verify)
- [Jenkins Setup](#jenkins-setup)
- [Credentials and Secrets](#credentials-and-secrets)

---

## Overview

Three Jenkins pipelines test the GUI at different levels, and a fourth keeps the integration template fresh:

| Pipeline | Jenkins job | Jenkinsfile | Trigger | What it tests |
|---|---|---|---|---|
| Mock / fast | `proxmox-backup-gui` | `ci/Jenkinsfile` | Every push (webhook) | Playwright against mock server + MQTT unit tests, ~60s, no VM |
| Integration | `proxmox-backup-gui-integration` | `ci/Jenkinsfile.integration` | Nightly ~23:00 + manual | Playwright against real Flask + PBS + Google Drive + MQTT unit tests, ~20 min |
| Install story | `proxmox-backup-gui-install-test` | `ci/Jenkinsfile.install-test` | Weekly Saturday ~21:00 + manual | `setup-agent.sh`, `setup-lxc.sh`, `add-user.sh` from scratch on a fresh PVE VM, ~40 min |
| Template refresh | `proxmox-backup-gui-template-refresh` | `ci/Jenkinsfile.template-refresh` | Weekly Sunday ~04:00 + manual | Builds a Debian 12 base image on the CI builder, publishes it via the PVE API token and provisions + verifies it into template 9092 (`provision-gui-ci.sh`), then triggers the integration job |

**Integration test suites** (selectable via `TEST_SUITE` parameter):

| Suite | Files | Description |
|---|---|---|
| `all` | `tests/` | All test files |
| `frontend` | `test_frontend.py` | Playwright mock tests only |
| `restore` | `test_restore.py` | Integration backup/restore tests |
| `self_restore` | `test_self_restore.py` | Datastore self-restore tests |
| `mqtt` | `test_mqtt.py` | MQTT agent unit tests only |

The fast pipeline gives rapid feedback on every push. The integration pipeline verifies end-to-end behaviour against a real Proxmox environment.

**Other integration parameters:**

| Parameter | Default | Effect |
|---|---|---|
| `BRANCH` | `main` | Branch to check out and test |
| `TEST_FILTER` | (empty) | Extra `pytest -k` expression |
| `FAIL_FAST` | off | Adds `-x` — stop on first failure (handy when bisecting) |
| `DEBUG` | off | Verbose per-job log streaming in the console (`CI_DEBUG=1`) |

> **Console output & the `[ NN%]` progress.** With `DEBUG` **off** (the default) pytest keeps output capturing on, so the terminal shows the normal progress percentage. With `DEBUG` **on**, the runner adds `pytest -s` (no capture) so live agent/job logs stream into the console — this is what disrupts the `[ NN%]` column, which is the intended trade-off (readable progress by default, full live logs on demand). The full per-job trace is always written to the `job-debug.log` artifact regardless of `DEBUG`.

---

## How It Works

### Install-story pipeline

Tests the full fresh-install story weekly (Saturday ~21:00) and on demand. No template setup required beyond template 9001 (Debian Bookworm + Proxmox VE, no GUI pre-installed).

1. Clones template 9001 to the fixed VM 9151 via `pve-api` (a guarded leftover VM is removed first)
2. Starts the VM, waits for SSH, sets up pve-cluster and NAT (vmbr0 → uplink masquerade so LXC containers can reach the internet)
3. Copies the current repo checkout to the VM
4. Runs `setup-agent.sh` with `MQTT_HOST=127.0.0.1`; verifies the `pve-agent` systemd unit starts cleanly — active, no crash-restarts, reaches its StatePoller main loop, and logs no Python traceback (the agent is pure MQTT — there is no HTTP endpoint to probe)
5. Runs `setup-lxc.sh` with a static IP on the NAT'd subnet (`10.10.0.100/24`) and a test admin password; verifies LXC 199 is running, the GUI serves the login page, and Mosquitto is active
6. Verifies GUI login: correct credentials return 200 + `role` field; wrong password is rejected
7. Runs `add-user.sh` inside the LXC (viewer + admin); verifies duplicate user rejection

Post-always: destroys the cloned VM.

### Fast pipeline

Runs entirely inside the Jenkins container. No VM, no network calls to Proxmox or Google Drive.

1. Checks out the branch
2. Installs Python deps + Playwright Chromium
3. Runs `ci/tests/test_frontend.py` against a configurable in-process mock HTTP server

### Integration pipeline

Spins up a fresh clone of template 9092 (PVE + LXC 300 with Flask GUI + minimal PBS) for each build.

1. Clones template 9092 → fixed VM 9170 via `pve-api`, started at the fixed `CI_GUI_VM_IP`
2. Deploys the latest code (backend + frontend + tests) to the VM
3. Seeds backup data: PBS backup of LXC 301, restic snapshot to Google Drive (each restic backup is retried once; if it still fails, the seed stage fails instead of leaving the cloud tests to fail later)
4. Runs `ci/tests/test_frontend.py` + `ci/tests/test_restore.py` against the real Flask backend at `http://10.10.0.100:5000`
5. Destroys the VM (always, even on failure)

Every build starts from a clean slate. Nothing touches the production LXC 199.

---

## Test Infrastructure

```
Physical x86_64 host (PVE)
    ├── the Jenkins container                — Jenkins agent (runs both pipelines)
    └── VM (clone of 9092)     — fresh each integration build
            ├── PVE host node (VM_IP / internal 10.10.0.1)
            ├── LXC 300        — Flask GUI (10.10.0.100:5000)
            ├── LXC 301        — restore target, created per build (clone of 300, own IP 10.10.0.101, onboot 0)
            └── PBS            — local datastore at /mnt/ci-pbs
```

Template 9092 is built by `ci/Jenkinsfile.template-refresh` (`build-gui-ci-image.sh` + `provision-gui-ci.sh`) and rebuilt weekly — see [Template 9092](#template-9092).

---

## What the Tests Verify

### Mock tests (`ci/tests/test_frontend.py`)

Playwright tests against an in-process mock server. Cover:

- **DEPLOY** — correct JS is being served (no stale builds)
- **DOM** — required elements exist, no null-dereference JS errors on load/switch
- **HAPPY** — normal data rendering (VMs, LXCs, storage meters, snapshot counts)
- **ERROR** — backend failures render error states, not infinite Loading…
- **RACE** — rapid host switching, stale-data prevention, AbortController usage
- **EDGE** — empty data, LXC-only, no cloud storage
- **CONCURRENCY** — multiple simultaneous users from different browser contexts
- **MQTT BUS** — host isolation (`_onMessage` filter drops messages from non-current hosts); `resubscribe()` on host switch sends a `replay` request to `/mqtt-ws` so the Flask proxy re-delivers retained messages for the new host without JS errors
- **SORT ORDER** — VM cards appear in ascending VMID order; LXC cards in ascending VMID order; VM section always before LXC section regardless of MQTT message arrival order

### Unit tests (`ci/tests/test_mqtt.py`, `test_mqtt_manager.py`, `test_pve_agent.py`, `test_unit.py`)

Pure Python unit tests (no VM, no network). Run in both the fast pipeline and as the `mqtt` suite in the integration pipeline. The fast pipeline runs them under **`pytest-cov` with `--cov-fail-under`**, so a drop in backend coverage fails the build (settings/connection logic was added here after an integration-only gap let a regression through).

- `test_mqtt_manager.py` — the Flask global MQTT client: `_on_message` cache mirror (empty payload clears a topic, `/log` topics append), `clean_session=False`, reconnect-before-publish in `publish_cmd`.
- `test_pve_agent.py` — agent command routing for `cmd/settings` / `cmd/connection` (write-applies-and-acks, per-key error → `_ack_error`, scan publishes a **redacted** `connection` topic).
- `test_unit.py::TestDeleteCloudStep4` — delete/cloud forgets **every** restic snapshot covering the `(vmid, pbs_time)`, and errors loudly when an explicit `restic_id` is missing.
- `test_unit.py::TestExcludedVmids` / `TestBuildVmListRow` — the one exclusion rule shared by `summary.all_protected` and the `vm_list` rows' `in_scope` flag (include/exclude mode, `exclude_from_protection`, cloud-only vmids, an unreadable job keeps everything in scope).

`test_mqtt.py` covers the MQTT agent logic:

- **STORAGE_MERGE** — `_scan_storage` preserves `cloud_used`/`cloud_total` across scans
- **RESTIC_COVERS** — PBS snapshots annotated with `local`/`cloud` flags and `pbs_date` for hover tooltips
- **RESTIC_RESCAN** — `_run_in_background` triggers `_scan_restic` after restic backup (not just `rescan_now`)
- **BACKUP_PROGRESS** — `LocalResticClient.backup_datastore` parses `--json` output into readable log lines
- **MQTT_TOPIC_BASE** — `MQTTPublisher._base` uses `mqtt_hostname` from config, not OS hostname
- **RESTIC_PRUNE** — pruned snapshot IDs absent after rescan; newest restic wins for same PBS time
- **RESTIC_ID_FORMAT** — `restic_id` = full 64-char hash (for API); `restic_short_id` = 8-char display
- **CLOUD_ONLY** — PBS entries with `local=False, cloud=True` appear for pruned-locally times
- **TIMESTAMP_FIELDS** — cloud-only entries have `date`; restic covers have `pbs_date` for tooltips
- **RESTIC_ONLY_VM** — VM deleted from PVE+PBS but still in restic appears as cloud-only (regression: was invisible because `all_vmids` excluded restic-only VMIDs)
- **HOST_SUMMARY** — `_compute_host_summary` pure-function tests: empty data, ISO format, newest-across-VMs selection, clock-skew floor (age never negative), restic count, ts=0 filtered, all_protected flag, unprotected detection, exclude list, include-mode, protected_count floor at zero
- **HA_MQTT_MIRRORING** — `summary` and `storage` topics forwarded to secondary HA broker; VM-level topics not forwarded; no crash when `ha_mqtt` is None; payload contains all new summary fields
- **HA_MQTT_CONFIG** — `AgentConfig` accepts `mqtt_ha_*` fields with empty-string defaults; `mqtt_ha_password` is in `_SENSITIVE`; `HAMQTTPublisher` created when `mqtt_ha_host` is set and injected into the poller

### Install-story tests (`ci/Jenkinsfile.install-test`)

Shell-level tests that verify the fresh-install scripts work end-to-end on a clean VM. Cover:

- **setup-agent.sh** — agent installs and the `pve-agent` systemd unit starts cleanly (active, no crash-restarts, reaches its StatePoller main loop, no Python traceback). The agent is pure MQTT — no HTTP endpoint.
- **setup-lxc.sh** — LXC 199 created and running, login page served at `:5000`, Mosquitto active
- **GUI login auth** — correct credentials return 200 + `role` field; wrong password rejected (401)
- **add-user.sh** — viewer and admin users created; duplicate user rejected with "already exists"

### Integration tests (`ci/tests/test_restore.py` + `ci/tests/test_frontend.py`)

Playwright + `requests` against the real Flask backend. Cover:

- **Backup now** — trigger PBS backup of a VM/LXC via GUI, watch job modal, verify snapshot appears
- **Local restore** — restore LXC 301 from PBS snapshot via GUI, verify job completes
- **Cloud restore** — restore PBS datastore from restic/Google Drive snapshot, restart PBS, verify snapshots
- **Cloud restore + backup after** — full flow: restore from cloud, re-backup PBS, verify new snapshot
- **Concurrent backups** — two backup jobs triggered simultaneously both get job IDs
- **Settings — restic retention** — GET/POST roundtrip, partial update, unknown keys ignored, type validation (400), isolation
- **Settings — PBS prune policy** — GET/POST roundtrip, all keep-* keys, clear-key deletes from PBS live, zero=unset, empty retention clears all, unknown job id (500), non-integer (400), green path (POST→GET→live PBS verify via SSH)
- **Settings — schedules** — PBS schedule roundtrip + verified via `pvesh` on PVE host; restic schedule roundtrip + verified in timer file via SSH; error cases
- **Settings — VM selection** — exclude mode (all=1 + exclude field), include mode (all=0 + vmid field), mode switch, PVE verification, error cases
- **PBS tasks** — GC, external backup (`vzdump`), and prune job (`ci-prune`) triggered synchronously via SSH to PVE host; tasks appear in `/pbs/tasks` API (worker types: `garbage_collection`, `backup`, `prunejob`); GC/backup complete in <1s (PBS deduplication) — sidebar tests inject real task data directly via `page.evaluate()` to test the rendering pipeline; GUI backup suppresses duplicate PBS card for same VMID (dedup logic verified via injected `_activeJobs`)
- **Restic nightly log** — API returns lines + running flag; seeded log file used for SSE stream tests; `__done__` emitted when no process active; `openResticLogModal()` opens job modal with log content
- **Delete cloud-only** — delete a cloud-only snapshot via `/delete/cloud`; verify it is gone from `/items` and that **no** restic snapshot still covers that `(vmid, pbs_time)` (the whole-datastore forget-all path), plus the old-style-tag fallback
- **Cloud-only restore** — self-establishes the state instead of depending on seed ordering: take a local+cloud snapshot, delete only its **local** PBS copy (`/delete/pbs`), confirm it is now cloud-only (`local=false, cloud=true`), then restore it from the cloud (the restore brings it back, preserving net seed state)
- **PBS task log modal** — clicking a PBS task card opens the job modal and streams the task log; verifies the browser routes the agent's `pbs/tasks/<upid>/log` topic (JSON lines + `{"done": true}`) into `#job-log`
- **Cache consistency / no ghosts** — after delete/forget, a forgotten restic snapshot must not linger in `/restic/snapshots`; covers the eventual-consistency guarantees (synchronous rescan before `done`, serialized scans, authoritative-topic read). `/restic/snapshots` exposes `_source` / `_auth_present` / `_mqtt_connected` diagnostics to pinpoint where any stale entry came from

---

## Jenkins Setup

### Prerequisites

- Jenkins running (in this setup as a container on the PVE host)
- Jenkins Pipeline plugin installed
- Template VM 9092 created (see below)
- SSH key pair in the Jenkins container at `/var/lib/jenkins/.ssh/id_ed25519`, public key baked into the CI templates (the jobs SSH only into the nested CI VMs, never to the PVE host)
- The PVE API token as Jenkins file credential `pve-ci-token`, the PVE root CA at `/etc/ssl/pve-ci/pve-root-ca.pem` on the controller, and the private CI tooling repo (`pve-api`, checked out into `tools/proxmox-ci` with credential `github-deploy-proxmox-ci`)

**Adapt IPs to your network:**

| Variable | Where | Default (this repo) | What to set |
|---|---|---|---|
| `PVE_API_URL` | Jenkins global env | (your URL) | PVE API base, `https://<host>:8006/api2/json` |
| `PVE_NODE` | Jenkins global env | (your node) | PVE node name |
| `CI_GUI_VM_IP` | Jenkins global env | (your free IP) | Fixed IP of the integration CI VM (the template bakes it in) |
| `CI_X86_TEMPLATE_IP` | Jenkins global env | (your free IP) | Fixed IP of the install-test CI VM |
| `BACKEND_URL` | `Jenkinsfile.integration` run-tests stage | `http://10.10.0.100:5000` | Flask URL inside CI VM |

### PVE access: pve-api, fixed VM ids

`Jenkinsfile.integration` and `Jenkinsfile.install-test` run on the `built-in` node and never SSH to the PVE host. VM lifecycle (clone, start, stop, destroy) goes through `pve-api` (private tooling repo, checked out into `tools/proxmox-ci`) with the least-privilege token in the file credential `pve-ci-token`; TLS is verified against `/etc/ssl/pve-ci/pve-root-ca.pem`. Both jobs fail in a preflight stage if a required Jenkins global environment variable is missing. Everything else (`pct`, `pvesm`, `pvesh`, `vzdump`) runs inside the nested CI VM over SSH.

The VM ids are fixed, not derived from the build number: integration **9170**, install-test **9151** (own id; serialised with the other x86 jobs by the lock `ci-vm-x86` because they share the template IP), manual dev VM **9099**. Before cloning, a leftover VM with that id is removed — but only after `ci/pve-vm-lib.sh` verified it is not a template and carries the expected name (`gui-ci` / `install-ci`); otherwise the job fails. The `post` cleanup uses the same guard, tolerates an absent VM and never fails the build.

### Agent endpoint smoke-tests

After deploying the agent in the `Deploy latest code` stage, the pipeline smoke-tests `/settings`, `/schedules`, `/vms`, and `/items` in addition to `/health`. A 500 from any of these fails the build immediately (before any pytest runs), catching missing class attributes or methods that only blow up at runtime.

### mqtt_hostname alignment

The pve-agent `config.json` key `mqtt_hostname` **must match** the `id` field in `hosts.json` on LXC 300. The pipeline writes both — if they diverge, the browser's WebSocket replay request (`proxmox/<host-id>`) won't match any retained MQTT topics (`proxmox/<mqtt_hostname>/...`), VM cards never render, and all `test_restore.py` UI tests will timeout.

In `Jenkinsfile.integration`, the DEPLOY_AGENT block writes:
```python
'mqtt_hostname': 'ci',   # must match hosts[0].id in hosts.json on LXC 300
```

### Template 9092

The integration pipeline clones template 9092 for each build. The template is built **only** by the weekly `proxmox-backup-gui-template-refresh` job (`ci/Jenkinsfile.template-refresh`, Sunday ~04:00) — never finish or patch a template by hand. A hand-finished template once hid stale steps in the build script for months; the first scripted rebuild then took six integration runs to get green. When the refresh succeeds it triggers the integration job, so a new template is proven by the full suite straight away.

The job never SSHes to the PVE host. It uses the least-privilege PVE API token (Jenkins file credential `pve-ci-token`) through `publish-template.sh` from the private CI tooling repo (checked out into `tools/proxmox-ci`):

1. **Build the base image on the CI builder** (`ci/build-gui-ci-image.sh`): downloads the vanilla Debian 12 genericcloud amd64 image, verifies its SHA512, resizes it to 16G. No customisation.
2. **Fetch** the image from the builder into the workspace (the builder never sees the token).
3. **Publish** (`publish-template.sh`): uploads the image, creates **staging VM 9093** (2 cores, 3 GB, cpuunits 50, cloud-init static IP + Jenkins key), boots it and runs the provisioning hook `ci/provision-gui-ci.sh` (below). Only if the hook exits 0 is 9093 shut down, 9092 destroyed and replaced by a full clone, and 9093 deleted. A failed build leaves 9092 untouched (unless the log says "already destroyed").

`ci/provision-gui-ci.sh` runs on the Jenkins controller against the booted staging VM, over SSH (required env: `VM_IP`, `VM_GW`; optional `NAMESERVER`, `SSH_KEY`):

1. Base prep (hostname, cloud-init must not rewrite `/etc/hosts`, `pve-fix-hosts` boot unit), installs PVE + PBS (no-subscription), `full-upgrade`, Mosquitto, curl, git, Python, then reboots into the PVE kernel.
2. Installs **rclone and restic** (current upstream releases, checksum-verified) into `/usr/bin`, so the integration job no longer relays them from another host.
3. Sets up `ci-eth0`/`ci-bridge` units (static uplink, internal `vmbr0` 10.10.0.1/24 with NAT), storage `ci-local`, PBS datastore `ci-pbs` and user `gui-test@pbs`.
4. Clones this (public) repo over https to `/opt/ci/proxmox-backup-gui`, creates LXC 300 with the whole `backend/` + `frontend/` trees and `hosts.json`, and builds the `/opt/ci-venv` test venv (pytest, Playwright Chromium, backend requirements).
5. **Reboots and verifies** the clone boot path: every service, route, internet + NAT, the PVE/PBS APIs, storage/datastore/user, LXC 300 autostart and the GUI answering, rclone/restic, venv imports, and a Chromium launch. Any failed check fails the build.
6. Seals the VM (stops LXC 300, `cloud-init clean`, empties machine-id). It does not power off; `publish-template.sh` does that.

**Jenkins global environment variables** (site values, kept out of this public repo): `PVE_API_URL`, `PVE_NODE`, `CI_BUILDER_HOST`, `CI_GATEWAY`, and `CI_GUI_VM_IP` (the fixed IP of the staging VM, which must equal `VM_IP` in `Jenkinsfile.integration`). The preflight stage fails if any is unset.

Per-build state (LXC 301, the agent, the CI admin user, the PBS password from `gui-ci-pbs-password`, the CI `rclone.conf`) is set up by `Jenkinsfile.integration`, not baked into the template.

Both jobs take the Jenkins lock `ci-vm-gui`, because staging VM 9093 and the integration clones use the same IP.

### Job configuration

Set the **Script Path** in each Jenkins job:

| Job | Script Path |
|---|---|
| `proxmox-backup-gui` | `ci/Jenkinsfile` |
| `proxmox-backup-gui-integration` | `ci/Jenkinsfile.integration` |
| `proxmox-backup-gui-install-test` | `ci/Jenkinsfile.install-test` |
| `proxmox-backup-gui-template-refresh` | `ci/Jenkinsfile.template-refresh` (branch `*/main`, no parameters) |

### Template 9001

The install-story pipeline clones template 9001 for each build. It must have:

- Proxmox VE installed (Debian Bookworm base)
- No GUI pre-installed (the pipeline installs everything from scratch)
- SSH access from the Jenkins container as root
- A working PVE cluster stack (`pve-cluster`, `pveproxy`, etc.)

The pipeline handles everything else: NAT setup, LXC template download, and all installation steps.

---

## Credentials and Secrets

| What | Jenkins credential ID | How CI gets it |
|---|---|---|
| restic repository password | `gui-ci-restic-password` | Jenkins secret text — injected as `$RESTIC_PASSWORD` at runtime, written into `hosts.json` on the CI VM by the pipeline |
| PBS GUI test user password | `gui-ci-pbs-password` | Jenkins secret text — injected as `$PBS_CI_PASSWORD` at runtime, used to configure `pbs-local` storage on the CI VM |
| rclone remote (`rclone.conf`, remote `gdrive`) | `ci-rclone-conf` | Jenkins secret file for a separate CI Google account — written to the CI VM over SSH stdin (`umask 077`), never echoed. No production secret is copied into CI VMs |
| rclone + restic binaries | — | Shipped inside template 9092 (`/usr/bin`, installed by the template refresh) — nothing is relayed from the PVE host |
| PVE API token | `pve-ci-token` | Jenkins secret file (`user@realm!id=<uuid>`) — bound only around the steps that call `pve-api`; never in argv or the log |
| SSH private key | — | the Jenkins container at `/var/lib/jenkins/.ssh/id_ed25519` — never in git |
| PBS + PVE host credentials | — | Baked into `hosts.json` on template 9092 LXC 300 — restic password and restic repo overwritten by pipeline at runtime |

### Adding the Jenkins credentials

In **Jenkins → Manage Jenkins → Credentials → (global)**:

1. **`gui-ci-restic-password`** — Kind: Secret text, value: restic password for `rclone:gdrive:bu/gui-ci-test`
2. **`gui-ci-pbs-password`** — Kind: Secret text, value: password for `gui-test@pbs` on the CI PBS instance
3. **`ci-rclone-conf`** — Kind: Secret file, an rclone.conf with a remote named `gdrive` for the CI Google account

No other secrets need to be registered. No production secret is copied into CI VMs; everything else is baked into template 9092.

`ci/dev-vm.sh` (manual dev VM 9099) must run where the token file is (the Jenkins controller) and needs these exported, otherwise it exits with code 2:

- `PVE_API_URL`, `PVE_NODE`, `PVE_TOKEN_FILE`, `PVE_CA`, `PVE_API_BIN` (path to `pve-api`)
- `VM_IP` (or `CI_GUI_VM_IP`): the fixed CI VM IP — not needed for `destroy`
- `RESTIC_PASSWORD` (the gui-ci restic password), `CI_RCLONE_CONF` (path to a local CI rclone.conf) and `PBS_CI_PASSWORD` (the gui-ci PBS password)

Example: `PVE_API_URL=… PVE_NODE=… PVE_TOKEN_FILE=… PVE_CA=… PVE_API_BIN=… VM_IP=… RESTIC_PASSWORD=… CI_RCLONE_CONF=… PBS_CI_PASSWORD=… bash ci/dev-vm.sh` (modes `deploy`, `test`, `destroy`).

### Jenkins container resources

The Playwright tests are CPU and memory intensive. the Jenkins container must have at least:

- **6 cores**
- **6 GB RAM**

With less, Jenkins may OOM mid-run or time out before the tests finish.
