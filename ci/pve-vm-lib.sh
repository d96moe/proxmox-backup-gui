#!/bin/bash
# =============================================================================
# ci/pve-vm-lib.sh — guarded VM lifecycle helpers on top of pve-api
#
# Sourced by Jenkinsfile.integration, Jenkinsfile.install-test and dev-vm.sh.
# Needs: PVE_API_BIN (path to pve-api) and the pve-api environment
# (PVE_API_URL, PVE_NODE, PVE_TOKEN_FILE, PVE_CA). Only needs jq besides pve-api.
#
# The CI VMs use FIXED ids. A leftover VM from an aborted run is destroyed
# before the next clone, but only after it was verified to be a non-template VM
# carrying the expected name — a mistyped id can never wipe an unrelated guest.
# =============================================================================

# ci_vm_probe <id> <expected-name>
#   rc 0 = VM exists and passed the guard (not a template, name matches)
#   rc 1 = VM does not exist
#   rc 2 = refuse / error (message on stderr)
ci_vm_probe() {
    local id="$1" name="$2" rc=0 cfg
    "$PVE_API_BIN" exists "$id" || rc=$?
    case "$rc" in
        0) ;;
        1) return 1 ;;
        13) echo "ERROR: VM $id is visible but the CI token is not permitted to manage it" >&2; return 2 ;;
        *) echo "ERROR: 'pve-api exists $id' failed (rc=$rc)" >&2; return 2 ;;
    esac
    cfg="$("$PVE_API_BIN" config "$id")" || { echo "ERROR: cannot read config of VM $id" >&2; return 2; }
    if [ "$(printf '%s' "$cfg" | jq -r '.template // 0')" = "1" ]; then
        echo "ERROR: VM $id is a template — refusing to touch it" >&2; return 2
    fi
    if [ "$(printf '%s' "$cfg" | jq -r '.name // ""')" != "$name" ]; then
        echo "ERROR: VM $id is not named '$name' — refusing to touch it" >&2; return 2
    fi
    return 0
}

# ci_vm_destroy <id>: stop (failure tolerated, it may already be stopped), wait, destroy.
ci_vm_destroy() {
    local id="$1"
    "$PVE_API_BIN" stop "$id" || echo "(stop $id: ignored, VM may already be stopped)"
    "$PVE_API_BIN" wait-stopped "$id" 120 || return 1
    "$PVE_API_BIN" destroy "$id"
}

# ci_vm_heal <id> <expected-name>: before cloning. Fails if a guarded VM cannot be removed.
ci_vm_heal() {
    local id="$1" name="$2" rc=0
    ci_vm_probe "$id" "$name" || rc=$?
    case "$rc" in
        0) echo "Stale VM $id found (name '$name') — destroying it"; ci_vm_destroy "$id" ;;
        1) return 0 ;;
        *) return 1 ;;
    esac
}

# ci_vm_cleanup <id> <expected-name>: post-run. Never fails; absent VM is fine.
ci_vm_cleanup() {
    local id="$1" name="$2" rc=0
    ci_vm_probe "$id" "$name" || rc=$?
    case "$rc" in
        0) echo "Destroying VM $id..."
           ci_vm_destroy "$id" || echo "WARNING: cleanup of VM $id failed — destroy it manually" ;;
        1) echo "VM $id is already gone" ;;
        *) echo "WARNING: VM $id left untouched by cleanup (guard refused)" ;;
    esac
    return 0
}
