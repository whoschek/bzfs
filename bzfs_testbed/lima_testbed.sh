#!/usr/bin/env bash

# Copyright 2024 Wolfgang Hoschek AT mac DOT com
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# Creates/deletes a local Lima testbed with N source VMs and M destination VMs for bzfs testing, with ZFS and VM-to-VM SSH
# connectivity working out of the box. All default settings work out of the box.
# After running this script, consider running the example bzfs_testbed/bzfs_job_testbed.py script to replicate across the VMs,
# which also works out of the box.

set -eo pipefail
exec < /dev/null  # ignore stdin
TESTBED_NUM_SRC_VMS="${TESTBED_NUM_SRC_VMS:-1}"  # number of VMs acting as a replication source
TESTBED_NUM_DST_VMS="${TESTBED_NUM_DST_VMS:-1}"  # number of VMs acting as a replication destination
TESTBED_HOSTNAME_PREFIX="${TESTBED_HOSTNAME_PREFIX:-test}"  # VMs are named "${TESTBED_HOSTNAME_PREFIX}${GROUP}${COUNTER}"
TESTBED_ZPOOL_CAPACITY_GB="${TESTBED_ZPOOL_CAPACITY_GB:-10}"  # 10GB test pool size by default; must be < $LIMA_VM_DISK
TESTBED_ZPOOL_CAPACITY_MB="${TESTBED_ZPOOL_CAPACITY_MB:-$((TESTBED_ZPOOL_CAPACITY_GB * 1024))}"
export LIMA_VM_CONTAINERD="${LIMA_VM_CONTAINERD:-system}"  # rootful containerd is required for ZFS inside containerd
testbed_hostname_prefix_ere="$(printf '%s\n' "$TESTBED_HOSTNAME_PREFIX" | sed 's/[][(){}.^$*+?|\\]/\\&/g')"  # regex escape
export LIMA_MESH_VMS="^${testbed_hostname_prefix_ere}.*"
export LIMA_NO_RUN_TESTS="${LIMA_NO_RUN_TESTS:-true}"
script_path="$(realpath "${BASH_SOURCE[0]}")"
script_dir="$(dirname "$script_path")"

usage() {
    prog_name="$(basename -- "$0")"
    cat << EOF
Usage: ${prog_name} --create|--delete

Modes:
  --create  Create/start source and destination VMs as configured by TESTBED_NUM_SRC_VMS/TESTBED_NUM_DST_VMS.
  --delete  Stop and delete all Lima VMs whose name starts with TESTBED_HOSTNAME_PREFIX.
EOF
}

create_vm_group() {
    local group="$1"
    local num_vms="$2"
    local i
    local padded_i
    for ((i = 1; i <= num_vms; i++)); do
        printf -v padded_i "%02d" "$i"
        export LIMA_VM_NAME="${TESTBED_HOSTNAME_PREFIX}${group}${padded_i}"
        export LIMA_SSH_PORT=0
        "$script_dir/lima_vm.sh"  # uses Lima to create and spin up a local guest VM
        limactl shell --tty=false --workdir=/ -- "$LIMA_VM_NAME" env \
            pool="$group" \
            zpool_capacity_mb="$TESTBED_ZPOOL_CAPACITY_MB" \
            bash -s << 'EOF'
# prepare VM
set -eo pipefail
if command -v zfs > /dev/null 2>&1; then
    if ! zpool list -H -- "$pool" >/dev/null 2>&1; then
        truncate -s "${zpool_capacity_mb}M" -- ~/test_pool_"$pool"  # create sparse test file
        sudo zpool create -o autotrim=on -O canmount=off -O atime=off -- "$pool" ~/test_pool_"$pool"  # create empty test pool
    fi
    if ! sudo zfs list -H -- "$pool/foo/bar" >/dev/null 2>&1; then
        sudo zfs create -p -- "$pool/foo/bar"  # create example test datasets
        if [[ "$pool" == "src" ]]; then
            sudo chown -R -- "$USER" "/$pool/foo/bar"
            echo "hello $(hostname) $(date)" > "/$pool/foo/bar/hello.txt"
        fi
    fi
fi
EOF
    done
}

delete_matching_vms() {
    local lima_vm_names
    local matching_vm_names=()
    local vm
    lima_vm_names="$(limactl list --tty=false --format='{{.Name}}')"
    while IFS= read -r vm; do
        matching_vm_names+=("$vm")
    done < <(grep -E -- "$LIMA_MESH_VMS" <<< "$lima_vm_names" || [[ "$?" -eq 1 ]]) # 1 means "no match"
    for vm in "${matching_vm_names[@]}"; do
        echo "Stopping Lima VM: $vm"
        limactl stop --tty=false --force -- "$vm" || true
    done
    for vm in "${matching_vm_names[@]}"; do
        echo "Deleting Lima VM: $vm"
        limactl delete --tty=false --force -- "$vm"
    done
}

if [[ "$#" -ne 1 ]]; then
    usage >&2
    exit 2
fi

case "$1" in
    --create)
        echo "Creating Lima testbed with $TESTBED_NUM_SRC_VMS source VMs and $TESTBED_NUM_DST_VMS destination VMs ..."
        create_vm_group "src" "$TESTBED_NUM_SRC_VMS"
        create_vm_group "dst" "$TESTBED_NUM_DST_VMS"
        success_msg="Success! Recommended next manual step is login: limactl shell --workdir=/bzfs ${TESTBED_HOSTNAME_PREFIX}dst01"
        ;;
    --delete)
        echo "Deleting Lima testbed with hostname prefix '$TESTBED_HOSTNAME_PREFIX' ..."
        delete_matching_vms
        success_msg="Success!"
        ;;
    -h | --help)
        usage
        exit 0
        ;;
    *)
        echo "Unknown argument: $1" >&2
        usage >&2
        exit 2
        ;;
esac

limactl list --tty=false  # list all existing VMs
echo
echo "$success_msg"
