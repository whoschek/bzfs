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

# Creates a user inside of the container that matches the invoking host user, populates `~/.ssh/` and `/etc/cron.d/`,
# grants passwordless `sudo` access to `zfs`, and launches cron and the required SSH daemon.

set -euo pipefail

ensure_container_user() {
    local container_user_name="${BZFS_CONTAINER_USER_NAME:?BZFS_CONTAINER_USER_NAME must not be empty}"
    local container_user_uid="${BZFS_CONTAINER_USER_UID:?BZFS_CONTAINER_USER_UID must not be empty}"
    local container_user_gid="${BZFS_CONTAINER_USER_GID:?BZFS_CONTAINER_USER_GID must not be empty}"
    local container_user_home="${BZFS_CONTAINER_USER_HOME:?BZFS_CONTAINER_USER_HOME must not be empty}"

    if [[ "$container_user_home" != /* ]] || ! mkdir -p -- "$container_user_home" || [[ "$container_user_home" -ef / ]]; then
        echo "ERROR: BZFS_CONTAINER_USER_HOME must be an absolute directory other than /" >&2
        exit 1
    fi
    if ! getent group "$container_user_gid" > /dev/null; then
        groupadd --gid "$container_user_gid" "$container_user_name"
    fi
    if ! id -u "$container_user_name" > /dev/null 2>&1; then
        useradd --uid "$container_user_uid" --gid "$container_user_gid" \
            --home-dir "$container_user_home" --no-create-home --shell /bin/bash "$container_user_name"
    fi

    mkdir -p "$container_user_home/.ssh"
    cp -a /bzfs.ssh/. "$container_user_home/.ssh/"
    mkdir -p "$container_user_home/.ssh/bzfs"
    chmod u=rwx,go= "$container_user_home/.ssh" "$container_user_home/.ssh/bzfs"
    chown -R -- "$container_user_uid:$container_user_gid" "$container_user_home"

    printf '%s ALL=(root) NOPASSWD: %s\n' "$container_user_name" "$(command -v zfs)" > /etc/sudoers.d/bzfs-container-user
    chmod u=r,g=r,o= /etc/sudoers.d/bzfs-container-user
}

# Install managed cron files
install_cron_jobs() {
    rm -f /etc/cron.d/bzfs-*
    for file in /bzfs-config/cron.d/*; do
        [[ -f "$file" ]] || continue
        install -o root -g root -m u=rw,go=r "$file" "/etc/cron.d/bzfs-${file##*/}"
    done
}

# Security policy: Ban an IP for <ban_time> minutes after <maxretry> failed SSH authentications within <findtime> seconds
configure_fail2ban() {
    local fail2ban_enabled="${BZFS_FAIL2BAN_ENABLED:?BZFS_FAIL2BAN_ENABLED must not be empty}"
    local fail2ban_bantime="${BZFS_FAIL2BAN_BANTIME:?BZFS_FAIL2BAN_BANTIME must not be empty}"
    local fail2ban_maxretry="${BZFS_FAIL2BAN_MAXRETRY:?BZFS_FAIL2BAN_MAXRETRY must not be empty}"
    local fail2ban_findtime="${BZFS_FAIL2BAN_FINDTIME:?BZFS_FAIL2BAN_FINDTIME must not be empty}"
    local fail2ban_port="${BZFS_FAIL2BAN_PORT:?BZFS_FAIL2BAN_PORT must not be empty}"
    local fail2ban_ignoreip="${BZFS_FAIL2BAN_IGNOREIP-}"

    if [[ "$fail2ban_enabled" == "false" ]]; then
        return
    fi
    mkdir -p /etc/fail2ban/jail.d /run/fail2ban
    touch /var/log/sshd.log /var/log/hpnsshd.log /var/log/fail2ban.log
    chmod u=rw,g=r,o=r /var/log/sshd.log /var/log/hpnsshd.log /var/log/fail2ban.log
    cat > /etc/fail2ban/jail.d/bzfs-sshd.local << EOF
[DEFAULT]
backend = auto

[sshd]
enabled = true
port = ssh,${fail2ban_port}
# sshd -e writes bare messages. Use arrival time and skip old entries in the persistent logs.
filter = sshd[__prefix_line=]
datepattern = {NONE}
logpath = /var/log/sshd.log tail
          /var/log/hpnsshd.log tail
bantime = ${fail2ban_bantime}
maxretry = ${fail2ban_maxretry}
findtime = ${fail2ban_findtime}
ignoreip = ${fail2ban_ignoreip}
EOF

    fail2ban-client stop > /dev/null 2>&1 || true
    rm -f /run/fail2ban/fail2ban.sock
    "$(command -v fail2ban-server)" -b --logtarget /var/log/fail2ban.log
    fail2ban-client ping > /dev/null
}

# Stop cron and SSH daemon so PID 1 exits whenever either service stops/dies or the container is terminated
shutdown_services() {
    kill -TERM "$cron_pid" "$sshd_pid" 2> /dev/null || true
    wait "$cron_pid" "$sshd_pid" 2> /dev/null || true
}

ensure_container_user
configure_fail2ban
install_cron_jobs

mkdir -p /run/sshd
docker_install_hpnssh="${BZFS_DOCKER_INSTALL_HPNSSH:?BZFS_DOCKER_INSTALL_HPNSSH must not be empty}"
if [[ "$docker_install_hpnssh" == "true" ]]; then
    /usr/sbin/hpnsshd -D -e 2>> /var/log/hpnsshd.log &
else
    /usr/sbin/sshd -D -e 2>> /var/log/sshd.log &
fi
sshd_pid=$!

/usr/sbin/cron -f &
cron_pid=$!

trap 'shutdown_services; exit 0' TERM INT
wait -n "$cron_pid" "$sshd_pid" || true
shutdown_services
exit 1
