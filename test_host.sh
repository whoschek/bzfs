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

# Copies the local repo to the given remote user@host:path (via rsync/ssh) and runs tests there (via ssh).
# The path in user@host:path must be a relative path without dots to prevent accidents.
# Expects params to be provided via bzfs_test_* env vars.

# shellcheck disable=SC2154
set -e
script_path="${BASH_SOURCE[0]}"
[[ "$script_path" != -* ]] || script_path="./$script_path"
script_path="$(realpath "$script_path")"
script_dir="$(dirname "$script_path")"
cd "$script_dir"
echo "Running tests on $bzfs_test_remote_userhost:$bzfs_test_remote_path ..."

die() {
    echo "error: $*" >&2
    exit 1
}

case "$bzfs_test_remote_userhost" in
    "" | -* | *@-* | *[![:alnum:]_.@-]*) die "invalid bzfs_test_remote_userhost: $bzfs_test_remote_userhost" ;;
esac
case "$bzfs_test_remote_path" in
    "" | -* | /* | *[![:alnum:]/_-]*) die "invalid bzfs_test_remote_path: $bzfs_test_remote_path" ;;
esac
bzfs_test_ssh_port="${bzfs_test_ssh_port:-22}"
case "$bzfs_test_ssh_port" in
    "" | *[![:digit:]]*) die "invalid bzfs_test_ssh_port: $bzfs_test_ssh_port" ;;
esac
case "$bzfs_test_remote_private_key" in
    "" | -* | *[![:alnum:]/_.-]*) die "invalid bzfs_test_remote_private_key: $bzfs_test_remote_private_key" ;;
esac
case "$bzfs_test_mode" in
    -* | *[![:alnum:]]*) die "invalid bzfs_test_mode: $bzfs_test_mode" ;;
esac
case "$bzfs_test_names" in
    -* | *[![:alnum:]_.,]*) die "invalid bzfs_test_names: $bzfs_test_names" ;;
esac
case "$bzfs_test_no_run_quietly" in
    -* | *[![:alnum:]]*) die "invalid bzfs_test_no_run_quietly: $bzfs_test_no_run_quietly" ;;
esac

flags="-oServerAliveInterval=0 -x -T"
rsync -a --delete --exclude=.venv --exclude=.git/hooks --compress-choice=zstd --compress-level=1 -e \
    "ssh -i $bzfs_test_remote_private_key -p $bzfs_test_ssh_port $flags" \
    -- ./ \
    "$bzfs_test_remote_userhost:$bzfs_test_remote_path"

# shellcheck disable=SC2086
ssh -n -i "$bzfs_test_remote_private_key" -p "$bzfs_test_ssh_port" $flags -- "$bzfs_test_remote_userhost" \
    "bzfs_test_ssh_port=$bzfs_test_ssh_port" \
    "bzfs_test_mode=$bzfs_test_mode" \
    "bzfs_test_names=$bzfs_test_names" \
    "bzfs_test_no_run_quietly=$bzfs_test_no_run_quietly" \
    "$bzfs_test_remote_path/test.sh"
