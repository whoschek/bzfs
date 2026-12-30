#!/usr/bin/env bash

# Regenerate man pages and shell completion, or use --check to verify the man pages are up to date.
# Prerequisites: See AGENTS.md section "How to Set up the Environment"

set -e
script_path="$(realpath "${BASH_SOURCE[0]}")"
script_dir="$(dirname "$script_path")"
cd "$script_dir"

python3 -m bzfs_main.util.markdown_from_argparse --readme=README.md --module=bzfs_main.bzfs "$@"
python3 -m bzfs_main.util.markdown_from_argparse --readme=README_bzfs_jobrunner.md --module=bzfs_main.bzfs_jobrunner "$@"
python3 -m bzfs_main.util.markdown_from_argparse --readme=README_markdown_from_argparse.md \
    --module=bzfs_main.util.markdown_from_argparse --function=_argument_parser "$@"

for arg in "$@"; do
    if [[ "$arg" == "--check" ]]; then
        exit 0  # keep it read-only
    fi
done
python3 -m bash_completion_d.shell_completion_generator > ./bash_completion_d/bzfs-shell-completion
