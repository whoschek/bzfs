#!/usr/bin/env python3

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
#
"""Install the pinned shellcheck binary and symlink it into .venv/bin/shellcheck."""

from __future__ import (
    annotations,
)
import os
import platform
import subprocess
import sys
from pathlib import (
    Path,
)
from typing import (
    Final,
)

_DOWNLOAD_URL: Final[str] = "https://github.com/koalaman/shellcheck/releases/download/"
_VERSION: Final[str] = "0.12.0"
_SHA256: Final[dict[str, str]] = {
    "darwin.aarch64": "c014f7e5f766d68c9ce6f2cd322f8c2b7e531dc7ad7f008b30ec76b6d606a307",
    "darwin.x86_64": "5d7d970bb3b1f4bbc085bb832931732628969873df9e13678cd0204ab540fc65",
    "linux.aarch64": "67c620344c90f87fe229844d537bc45499c9e6bb93efeb136d0ccf05b6f51aed",
    "linux.armv6hf": "b92d9772a4120fe310d6983fee7fa2341858b510b91c928db58c917cbb9862b9",
    "linux.riscv64": "ecf75f8c34d11a61a11b7244f93b23226c7f6bbe2f7d692547e717f59605ebc6",
    "linux.x86_64": "11b3672390576d2dc9d7172d52d51a90f917100b07e0f840a1a96bcc6bc9294e",
}


def main() -> None:
    """Install the package."""
    repo = Path(__file__).resolve().parent.parent
    system = platform.system().lower()
    machine = platform.machine().lower()
    machine = {"amd64": "x86_64", "arm64": "aarch64", "armv7l": "armv6hf", "x64": "x86_64"}.get(machine, machine)
    platform_id = f"{system}.{machine}"
    if platform_id not in _SHA256:
        raise SystemExit(f"ERROR: Unsupported shellcheck platform {platform_id}")

    package = f"shellcheck-{platform_id.replace('.', '-')}"
    target_dir = repo / ".venv" / package / f"{package}-{_VERSION}"
    binary = target_dir / f"shellcheck-v{_VERSION}" / "shellcheck"
    link = repo / ".venv" / "bin" / "shellcheck"
    if _is_expected_shellcheck_link(link, binary):
        return  # already installed

    url = f"{_DOWNLOAD_URL}/v{_VERSION}/shellcheck-v{_VERSION}.{platform_id}.tar.gz"
    cmd = [sys.executable, str(repo / "tools" / "install_npm_package.py"), package, _VERSION, url, _SHA256[platform_id]]
    subprocess.run(cmd, check=True, stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
    if not binary.is_file():
        raise SystemExit(f"ERROR: Missing {binary}")

    link.parent.mkdir(parents=True, exist_ok=True)
    tmp = link.with_name(f".shellcheck.{os.getpid()}.tmp")
    tmp.unlink(missing_ok=True)
    tmp.symlink_to(os.path.relpath(binary, link.parent))
    tmp.replace(link)  # atomic rename


def _is_expected_shellcheck_link(link: Path, binary: Path) -> bool:
    if not binary.is_file() or not link.is_symlink():
        return False
    try:
        return link.resolve(strict=True) == binary.resolve(strict=True)
    except FileNotFoundError:
        return False


#############################################################################
if __name__ == "__main__":
    main()
