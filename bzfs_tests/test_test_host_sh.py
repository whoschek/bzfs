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
"""Unit tests for `test_host.sh` input validation.

These tests ensure dangerous `bzfs_test_remote_path` values are rejected before any external commands (rsync/ssh) run.
"""

from __future__ import (
    annotations,
)
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import (
    Path,
)


#############################################################################
def suite() -> unittest.TestSuite:
    test_cases = [
        TestRemotePathValidation,
    ]
    return unittest.TestSuite(unittest.TestLoader().loadTestsFromTestCase(test_case) for test_case in test_cases)


#############################################################################
@unittest.skipIf(os.getenv("bzfs_test_mode") in ("unit", "smoke"), "Skip slow test_host.sh subprocesses")
@unittest.skipIf(shutil.which("bash") is None, "Requires bash")
class TestRemotePathValidation(unittest.TestCase):
    def setUp(self) -> None:
        self.repo_root: Path = Path(__file__).resolve().parents[1]
        self.script: str = os.path.join(self.repo_root, "test_host.sh")
        if not os.path.isfile(self.script):
            self.skipTest(f"Requires source checkout with {self.script}")

    def test_rejects_dangerous_remote_paths_before_running_rsync(self) -> None:
        # Assert that input validation rejects dangerous paths before rsync/ssh runs.
        invalid_paths: list[str] = [
            "/",
            "//",
            "///",
            ".",
            "..",
            "./x",
            "../x",
            "/.",
            "/..",
            "/./x",
            "/../x",
            "x/.",
            "x/..",
            "x/./y",
            "x/../y",
            "a/.hidden/b",
            "/tmp/bzfs",
            "/tmp/.hidden",
            "/var/tmp/bzfs-tests_1.2.3",
        ]

        for remote_path in invalid_paths:
            with self.subTest(remote_path=remote_path):
                result, marker_content = self._run_test_host_with_stubs(remote_path)
                self.assertEqual(1, result.returncode)
                self.assertIn("error: invalid bzfs_test_remote_path:", result.stderr)
                self.assertIsNone(marker_content)

    def test_allows_reasonable_remote_paths(self) -> None:
        # For valid paths, execution reaches the `rsync` invocation. Since `test_host.sh` runs
        # with `set -e`, the rsync stub's exit code becomes the script's exit code.
        valid_paths: list[str] = [
            "foo",
            "tmp/bzfs",
        ]

        for remote_path in valid_paths:
            with self.subTest(remote_path=remote_path):
                result, marker_content = self._run_test_host_with_stubs(remote_path)
                self.assertEqual(99, result.returncode)
                self.assertEqual("rsync_called\n", marker_content)

    def _run_test_host_with_stubs(self, remote_path: str) -> tuple[subprocess.CompletedProcess[str], str | None]:
        """Use an isolated PATH so even 'command rsync' and 'command ssh' reach only the executable stubs."""
        with tempfile.TemporaryDirectory(prefix="bzfs_test_test_host_") as tmpdir:
            self.assertNotIn(":", tmpdir, "The temporary directory must be a single PATH entry")
            for name in ("bash", "realpath", "dirname"):
                executable = shutil.which(name)
                assert executable is not None, name
                Path(tmpdir, name).symlink_to(os.path.abspath(executable))
            for name, status in (("rsync", 99), ("ssh", 98)):
                stub = Path(tmpdir, name)
                stub.write_text(f'#!/bin/sh\necho {name}_called >> "$marker_file"\nexit {status}\n', encoding="utf-8")
                stub.chmod(0o700)

            marker_file = Path(tmpdir, "stub_called.txt")
            result = subprocess.run(
                ["bash", self.script],
                check=False,
                cwd=self.repo_root,
                env={
                    "PATH": tmpdir,
                    "marker_file": str(marker_file),
                    "bzfs_test_remote_userhost": "u@h",
                    "bzfs_test_remote_path": remote_path,
                    "bzfs_test_remote_private_key": "_my_test_dummy_",
                },
                stdin=subprocess.DEVNULL,
                text=True,
                capture_output=True,
            )
            marker_content = marker_file.read_text(encoding="utf-8") if marker_file.exists() else None
            return result, marker_content
