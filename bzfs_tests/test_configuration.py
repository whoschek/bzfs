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
"""Unit tests for the ``bzfs`` CLI."""

from __future__ import (
    annotations,
)
import errno
import functools
import logging
import os
import shutil
import socket
import stat
import sys
import tempfile
import time
import unittest
from collections.abc import (
    Callable,
)
from pathlib import (
    Path,
)
from unittest.mock import (
    MagicMock,
    patch,
)

from bzfs_main import (
    bzfs,
    configuration,
)
from bzfs_main.configuration import (
    LogParams,
    Remote,
    SnapshotLabel,
    is_same_remote,
    resolve_r2r_mode,
)
from bzfs_main.util.utils import (
    DIE_STATUS,
    UNIX_TIME_INFINITY_SECS,
)
from bzfs_tests.abstract_testcase import (
    AbstractTestCase,
)


#############################################################################
def suite() -> unittest.TestSuite:
    test_cases = [
        TestSnapshotLabel,
        TestHelperFunctions,
        TestAdditionalHelpers,
    ]
    return unittest.TestSuite(unittest.TestLoader().loadTestsFromTestCase(test_case) for test_case in test_cases)


#############################################################################
class TestSnapshotLabel(AbstractTestCase):
    def test_notimestamp_str_full_parts(self) -> None:
        """Concatenates prefix + infix + suffix; ignores timestamp.

        With non-empty infix (ending with '_') and non-empty suffix (starting with '_'), the result naturally contains a
        double underscore at the junction.
        """
        label = SnapshotLabel(prefix="bzfs_", infix="us-west-1_", timestamp="2025-01-01_12-00-00", suffix="_hourly")
        self.assertEqual("bzfs_,us-west-1_,_hourly", label.notimestamp_str())

    def test_notimestamp_str_empty_infix(self) -> None:
        """Empty infix still yields valid concatenation of prefix and suffix."""
        label = SnapshotLabel(prefix="bzfs_", infix="", timestamp="2025-01-01_12-00-00", suffix="_daily")
        self.assertEqual("bzfs_,,_daily", label.notimestamp_str())

    def test_notimestamp_str_empty_suffix(self) -> None:
        """Empty suffix preserves trailing underscore from prefix/infix."""
        label = SnapshotLabel(prefix="bzfs_", infix="us_", timestamp="2025-01-01_12-00-00", suffix="")
        self.assertEqual("bzfs_,us_,", label.notimestamp_str())

    def test_notimestamp_str_hash_stability_across_timestamps(self) -> None:
        """Hash over notimestamp_str() must be identical for labels differing only in timestamp."""
        a = SnapshotLabel(prefix="bzfs_", infix="us_", timestamp="2025-01-01_00-00-00", suffix="_hourly")
        b = SnapshotLabel(prefix="bzfs_", infix="us_", timestamp="2025-01-01_00-00-01", suffix="_hourly")
        self.assertEqual(a.notimestamp_str(), b.notimestamp_str())

    def test_str_full_parts(self) -> None:
        label = SnapshotLabel(prefix="bzfs_", infix="us-west-1_", timestamp="2025-01-01_12-00-00", suffix="_hourly")
        self.assertEqual("bzfs_us-west-1_2025-01-01_12-00-00_hourly", str(label))

    def test_str_empty_infix(self) -> None:
        label = SnapshotLabel(prefix="bzfs_", infix="", timestamp="2025-01-01_12-00-00", suffix="_daily")
        self.assertEqual("bzfs_2025-01-01_12-00-00_daily", str(label))

    def test_str_empty_suffix(self) -> None:
        label = SnapshotLabel(prefix="bzfs_", infix="us_", timestamp="2025-01-01_12-00-00", suffix="")
        self.assertEqual("bzfs_us_2025-01-01_12-00-00", str(label))

    def test_str_empty_timestamp(self) -> None:
        label = SnapshotLabel(prefix="bzfs_", infix="us_", timestamp="", suffix="_daily")
        self.assertEqual("bzfs_us__daily", str(label))


#############################################################################
class TestHelperFunctions(AbstractTestCase):
    def test_validate_quoting(self) -> None:
        params = self.make_params(args=self.argparser_parse_args(args=["src", "dst"]))
        params._validate_quoting([""])
        params._validate_quoting(["foo"])
        with self.assertRaises(SystemExit):
            params._validate_quoting(['foo"'])
        with self.assertRaises(SystemExit):
            params._validate_quoting(["foo'"])
        with self.assertRaises(SystemExit):
            params._validate_quoting(["foo`"])

    def test_validate_arg(self) -> None:
        params = self.make_params(args=self.argparser_parse_args(args=["src", "dst"]))
        params.validate_arg("")
        params.validate_arg("foo")
        with self.assertRaises(SystemExit):
            params.validate_arg("foo ")
        with self.assertRaises(SystemExit):
            params.validate_arg("foo" + "\t")
        with self.assertRaises(SystemExit):
            params.validate_arg("foo" + "\t", allow_spaces=True)
        params.validate_arg("foo bar", allow_spaces=True)
        with self.assertRaises(SystemExit):
            params.validate_arg(" foo  bar ", allow_spaces=False)
        params.validate_arg(" foo  bar ", allow_spaces=True)
        with self.assertRaises(SystemExit):
            params.validate_arg("foo'bar")
        params.validate_arg("foo'bar", allow_all=True)
        with self.assertRaises(SystemExit):
            params.validate_arg('foo"bar')
        params.validate_arg('foo"bar', allow_all=True)
        with self.assertRaises(SystemExit):
            params.validate_arg("foo\tbar")
        params.validate_arg("foo\tbar", allow_all=True)
        with self.assertRaises(SystemExit):
            params.validate_arg("foo`bar")
        params.validate_arg("foo`bar", allow_all=True)
        with self.assertRaises(SystemExit):
            params.validate_arg("foo\nbar")
        params.validate_arg("foo\nbar", allow_all=True)
        with self.assertRaises(SystemExit):
            params.validate_arg("foo\rbar")
        params.validate_arg("foo\rbar", allow_all=True)
        params.validate_arg(" foo  bar ", allow_all=True)

    def test_exclude_dataset_property_accepts_user_property(self) -> None:
        """Accept a namespaced ZFS user property for dataset filtering."""
        args = self.argparser_parse_args(["src", "dst", "--exclude-dataset-property=backup:skip"])
        self.assertEqual("backup:skip", self.make_params(args).exclude_dataset_property)

    def test_exclude_dataset_property_rejects_assignment(self) -> None:
        """The option takes a property name, so a name=value assignment must fail during configuration."""
        args = self.argparser_parse_args(["src", "dst", "--exclude-dataset-property=backup:skip=true"])
        with self.assertRaisesRegex(SystemExit, "Invalid ZFS property name.*--exclude-dataset-property"):
            self.make_params(args)

    def test_validate_program_name_must_not_be_empty(self) -> None:
        args = self.argparser_parse_args(args=["src", "dst"])
        args.zpool_program = ""
        with self.assertRaises(SystemExit):
            self.make_params(args=args)
        args.zpool_program = None
        with self.assertRaises(SystemExit):
            self.make_params(args=args)

    def test_validate_program_name_must_not_contain_special_chars(self) -> None:
        args = self.argparser_parse_args(args=["src", "dst"])
        args.zpool_program = "true;false"
        with self.assertRaises(SystemExit):
            self.make_params(args=args)
        args.zpool_program = "echo foo|cat"
        with self.assertRaises(SystemExit):
            self.make_params(args=args)
        args.zpool_program = "foo>bar"
        with self.assertRaises(SystemExit):
            self.make_params(args=args)
        args.zpool_program = "foo\nbar"
        with self.assertRaises(SystemExit):
            self.make_params(args=args)
        args.zpool_program = "foo\\bar"
        with self.assertRaises(SystemExit):
            self.make_params(args=args)

    def test_split_args(self) -> None:
        params = self.make_params(args=self.argparser_parse_args(args=["src", "dst"]))
        self.assertEqual([], params.split_args(""))
        self.assertEqual([], params.split_args("  "))
        self.assertEqual(["foo", "bar", "baz"], params.split_args("foo  bar baz"))
        self.assertEqual(["foo", "bar", "baz"], params.split_args(" foo  bar\tbaz "))
        self.assertEqual(["foo", "bar", "baz"], params.split_args("foo", "bar", "baz"))
        self.assertEqual(["foo", "baz"], params.split_args("foo", "", "baz"))
        self.assertEqual(["foo", "bar", "baz"], params.split_args("foo", ["bar", "", "baz"]))
        self.assertEqual(["foo"], params.split_args("foo", []))
        with self.assertRaises(SystemExit):
            params.split_args("'foo'")
        with self.assertRaises(SystemExit):
            params.split_args("`foo`")
        with self.assertRaises(SystemExit):
            params.split_args("$foo")
        self.assertEqual(["'foo'"], params.split_args("'foo'", allow_all=True))
        with self.assertRaises(SystemExit):
            params.split_args('"foo"')
        self.assertEqual(['"foo"'], params.split_args('"foo"', allow_all=True))
        self.assertEqual(["foo", "bar baz"], params.split_args("foo", "bar baz"))
        self.assertEqual(["foo", "bar\tbaz"], params.split_args("foo", "bar\tbaz"))
        self.assertEqual(["foo", "bar\nbaz"], params.split_args("foo", "bar\nbaz"))
        self.assertEqual(["foo", "bar\rbaz"], params.split_args("foo", "bar\rbaz"))

    def test_send_option_catalog_and_aliases(self) -> None:
        """Checks the complete allowed flag catalog and resume policy with expectations independent of parser constants."""
        params = self.make_params(self.argparser_parse_args(["src", "dst"]))
        for short, long, resumable in [
            ("-D -L -V -c -w", "--dedup --large-block --proctitle --compressed --raw", True),
            ("-R -U -b -h -p -s", "--replicate --no-preserve-encryption --backup --holds --props --skip-missing", False),
        ]:
            for spelling in (short, long):
                with self.subTest(spelling=spelling):
                    options = spelling.split()
                    self.assertEqual(options, params._fix_send_opts(options)[0])
                    self.assertEqual(options if resumable else [], params._fix_send_resume_opts(options)[0])
        self.assertEqual(["-p", "--props", "-p"], params._fix_send_opts(["-p", "--prop", "-p"])[0])

    def test_send_option_arguments(self) -> None:
        """Preserves grouped, attached and abbreviated arguments through public parsing, omitting them on resume."""
        for options, argument in [
            ("-hXpool/hidden-denIt", "--exclude=pool/hidden-denIt"),
            ("-hX pool/hidden-denIt", "--exclude=pool/hidden-denIt"),
            ("-hd-n", "--redact=-n"),
            ("-hd -w", "--redact=-w"),
            ("-h --redact=-P", "--redact=-P"),
            ("-h --red --", "--redact=--"),
            ("-h --ex=pool/hidden", "--exclude=pool/hidden"),
        ]:
            with self.subTest(options=options):
                args = self.argparser_parse_args(["src", "dst", f"--zfs-send-program-opts={options} -cw"])
                params = self.make_params(args)
                self.assertEqual(("-h", argument, "-c", "-w"), params.zfs_send_program_opts)
                self.assertEqual(("-c", "-w"), params.zfs_send_resume_opts)

    def test_ambiguous_send_options_match_native_catalog(self) -> None:
        """Resolves prefixes against the full native catalog before applying bzfs policy exclusions."""
        params = self.make_params(self.argparser_parse_args(["src", "dst"]))
        for option in ["--d", "--e=pool/hidden", "--re", "--p"]:
            for fixer in [params._fix_send_opts, params._fix_send_resume_opts]:
                with self.subTest(option=option, fixer=fixer), self.assertRaisesRegex(SystemExit, "not a unique prefix"):
                    fixer([option])

    def test_zfs_option_syntax_errors(self) -> None:
        """Rejects malformed syntax in all helpers, including missing/empty values on options omitted during resume."""
        params = self.make_params(self.argparser_parse_args(["src", "dst"]))
        cases: list[tuple[Callable[[list[str]], object], object]] = [
            (params._fix_send_opts, ([], [])),
            (params._fix_send_resume_opts, ([], [])),
            (functools.partial(params._fix_recv_opts, preserve_properties=frozenset()), ([], [], [], [])),
        ]
        for fixer, empty in cases:
            self.assertEqual(empty, fixer([]))
            self.assertEqual(empty, fixer(["--"]))
            for options in [["--unknown"], ["-q"], ["--help"], ["-?"], ["-v=bad"], ["-v", "operand"], ["--", "-v"]]:
                with self.subTest(fixer=fixer, options=options), self.assertRaisesRegex(SystemExit, "Invalid ZFS"):
                    fixer(options)
        for fixer in [params._fix_send_opts, params._fix_send_resume_opts]:
            for options in [["-vd"], ["--redact="], ["-X", ""], ["--raw=bad"]]:
                with self.subTest(fixer=fixer, options=options), self.assertRaisesRegex(SystemExit, "Invalid ZFS"):
                    fixer(options)
        for options in [
            ["-o"],
            ["-x"],
            ["-o", ""],
            ["-x", ""],
            ["-o", "name1=value1", "-o"],
            ["-o", "name1=value1", "-x"],
            ["-o", "-o", "name1=value1"],
            ["-x", "-x", "name1=value1"],
            [" -o ", " -o ", "name1=value1"],
            ["--raw"],
        ]:
            with self.subTest(options=options), self.assertRaisesRegex(SystemExit, "Invalid ZFS"):
                params._fix_recv_opts(options, frozenset())

    def test_managed_zfs_flags_fail_during_params_initialization(self) -> None:
        """Rejects incompatible modes individually so one rejection cannot mask another wrongly accepted mode."""
        for name, values in [
            (
                "--zfs-send-program-opts",
                "-S -e -n --saved --embed --dryrun --res=token -hIbase -hibase -ht1-token -hnXpool/hidden".split(),
            ),
            ("--zfs-recv-program-opts", ["-h" + flag for flag in "AFcdens"]),
            ("--zfs-recv-program-opt", ["-F"]),
        ]:
            for value in values:
                with self.subTest(name=name, value=value), self.assertRaisesRegex(SystemExit, "Invalid ZFS.*not allowed"):
                    self.make_params(self.argparser_parse_args(["src", "dst", f"{name}={value}"]))

    def test_recv_options_preserve_properties(self) -> None:
        """Preserves receive flags, grouped properties, order and empty/space-containing values through both CLI forms."""
        args = self.argparser_parse_args(
            [
                "src",
                "dst",
                "--zfs-recv-program-opts=-hMuoorg:empty= -xorg:first -o org:key=denIsFA=a=b -x org:first",
                "--zfs-recv-program-opt=-o",
                "--zfs-recv-program-opt=org:space=a b",
            ]
        )
        params = self.make_params(args)
        expected = "-h -M -u -o org:empty= -x org:first -o org:key=denIsFA=a=b -x org:first".split()
        expected += ["-o", "org:space=a b"]
        self.assertEqual(tuple(expected), params.zfs_recv_program_opts)
        parsed = [
            ("-h", ""),
            ("-M", ""),
            ("-u", ""),
            ("-o", "org:empty="),
            ("-x", "org:first"),
            ("-o", "org:key=denIsFA=a=b"),
            ("-x", "org:first"),
            ("-o", "org:space=a b"),
        ]
        self.assertEqual(tuple(parsed), params.zfs_recv_program_getopts)
        self.assertEqual(
            (expected, ["org:remaining"], ["-h", "-M", "-u", "-o", "-x", "-o", "-x", "-o"], parsed),
            params._fix_recv_opts(expected, frozenset(["org:first", "org:remaining"])),
        )
        self.assertEqual(
            {"org:empty", "org:first", "org:key", "org:space"},
            bzfs.Job.recv_option_property_names(params.zfs_recv_program_getopts),
        )

    def test_fix_recv_opts_with_preserve_properties(self) -> None:
        """Keeps property protection consistent across attached/separate values and rejects extra operands."""
        mp = "mountpoint"
        cr = "createtxg"
        params = self.make_params(args=self.argparser_parse_args(args=["src", "dst"]))
        self.assertEqual((["-o", "compression=lz4"], []), params._fix_recv_opts(["-o", "compression=lz4"], frozenset())[:2])
        self.assertEqual((["-o", "compression=lz4"], []), params._fix_recv_opts(["-ocompression=lz4"], frozenset())[:2])
        self.assertEqual((["-x", mp], []), params._fix_recv_opts(["-x", mp], frozenset([mp]))[:2])
        self.assertEqual((["-x", mp], []), params._fix_recv_opts([f"-x{mp}"], frozenset([mp]))[:2])
        with self.assertRaises(SystemExit):
            params._fix_recv_opts(["-o", f"{mp}=foo"], frozenset([mp]))
        with self.assertRaises(SystemExit):
            params._fix_recv_opts([f"-o{mp}=foo"], frozenset([mp]))
        self.assertEqual(([], [mp]), params._fix_recv_opts([], frozenset([mp]))[:2])
        with self.assertRaises(SystemExit):
            params._fix_recv_opts(["-u", mp], frozenset([mp]))
        self.assertEqual((["-x", mp], []), params._fix_recv_opts(["-x", mp], frozenset([mp]))[:2])
        self.assertEqual((["-x", mp, "-x", cr], []), params._fix_recv_opts(["-x", mp, "-x", cr], frozenset([mp]))[:2])
        self.assertEqual(([], [cr, mp]), params._fix_recv_opts([], frozenset([mp, cr]))[:2])

    def test_fix_send_recv_opts_declarative_specs_and_exclusions(self) -> None:
        """Checks aliases and exclusions while retaining parsed option/value boundaries, including omitted options."""
        fixer = functools.partial(
            configuration._fix_send_recv_opts,
            short_opts="q:",
            long_opts={"--flag": "-f", "--value=": "-a", "--only": None, "--drop=": None},
            exclude_short_opts="f",
            exclude_long_opts=frozenset(["--drop"]),
        )
        self.assertEqual(
            (
                ["--only", "--value=-f", "-q", "--drop"],
                [],
                ["--only", "-a", "-q"],
                [("--only", ""), ("-a", "-f"), ("-q", "--drop")],
            ),
            fixer(["--only", "-a-f", "-q", "--drop"]),
        )
        self.assertEqual(
            (["--drop=-f"], [], ["--drop"], [("--drop", "-f")]),
            fixer(["--dro", "-f"], exclude_long_opts=frozenset()),
        )
        for options in [["-f"], ["--flag"], ["--dro=value"]]:
            with self.subTest(options=options), self.assertRaisesRegex(SystemExit, "Invalid ZFS.*not allowed"):
                fixer(options)
        self.assertEqual(
            (
                ["--value=-f", "--only"],
                [],
                ["--flag", "--drop", "--value", "--only"],
                [("--flag", ""), ("--drop", "--only"), ("--value", "-f"), ("--only", "")],
            ),
            fixer(["--flag", "--drop", "--only", "--value=-f", "--only"], exclude_action="omit"),
        )
        for options in [["--drop"], ["--drop="]]:
            with self.subTest(options=options), self.assertRaisesRegex(SystemExit, "Invalid ZFS"):
                fixer(options, exclude_action="omit")

    def test_delete_stale_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            new_socket_file = os.path.join(tmpdir, "s_new_socket_file")
            Path(new_socket_file).touch()
            stale_socket_file = os.path.join(tmpdir, "s_stale_socket_file")
            Path(stale_socket_file).touch()
            one_hundred_days_ago = time.time() - 100 * 24 * 60 * 60
            os.utime(stale_socket_file, (one_hundred_days_ago, one_hundred_days_ago))
            sdir = os.path.join(tmpdir, "s_dir")
            os.mkdir(sdir)
            non_socket_file = os.path.join(tmpdir, "f")
            Path(non_socket_file).touch()

            configuration._delete_stale_files(tmpdir, prefix="s", millis=31 * 24 * 60 * 60 * 1000)

            self.assertTrue(os.path.exists(new_socket_file))
            self.assertFalse(os.path.exists(stale_socket_file))
            self.assertTrue(os.path.exists(sdir))
            self.assertTrue(os.path.exists(non_socket_file))

    def test_delete_stale_files_ssh_alive(self) -> None:
        """Socket file with a live pid (current process) should NOT be removed."""
        with tempfile.TemporaryDirectory() as tmpdir:
            socket_name = f"s{os.getpid()}foo"
            socket_path = os.path.join(tmpdir, socket_name)
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)  # create a real UNIX domain socket
            try:
                sock.bind(socket_path)
                time.sleep(0.001)  # sleep to ensure the file's mtime is in the past
                # Call delete_stale_files with millis=0 to mark all files as stale.
                configuration._delete_stale_files(tmpdir, prefix="s", millis=0, ssh=True)
                # The file should still exist because the current process is alive.
                self.assertTrue(os.path.exists(socket_path))
            finally:
                sock.close()
                if os.path.exists(socket_path):
                    os.remove(socket_path)

    def test_delete_stale_files_ssh_stale(self) -> None:
        """Socket file with a non-existent pid should be removed."""
        with tempfile.TemporaryDirectory() as tmpdir:
            # This fake PID is extremely unlikely to be alive because it is orders of magnitude higher than the typical
            # range of process IDs on Unix-like systems:
            fake_pid = 2**31 - 1  # 2147483647

            socket_name = f"s{fake_pid}foo"
            socket_path = os.path.join(tmpdir, socket_name)
            sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)  # create a real UNIX domain socket
            try:
                sock.bind(socket_path)
                time.sleep(0.001)  # sleep to ensure the file's mtime is in the past
                configuration._delete_stale_files(tmpdir, prefix="s", millis=0, ssh=True)
                # The file should be removed because the fake pid is not alive.
                self.assertFalse(os.path.exists(socket_path))
            finally:
                sock.close()
                if os.path.exists(socket_path):
                    os.remove(socket_path)

    def test_delete_stale_files_ssh_regular_file(self) -> None:
        """A regular file should be removed even when ssh=True."""
        with tempfile.TemporaryDirectory() as tmpdir:
            regular_file = os.path.join(tmpdir, "s_regular_file")
            Path(regular_file).touch()
            configuration._delete_stale_files(tmpdir, prefix="s", millis=0, ssh=True)
            self.assertFalse(os.path.exists(regular_file))

    def test_unset_matching_env_vars_include_overrides_exclude(self) -> None:
        """Include must take precedence over exclude; only excluded-and-not-included vars are unset."""
        # Arrange a clean, isolated environment snapshot for this test
        with patch.dict(os.environ, {"FOO_BAR": "x", "KEEP_ME": "y", "PATH": os.environ.get("PATH", "")}, clear=False):
            # Build args with both include and exclude; include should protect KEEP_ME even if excluded by pattern
            args = self.argparser_parse_args(
                [
                    "src",
                    "dst",
                    "--exclude-envvar-regex",
                    "FOO.*",
                    "--exclude-envvar-regex",
                    "KEEP_.*",
                    "--include-envvar-regex",
                    "KEEP_.*",
                ]
            )

            # Ensure a fresh latch for this test so unsetting runs deterministically
            configuration._UNSET_ENV_VARS_LATCH.value = True
            params = self.make_params(args=args)
            params._unset_matching_env_vars(args)

            # Excluded and not included -> removed
            self.assertNotIn("FOO_BAR", os.environ)
            # Included -> retained even though it matches an exclude pattern
            self.assertIn("KEEP_ME", os.environ)

    def test_lock_file_name_secure_directory(self) -> None:
        """Lock file path should live in a private, non-world-writable directory."""
        args = self.argparser_parse_args(args=["src", "dst"])  # ensure a concrete log dir is configured
        log_params = LogParams(args)
        params = self.make_params(args=args, log_params=log_params)

        lock_file = params.lock_file_name()

        # The lock should be placed under a dedicated per-user locks directory next to the log parent dir
        log_parent_dir = os.path.dirname(log_params.log_dir)
        expected_locks_dir = os.path.join(log_parent_dir, ".locks")
        self.assertTrue(lock_file.startswith(expected_locks_dir + os.sep))

        # The locks directory should exist and be private to the current user (rwx------)
        st_mode = os.stat(expected_locks_dir).st_mode
        self.assertEqual(stat.S_IMODE(st_mode), stat.S_IRWXU)

    def test_lock_file_name_distinguishes_ssh_ports(self) -> None:
        """Distinct SSH ports must produce distinct periodic-job lock paths."""
        common_args = ["src", "dst", "--ssh-src-host", "src-host", "--ssh-dst-host", "dst-host"]
        args1 = self.argparser_parse_args(common_args + ["--ssh-src-port", "22", "--ssh-dst-port", "22"])
        params1 = self.make_params(args=args1, log_params=LogParams(args1))
        args2 = self.argparser_parse_args(common_args + ["--ssh-src-port", "2222", "--ssh-dst-port", "2222"])
        params2 = self.make_params(args=args2, log_params=LogParams(args2))
        self.assertNotEqual(params1.lock_file_name(), params2.lock_file_name())

    def test_lock_file_name_distinguishes_ssh_config_files(self) -> None:
        """Distinct SSH config files must produce distinct periodic-job lock paths."""
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg_a = os.path.join(tmpdir, "bzfs_ssh_config_a")
            cfg_b = os.path.join(tmpdir, "bzfs_ssh_config_b")
            Path(cfg_a).touch()
            Path(cfg_b).touch()
            common_args = ["src", "dst", "--ssh-src-host", "src-host", "--ssh-dst-host", "dst-host"]
            args1 = self.argparser_parse_args(
                common_args + [f"--ssh-src-config-file={cfg_a}", f"--ssh-dst-config-file={cfg_a}"]
            )
            params1 = self.make_params(args=args1, log_params=LogParams(args1))
            args2 = self.argparser_parse_args(
                common_args + [f"--ssh-src-config-file={cfg_b}", f"--ssh-dst-config-file={cfg_b}"]
            )
            params2 = self.make_params(args=args2, log_params=LogParams(args2))
            self.assertNotEqual(params1.lock_file_name(), params2.lock_file_name())

    def test_custom_ssh_config_file_must_match_file_name_pattern(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            good_cfg = os.path.join(tmpdir, "bzfs_ssh_config.cfg")
            Path(good_cfg).touch()
            args = self.argparser_parse_args(["src", "dst", "--ssh-src-config-file", good_cfg])
            self.make_params(args=args)

            bad_cfg = os.path.join(tmpdir, "bad_file_name.cfg")
            Path(bad_cfg).touch()
            args = self.argparser_parse_args(["src", "dst", "--ssh-src-config-file", bad_cfg])
            with self.assertRaises(SystemExit):
                self.make_params(args=args)

    def test_custom_ssh_config_file_rejects_symlink(self) -> None:
        """SSH config path validation must reject a symlinked top-level file."""
        with tempfile.TemporaryDirectory() as tmpdir:
            target = os.path.join(tmpdir, "bzfs_ssh_config_real")
            symlink = os.path.join(tmpdir, "bzfs_ssh_config_link")
            Path(target).touch()
            os.symlink(target, symlink)
            args = self.argparser_parse_args(["src", "dst", "--ssh-src-config-file", symlink])
            with self.assertRaises(OSError) as cm:
                self.make_params(args=args)
            self.assertIn(cm.exception.errno, (errno.ELOOP, errno.EMLINK))
            self.assertEqual(symlink, cm.exception.filename)

    def test_validate_snapshot_name(self) -> None:
        SnapshotLabel("foo_", "", "", "").validate_label("")
        SnapshotLabel("foo_", "", "", "_foo").validate_label("")
        SnapshotLabel("foo_", "foo_", "", "_foo").validate_label("")
        with self.assertRaises(SystemExit):
            SnapshotLabel("", "", "", "").validate_label("")
        with self.assertRaises(SystemExit):
            SnapshotLabel("foo__", "", "", "").validate_label("")
        with self.assertRaises(SystemExit):
            SnapshotLabel("foo_", "foo__", "", "_foo").validate_label("")
        with self.assertRaises(SystemExit):
            SnapshotLabel("foo_", "foo_", "", "__foo").validate_label("")
        with self.assertRaises(SystemExit):
            SnapshotLabel("foo", "", "", "").validate_label("")
        with self.assertRaises(SystemExit):
            SnapshotLabel("foo_", "foo", "", "").validate_label("")
        with self.assertRaises(SystemExit):
            SnapshotLabel("foo_", "", "", "foo").validate_label("")
        with self.assertRaises(SystemExit):
            SnapshotLabel("foo@bar_", "", "", "").validate_label("")
        with self.assertRaises(SystemExit):
            SnapshotLabel("foo/bar_", "", "", "").validate_label("")
        self.assertTrue(str(SnapshotLabel("foo_", "", "", "")))

    def test_CreateSrcSnapshotConfig(self) -> None:  # noqa: N802
        params = self.make_params(args=bzfs.argument_parser().parse_args(["src", "dst"]))

        good_args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str({"foo": {"onsite": {"adhoc": 1}}}),
                "--create-src-snapshots-timeformat=xxx",
            ]
        )
        config = configuration.CreateSrcSnapshotConfig(good_args, params)
        self.assertTrue(str(config))
        self.assertListEqual(["foo_onsite_xxx_adhoc"], [str(label) for label in config.snapshot_labels()])

        foo_bar_periods = {"us-west-1": {"hourly": 1, "weekly": 1, "daily": 1, "baz": 1}}
        periods = {"foo": foo_bar_periods, "bar": foo_bar_periods}
        good_args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str(periods),
                "--create-src-snapshots-timeformat=xxx",
            ]
        )
        config = configuration.CreateSrcSnapshotConfig(good_args, params)
        self.assertListEqual(
            [
                "bar_us-west-1_xxx_weekly",
                "foo_us-west-1_xxx_weekly",
                "bar_us-west-1_xxx_daily",
                "foo_us-west-1_xxx_daily",
                "bar_us-west-1_xxx_hourly",
                "foo_us-west-1_xxx_hourly",
                "bar_us-west-1_xxx_baz",
                "foo_us-west-1_xxx_baz",
            ],
            [str(label) for label in config.snapshot_labels()],
        )

        good_args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str({"prod": {"onsite": {"daily": 0}}}),  # retention_amount == 0
                "--create-src-snapshots-timeformat=xxx",
            ]
        )
        config = configuration.CreateSrcSnapshotConfig(good_args, params)
        self.assertListEqual([], [str(label) for label in config.snapshot_labels()])

        good_args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str({"prod": {"": {"": 1}}}),  # empty infix and suffix
                "--create-src-snapshots-timeformat=%Yxxx",
            ]
        )
        config = configuration.CreateSrcSnapshotConfig(good_args, params)
        self.assertListEqual([f"prod_{config.current_datetime:%Y}xxx"], [str(label) for label in config.snapshot_labels()])

        good_args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots",
                "--create-src-snapshots-timeformat=%Y%m%d_%H%M%S_%F",  # %F is a non-standard hack to support milliseconds
            ]
        )
        config = configuration.CreateSrcSnapshotConfig(good_args, params)
        self.assertEqual(1, len(config.snapshot_labels()))
        label = config.snapshot_labels()[0]
        self.assertTrue(bool(str(label)))
        self.assertEqual("bzfs_", label.prefix)
        self.assertEqual("onsite_", label.infix)
        self.assertEqual("_adhoc", label.suffix)
        self.assertEqual(len("20250301_220830_222"), len(label.timestamp))

        # Snapshot name generated by --create-src-snapshots-* options must be a valid ZFS snapshot name
        bad_args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str({"..": {"onsite": {"adhoc": 1}}}),
                "--create-src-snapshots-timeformat=",
            ]
        )
        with self.assertRaises(SystemExit):
            configuration.CreateSrcSnapshotConfig(bad_args, params)

        # Snapshot name generated by --create-src-snapshots-* options must not be empty or begin with underscore
        bad_args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str({"": {"onsite": {"adhoc": 1}}}),
                "--create-src-snapshots-timeformat=",
            ]
        )
        with self.assertRaises(SystemExit):
            configuration.CreateSrcSnapshotConfig(bad_args, params)

        # Period amount must not be negative
        bad_args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str({"prod": {"onsite": {"hourly": -1}}}),
            ]
        )
        with self.assertRaises(SystemExit):
            configuration.CreateSrcSnapshotConfig(bad_args, params)

        # Period duration should be a divisor of 86400 seconds without remainder so snapshot timestamps repeat every day
        bad_args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str({"prod": {"onsite": {"7hourly": 1}}}),
            ]
        )
        with self.assertRaises(SystemExit):
            configuration.CreateSrcSnapshotConfig(bad_args, params)

        # Period duration should be a divisor of 86400 seconds without remainder so snapshot timestamps repeat every day
        bad_args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str({"prod": {"onsite": {"7minutely": 1}}}),
            ]
        )
        with self.assertRaises(SystemExit):
            configuration.CreateSrcSnapshotConfig(bad_args, params)

        # Period duration should be a divisor of 86400 seconds without remainder so snapshot timestamps repeat every day
        bad_args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str({"prod": {"onsite": {"7secondly": 1}}}),
            ]
        )
        with self.assertRaises(SystemExit):
            configuration.CreateSrcSnapshotConfig(bad_args, params)

        # Period duration should be a divisor of 86400 seconds without remainder so snapshot timestamps repeat every day
        bad_args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str({"prod": {"onsite": {"86401secondly": 1}}}),
            ]
        )
        with self.assertRaises(SystemExit):
            configuration.CreateSrcSnapshotConfig(bad_args, params)

        # Period duration should be a divisor of 12 months without remainder so that snapshots will be created at the same
        # time every year
        bad_args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str({"prod": {"onsite": {"5monthly": 1}}}),
            ]
        )
        with self.assertRaises(SystemExit):
            configuration.CreateSrcSnapshotConfig(bad_args, params)

        good_args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str({"prod": {"onsite": {"6monthly": 1}}}),
            ]
        )
        configuration.CreateSrcSnapshotConfig(good_args, params)

        args = bzfs.argument_parser().parse_args(["src", "dst"])
        params.daemon_frequency = "2secondly"  # type: ignore[misc]  # cannot assign to final attribute
        config = configuration.CreateSrcSnapshotConfig(args, params)
        self.assertDictEqual({"_2secondly": (2, "secondly")}, config.suffix_durations)

        args = bzfs.argument_parser().parse_args(["src", "dst"])
        params.daemon_frequency = "2seconds"  # type: ignore[misc]  # cannot assign to final attribute
        with self.assertRaises(SystemExit):
            configuration.CreateSrcSnapshotConfig(args, params)

        args = bzfs.argument_parser().parse_args(["src", "dst"])
        params.daemon_frequency = "-2secondly"  # type: ignore[misc]  # cannot assign to final attribute
        with self.assertRaises(SystemExit):
            configuration.CreateSrcSnapshotConfig(args, params)

        args = bzfs.argument_parser().parse_args(["src", "dst"])
        params.daemon_frequency = "2adhoc"  # type: ignore[misc]  # cannot assign to final attribute
        with self.assertRaises(SystemExit):
            configuration.CreateSrcSnapshotConfig(args, params)

    def test_create_src_snapshot_timeformat_requires_year_for_empty_target(self) -> None:
        """Reject missing year prefixes when a CLI creation plan contains an empty target."""
        params = self.make_params(args=bzfs.argument_parser().parse_args(["src", "dst"]))
        args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str({"prod": {"": {"daily": 1}}}),
                "--create-src-snapshots-timeformat=%d-%m-%Y",
            ]
        )
        with self.assertRaisesRegex(SystemExit, "--create-src-snapshots-timeformat: Must start with '%Y'"):
            configuration.CreateSrcSnapshotConfig(args, params)

    def test_snapshot_label_attributes_parse_preserves_written_threshold(self) -> None:
        """Parse zero and positive integer thresholds directly to verify accepted values survive validation."""
        for value in (0, 1, 1234):
            with self.subTest(value=value):
                attributes = configuration.SnapshotLabelAttributes.parse({"written_threshold": value})
                self.assertEqual(value, attributes.written_threshold)

    def test_create_src_snapshots_plan_attributes_rejects_invalid_written_threshold(self) -> None:
        """Reject non-integer and negative thresholds in valid CLI plans, checking the diagnostic and exit status."""
        for value in ("1", -1):
            with self.subTest(value=value):
                args = self.argparser_parse_args(
                    [
                        "src",
                        "dst",
                        "--create-src-snapshots",
                        "--create-src-snapshots-plan=" + str({"prod": {"onsite": {"secondly": 1}}}),
                        "--create-src-snapshots-plan-attributes="
                        + str({"prod": {"onsite": {"secondly": {"written_threshold": value}}}}),
                    ]
                )
                with self.assertRaisesRegex(
                    SystemExit,
                    f"^--create-src-snapshots-plan-attributes: written_threshold must be a non-negative int: {value!r}$",
                ) as context:
                    self.make_params(args=args)
                self.assertEqual(DIE_STATUS, context.exception.code)

    def test_create_src_snapshots_plan_attributes_rejects_unknown_attribute(self) -> None:
        """Reject an unknown attribute in an otherwise valid CLI plan, checking its diagnostic and exit status."""
        args = self.argparser_parse_args(
            [
                "src",
                "dst",
                "--create-src-snapshots",
                "--create-src-snapshots-plan=" + str({"prod": {"onsite": {"secondly": 1}}}),
                "--create-src-snapshots-plan-attributes="
                + str({"prod": {"onsite": {"secondly": {"unknown_attribute": 1}}}}),
            ]
        )
        with self.assertRaisesRegex(
            SystemExit, "^--create-src-snapshots-plan-attributes: Invalid attribute name: 'unknown_attribute'$"
        ) as context:
            self.make_params(args=args)
        self.assertEqual(DIE_STATUS, context.exception.code)

    def test_MonitorSnapshotsConfig(self) -> None:  # noqa: N802
        def plan(alerts: dict[str, configuration.MonitorAlertSettings]) -> str:
            return str({"z": {"onsite": {"100millisecondly": alerts}}})

        params = self.make_params(args=bzfs.argument_parser().parse_args(["src", "dst"]))

        args = bzfs.argument_parser().parse_args(
            ["src", "dst", "--monitor-snapshots=" + plan({"latest": {"warning": "1 millis", "critical": "2 millis"}})]
        )
        config = configuration.MonitorSnapshotsConfig(args, params)
        self.assertTrue(str(config))
        self.assertListEqual(
            [(100 + 1, 100 + 2)],
            [(alert.latest.warning_millis, alert.latest.critical_millis) for alert in config.alerts],  # type: ignore
        )
        self.assertListEqual([None], [alert.oldest for alert in config.alerts])
        self.assertListEqual(["z_onsite__100millisecondly"], [str(alert.label) for alert in config.alerts])
        self.assertTrue(config.enable_monitor_snapshots)
        self.assertFalse(config.dont_warn)
        self.assertFalse(config.dont_crit)

        args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--monitor-snapshots=" + plan({"oldest": {"warning": "1 millis", "critical": "2 millis", "cycles": 3}}),
            ]
        )
        config = configuration.MonitorSnapshotsConfig(args, params)
        self.assertEqual(3, config.monitor_snapshots["z"]["onsite"]["100millisecondly"]["oldest"]["cycles"])
        self.assertTrue(str(config))
        self.assertListEqual([None], [alert.latest for alert in config.alerts])
        self.assertListEqual(
            [(3 * 100 + 1, 3 * 100 + 2)],
            [(alert.oldest.warning_millis, alert.oldest.critical_millis) for alert in config.alerts],  # type: ignore
        )
        self.assertListEqual(["z_onsite__100millisecondly"], [str(alert.label) for alert in config.alerts])
        self.assertListEqual([False], [alert.oldest_skip_holds for alert in config.alerts])
        self.assertTrue(config.enable_monitor_snapshots)
        self.assertFalse(config.dont_warn)
        self.assertFalse(config.dont_crit)

        args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--monitor-snapshots=" + plan({"oldest": {"warning": "1 millis", "oldest_skip_holds": True, "cycles": 1}}),
            ]
        )
        config = configuration.MonitorSnapshotsConfig(args, params)
        self.assertTrue(str(config))
        self.assertListEqual([None], [alert.latest for alert in config.alerts])
        self.assertListEqual(
            [(100 + 1, UNIX_TIME_INFINITY_SECS)],
            [(alert.oldest.warning_millis, alert.oldest.critical_millis) for alert in config.alerts],  # type: ignore
        )
        self.assertListEqual(["z_onsite__100millisecondly"], [str(alert.label) for alert in config.alerts])
        self.assertListEqual([True], [alert.oldest_skip_holds for alert in config.alerts])

        args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--monitor-snapshots=" + plan({"oldest": {"warning": "1 millis", "oldest_skip_holds": "true", "cycles": 1}}),
            ]
        )
        with self.assertRaises(SystemExit):
            configuration.MonitorSnapshotsConfig(args, params)

        args = bzfs.argument_parser().parse_args(
            ["src", "dst", "--monitor-snapshots=" + plan({"latest": {"warning": "2 millis"}})]
        )
        config = configuration.MonitorSnapshotsConfig(args, params)
        self.assertTrue(str(config))
        self.assertListEqual(
            [(100 + 2, UNIX_TIME_INFINITY_SECS)],
            [(alert.latest.warning_millis, alert.latest.critical_millis) for alert in config.alerts],  # type: ignore
        )
        self.assertListEqual(["z_onsite__100millisecondly"], [str(alert.label) for alert in config.alerts])

        args = bzfs.argument_parser().parse_args(
            ["src", "dst", "--monitor-snapshots=" + plan({"latest": {"critical": "2 millis"}})]
        )
        config = configuration.MonitorSnapshotsConfig(args, params)
        self.assertTrue(str(config))
        self.assertListEqual(
            [(UNIX_TIME_INFINITY_SECS, 100 + 2)],
            [(alert.latest.warning_millis, alert.latest.critical_millis) for alert in config.alerts],  # type: ignore
        )
        self.assertListEqual(["z_onsite__100millisecondly"], [str(alert.label) for alert in config.alerts])

        args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--monitor-snapshots-no-latest-check",
                "--monitor-snapshots-no-oldest-check",
                "--monitor-snapshots=" + plan({"latest": {"critical": "2 millis"}, "oldest": {"critical": "2 millis"}}),
            ]
        )
        config = configuration.MonitorSnapshotsConfig(args, params)
        self.assertTupleEqual((), config.alerts)
        self.assertFalse(config.enable_monitor_snapshots)

        args = bzfs.argument_parser().parse_args(["src", "dst", "--monitor-snapshots=" + plan({"latest": {}})])
        config = configuration.MonitorSnapshotsConfig(args, params)
        self.assertTupleEqual((), config.alerts)
        self.assertFalse(config.enable_monitor_snapshots)

        args = bzfs.argument_parser().parse_args(["src", "dst", "--monitor-snapshots=" + plan({})])
        config = configuration.MonitorSnapshotsConfig(args, params)
        self.assertTupleEqual((), config.alerts)
        self.assertFalse(config.enable_monitor_snapshots)

        args = bzfs.argument_parser().parse_args(["src", "dst", "--monitor-snapshots={}"])
        config = configuration.MonitorSnapshotsConfig(args, params)
        self.assertTupleEqual((), config.alerts)
        self.assertFalse(config.enable_monitor_snapshots)

        args = bzfs.argument_parser().parse_args(
            ["src", "dst", "--monitor-snapshots=" + plan({"latest": {"badalert": "2 millis"}})]
        )
        with self.assertRaises(SystemExit):
            configuration.MonitorSnapshotsConfig(args, params)

        args = bzfs.argument_parser().parse_args(
            ["src", "dst", "--monitor-snapshots=" + plan({"badlatest": {"warning": "2 millis"}})]
        )
        with self.assertRaises(SystemExit):
            configuration.MonitorSnapshotsConfig(args, params)

        args = bzfs.argument_parser().parse_args(
            ["src", "dst", "--monitor-snapshots=" + plan({"latest": {"warning": "2 millisxxxxx"}})]
        )
        with self.assertRaises(SystemExit):
            configuration.MonitorSnapshotsConfig(args, params)

        args = bzfs.argument_parser().parse_args(
            [
                "src",
                "dst",
                "--monitor-snapshots-dont-warn",
                "--monitor-snapshots-dont-crit",
                "--monitor-snapshots=" + plan({"latest": {"warning": "2 millis"}}),
            ]
        )
        config = configuration.MonitorSnapshotsConfig(args, params)
        self.assertTrue(config.dont_warn)
        self.assertTrue(config.dont_crit)

    def test_monitor_snapshots_rejects_invalid_cycles(self) -> None:
        """Check the diagnostic and exit status for invalid cycle counts in a CLI monitor plan."""
        for cycles in (1.75, "two", True, -1):
            with self.subTest(cycles=cycles):
                plan = {"prod": {"onsite": {"hourly": {"latest": {"warning": "1 millis", "cycles": cycles}}}}}
                args = self.argparser_parse_args(["src", "dst", f"--monitor-snapshots={plan}"])
                with self.assertRaisesRegex(SystemExit, "^--monitor-snapshots: 'cycles' must be a non-negative int") as ctx:
                    self.make_params(args=args)
                self.assertEqual(DIE_STATUS, ctx.exception.code)


#############################################################################
class TestAdditionalHelpers(AbstractTestCase):
    def make_r2r_params(
        self,
        *,
        mode: str,
        src_host: str = "",
        dst_host: str = "",
        src_port: int | None = None,
        dst_port: int | None = None,
        src_config_file: str | None = None,
        dst_config_file: str | None = None,
        skip_replication: bool = False,
        available_program_locations: tuple[str, ...] = ("src", "dst"),
    ) -> tuple[configuration.Params, MagicMock]:
        """Builds Params for r2r tests with explicit endpoint and program state."""
        cli_args = ["src", "dst", f"--r2r={mode}"]
        if src_host:
            cli_args += ["--ssh-src-host", src_host]
        if dst_host:
            cli_args += ["--ssh-dst-host", dst_host]
        if src_port is not None:
            cli_args += ["--ssh-src-port", str(src_port)]
        if dst_port is not None:
            cli_args += ["--ssh-dst-port", str(dst_port)]
        if src_config_file is not None:
            cli_args += ["--ssh-src-config-file", src_config_file]
        if dst_config_file is not None:
            cli_args += ["--ssh-dst-config-file", dst_config_file]
        if skip_replication:
            cli_args.append("--skip-replication")

        args = self.argparser_parse_args(cli_args)
        log = MagicMock(spec=logging.Logger)
        log.isEnabledFor.side_effect = lambda level: level >= logging.INFO
        params = self.make_params(args=args, log=log)
        params.src.ssh_user_host = src_host
        params.dst.ssh_user_host = dst_host
        params.src.is_nonlocal = bool(src_host)
        params.dst.is_nonlocal = bool(dst_host)
        params.available_programs = {location: {"sh": "sh", "ssh": "ssh"} for location in available_program_locations}
        return params, log

    def test_params_verbose_zfs_and_bwlimit(self) -> None:
        args = self.argparser_parse_args(["src", "dst", "-v", "-v", "--bwlimit", "20m"])
        params = self.make_params(args=args)
        self.assertIn("-v", params.zfs_send_program_opts)
        self.assertIn("-v", params.zfs_recv_program_opts)
        self.assertIn("--rate-limit=20m", params.pv_program_opts)

    def test_program_name_injections(self) -> None:
        args = self.argparser_parse_args(["src", "dst"])
        p1 = self.make_params(args=args, inject_params={"inject_unavailable_ssh": True})
        self.assertEqual("ssh-xxx", p1._program_name("ssh"))
        p2 = self.make_params(args=args, inject_params={"inject_failing_ssh": True})
        self.assertEqual("false", p2._program_name("ssh"))

    def test_unset_matching_env_vars(self) -> None:
        with patch.dict(os.environ, {"FOO_BAR": "x"}):
            args = self.argparser_parse_args(["src", "dst", "--exclude-envvar-regex", "FOO.*"])
            # Reset latch to force a fresh pass over os.environ for this test
            configuration._UNSET_ENV_VARS_LATCH.value = True
            params = self.make_params(args=args)
            params._unset_matching_env_vars(args)
            self.assertNotIn("FOO_BAR", os.environ)

    def test_local_ssh_command_variants(self) -> None:
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg = os.path.join(tmpdir, "bzfs_ssh_config")
            Path(cfg).touch()
            args = self.argparser_parse_args(["src", "dst", "--ssh-src-config-file", cfg])
            args.ssh_src_port = 2222
            p = self.make_params(args=args)
            r = Remote("src", args, p)
            r.ssh_user_host = "user@host"
            r.ssh_user = "user"
            r.ssh_host = "host"
            cmd, socket_path = r.local_ssh_command(None)
            self.assertIsInstance(cmd, tuple)
            self.assertEqual(cmd[0], p.ssh_program)
            self.assertIn("-F", cmd)
            self.assertIn(cfg, cmd)
            self.assertIn("-p", cmd)
            self.assertIn("2222", cmd)
            self.assertIn("-S", cmd)
            self.assertEqual(("--", "user@host"), cmd[-2:])
            self.assertIsNotNone(socket_path)

            r.reuse_ssh_connection = False
            cmd, socket_path = r.local_ssh_command(None)
            self.assertNotIn("-S", cmd)
            self.assertIsNone(socket_path)

            args = self.argparser_parse_args(["src", "dst", "--ssh-program", "-"])
            p = self.make_params(args=args)
            r = Remote("src", args, p)
            r.ssh_user_host = "u@h"
            with self.assertRaises(SystemExit):
                r.local_ssh_command(None)  # Cannot talk to remote host because ssh CLI is disabled
            r.ssh_user_host = ""
            self.assertEqual(((), None), r.local_ssh_command(None))

    def test_params_zfs_recv_program_opt(self) -> None:
        args = self.argparser_parse_args(
            ["src", "dst", "--zfs-recv-program-opt=-o", "--zfs-recv-program-opt=org.test=value"]
        )
        params = self.make_params(args=args)
        self.assertIn("-o", params.zfs_recv_program_opts)
        self.assertIn("org.test=value", params.zfs_recv_program_opts)

    def test_copy_properties_config_repr(self) -> None:
        args = self.argparser_parse_args(["src", "dst"])
        params = self.make_params(args=args)
        config = configuration.CopyPropertiesConfig("zfs_recv_o", "-o", args, params)
        rep = repr(config)
        self.assertIn("sources", rep)
        self.assertIn("targets", rep)

    def test_pv_program_opts_disallows_dangerous_options(self) -> None:
        """Confirms that initialization fails if --pv-program-opts contains the forbidden -f or --log-file options."""
        # Test Case 1: The short-form option '-f' should be rejected.
        malicious_opts_short = "--bytes -f /etc/hosts"
        args_short = self.argparser_parse_args(["src", "dst", f"--pv-program-opts={malicious_opts_short}"])
        with self.assertRaises(SystemExit):
            self.make_params(args=args_short)

        # Test Case 2: The long-form option '--log-file' should be rejected.
        malicious_opts_long = "--progress --log-file /etc/shadow"
        args_long = self.argparser_parse_args(["src", "dst", f"--pv-program-opts={malicious_opts_long}"])
        with self.assertRaises(SystemExit):
            self.make_params(args=args_long)

        # Test Case 3: A valid set of options should instantiate successfully.
        valid_opts = "--bytes --progress --rate"
        args_valid = self.argparser_parse_args(["src", "dst", f"--pv-program-opts={valid_opts}"])

        # This should not raise an exception.
        params_valid = self.make_params(args=args_valid)
        self.assertIn("--rate", params_valid.pv_program_opts)

    def test_compression_program_opts_disallows_dangerous_options(self) -> None:
        malicious_opts_short = "-o /etc/hosts"
        args_short = self.argparser_parse_args(["src", "dst", f"--compression-program-opts={malicious_opts_short}"])
        with self.assertRaises(SystemExit):
            self.make_params(args=args_short)

        malicious_opts_long = "--output-file /etc/hosts"
        args_long = self.argparser_parse_args(["src", "dst", f"--compression-program-opts={malicious_opts_long}"])
        with self.assertRaises(SystemExit):
            self.make_params(args=args_long)

        valid_opts = "-9"
        args_valid = self.argparser_parse_args(["src", "dst", f"--compression-program-opts={valid_opts}"])
        params_valid = self.make_params(args=args_valid)
        self.assertIn("-9", params_valid.compression_program_opts)

    def test_pv_program_opts_rejects_operands_and_separate_values(self) -> None:
        """Rejects input operands and separate values through CLI parsing without executing pv or accessing input files."""
        for extra_opts in [
            "/var/tmp/other.zfs",
            "other.zfs",
            "output=x",
            "-",
            "--",
            "-- -other.zfs",
            "--interval 1",
            "-B 2M",
            "-F label",
        ]:
            with self.subTest(extra_opts=extra_opts):
                opts = f"--bytes --eta --fineta --average-rate {extra_opts}"
                args = self.argparser_parse_args(["src", "dst", f"--pv-program-opts={opts}"])
                with self.assertRaises(SystemExit) as cm:
                    self.make_params(args=args)
                self.assertEqual(DIE_STATUS, cm.exception.code)

    def test_pv_program_opts_preserves_defaults_and_attached_values(self) -> None:
        """Keeps defaults and attached values, including filename-like format text, without invoking the helper."""
        for extra_opts in [None, "--interval=1 --buffer-size=2M --format=/var/tmp/example.zfs", "-i1 -B2M -F/path"]:
            with self.subTest(extra_opts=extra_opts):
                argv = ["src", "dst"]
                if extra_opts is not None:
                    argv.append(f"--pv-program-opts=--bytes --eta --fineta --average-rate {extra_opts}")
                args = self.argparser_parse_args(argv)
                params = self.make_params(args=args)
                self.assertEqual(tuple(args.pv_program_opts.split()), params.pv_program_opts)

    def test_compression_program_opts_rejects_file_options(self) -> None:
        """Rejects file-list input, trace output, source removal and output flags after zstd's dictionary flag.

        CLI parsing keeps file operands inert while covering the distinct compressor-specific hazards.
        """
        for program, opts in [
            ("zstd", "--traceextra=unused-trace-file"),
            ("zstd", "--trace-extra=unused-trace-file"),
            ("zstd", "--trace-file-stat"),
            ("zstd", "--traceextra unused-trace-file"),
            ("zstd", "--trace-extra=ignored unused-trace-file"),
            ("zstd", "--trace-file-stat unused-trace-file"),  # Selects file tracing in older zstd versions.
            ("zstd", "--filelist unused-file-list"),
            ("zstd", "--filelist=unused-file-list"),
            ("zstd", "--filelistextra=unused-file-list"),
            ("zstd", "--filelistextra unused-file-list"),
            ("zstd", "-qDfo"),
            ("zstd", "-Do=unused-output"),
            ("zstd", "-qDfo unused-dictionary unused-output"),
            ("zstd", "-Do=unused-output unused-dictionary"),
            ("zstd", "--rm"),
            ("lz4", "--rm"),
            ("pzstd", "--rm"),
            ("zstd", "--rm unused-source-file"),
            ("lz4", "--rm unused-source-file"),
            ("pzstd", "--rm unused-source-file"),
        ]:
            with self.subTest(program=program, opts=opts):
                args = self.argparser_parse_args(
                    ["src", "dst", f"--compression-program={program}", f"--compression-program-opts={opts}"]
                )
                with self.assertRaises(SystemExit) as cm:
                    self.make_params(args=args)
                self.assertEqual(DIE_STATUS, cm.exception.code)

    def test_compression_program_opts_rejects_operands_and_separate_values(self) -> None:
        """Rejects input operands and separate values for each compressor through CLI parsing, without opening files or
        executing helpers, so validation cannot substitute a file for the replication stream."""
        for program in ["zstd", "lz4", "pzstd", "pigz", "gzip"]:
            for opts in [
                "/var/tmp/other.zfs",
                "other.zfs",
                "output=x",
                "-",
                "--",
                "-- ",
                "-- -other.zfs",
                "-1 other.zfs",
                "-1\tother.zfs",
                "-1\nother.zfs",
                "--threads 4",
                "-p 4",
                "-D dictionary",
                "-qD dictionary--trace",
            ]:
                with self.subTest(program=program, opts=opts):
                    if opts == "--" and sys.version_info < (3, 11):
                        self.skipTest("Python < 3.11 argparse turns '--option=--' into an empty list")
                    args = self.argparser_parse_args(
                        ["src", "dst", f"--compression-program={program}", f"--compression-program-opts={opts}"]
                    )
                    with self.assertRaises(SystemExit) as cm:
                        self.make_params(args=args)
                    self.assertEqual(DIE_STATUS, cm.exception.code)

    def test_compression_program_opts_preserves_defaults_and_empty_options(self) -> None:
        """Keeps default and explicitly empty tuning options for each compressor using CLI parsing only, since neither
        supplies a file operand or requires helper execution."""
        for program in ["zstd", "lz4", "pzstd", "pigz", "gzip"]:
            for opts in [None, "", " \t\n"]:
                with self.subTest(program=program, opts=opts):
                    argv = ["src", "dst", f"--compression-program={program}"]
                    if opts is not None:
                        argv.append(f"--compression-program-opts={opts}")
                    args = self.argparser_parse_args(argv)
                    params = self.make_params(args=args)
                    self.assertEqual(("-1",) if opts is None else (), params.compression_program_opts)

    def test_compression_program_opts_preserves_program_specific_options(self) -> None:
        """Preserves attached zstd dictionary values and FreeBSD gzip's recursive abbreviation through CLI parsing only,
        so option validation respects compressor-specific syntax without executing helpers."""
        for program, opts in [("zstd", "-qD=dictionary--trace"), ("gzip", "--r -1")]:
            with self.subTest(program=program, opts=opts):
                args = self.argparser_parse_args(
                    ["src", "dst", f"--compression-program={program}", f"--compression-program-opts={opts}"]
                )
                params = self.make_params(args=args)
                self.assertEqual(tuple(opts.split()), params.compression_program_opts)

    def test_program_opts_disallows_forbidden_options_with_option_arguments(self) -> None:
        """Rejects forbidden options with separate or attached option-arguments through the shared POSIX option validator."""
        cases = [
            ("pv", "-o/tmp/output"),
            ("pv", "-P/tmp/pid"),
            ("pv", "-Nname"),
            ("pv", "-o=x"),
            ("pv", "-o"),
            ("pv", "--output=x"),
            ("pv", "--output"),
            ("compression", "-o/tmp/output"),
            ("compression", "-o=x"),
            ("compression", "-o"),
            ("compression", "--output-file=x"),
            ("compression", "--output-file"),
            ("mbuffer", "-M50M -o/tmp/output"),
        ]
        mbuffer_forbidden_args = [
            ("-i", "/tmp/input"),
            ("-I", "12345"),
            ("-o", "/tmp/output"),
            ("-O", "localhost:12345"),
            ("-l", "/tmp/log"),
            ("-T", "/tmp/buffer"),
            ("-a", "1"),
            ("-A", "/bin/true"),
        ]
        mbuffer_opts = [f"{opt}{separator}{value}" for opt, value in mbuffer_forbidden_args for separator in (" ", "", "=")]
        cases += [("mbuffer", f"-q -m 16M {opt}") for opt in ["-L", "-t"] + mbuffer_opts]
        for program, opt in cases:
            with self.subTest(program=program, opt=opt):
                args = self.argparser_parse_args(["src", "dst", f"--{program}-program-opts={opt}"])
                with self.assertRaises(SystemExit) as cm:
                    self.make_params(args=args)
                self.assertEqual(DIE_STATUS, cm.exception.code)

    def test_program_opts_preserves_option_arguments_and_non_option_arguments(self) -> None:
        """Preserves safe options, option-arguments and non-option arguments to prevent false positives in POSIX validation."""
        for program, opts in [
            ("pv", ("--foo=--output=x", "-Foutput=o", "--format=output=o", "-L20M")),
            ("compression", ("-19", "-T2", "--format=zstd")),
            ("mbuffer", ()),
            ("mbuffer", ("-q", "-m", "128M")),
            ("mbuffer", ("-q", "-m128M", "-M50MiB")),
            ("mbuffer", ("-M", "50MiB")),
            ("mbuffer", ("-q", "-m128M", "-s2M", "-W300", "-r20M", "-R20M", "--tcpbuffer", "1M")),
        ]:
            with self.subTest(program=program, opts=opts):
                args = self.argparser_parse_args(["src", "dst", f"--{program}-program-opts={' '.join(opts)}"])
                params = self.make_params(args=args)
                self.assertEqual(opts, getattr(params, f"{program}_program_opts"))

    def test_program_opts_disallows_combined_short_posix_options(self) -> None:
        """Rejects forbidden options among combined short POSIX options through each caller's public CLI options."""
        for program, forbidden in [("compression", "o"), ("mbuffer", "iIoOlLtTaA"), ("pv", "ofSYXUdRPMNc")]:
            for option_char in forbidden:
                for suffix in ("", " /tmp/output", "/tmp/output", "=/tmp/output"):
                    opts = f"-q{option_char}{suffix}"
                    with self.subTest(program=program, opts=opts):
                        args = self.argparser_parse_args(["src", "dst", f"--{program}-program-opts={opts}"])
                        with self.assertRaises(SystemExit) as cm:
                            self.make_params(args=args)
                        self.assertEqual(DIE_STATUS, cm.exception.code)

    def test_compression_program_opts_disallows_options_after_numbers(self) -> None:
        """Rejects forbidden options in zstd's combined short options, including after compression levels and numeric
        option-arguments."""
        for opts in ["-19qo /tmp/output", "-qT2o/tmp/output", "-qSo/tmp/output"]:
            with self.subTest(opts=opts):
                args = self.argparser_parse_args(["src", "dst", f"--compression-program-opts={opts}"])
                with self.assertRaises(SystemExit) as cm:
                    self.make_params(args=args)
                self.assertEqual(DIE_STATUS, cm.exception.code)

    def test_program_opts_preserves_combined_short_posix_options_and_option_arguments(self) -> None:
        """Preserves combined short POSIX options and attached option-arguments containing forbidden option characters."""
        for program, opts in [
            ("pv", ("-ptebar", "-pFoutput=o", "-qL20M", "-B2M", "-s1T")),
            ("compression", ("-q19T2", "--format=zstd")),
            ("mbuffer", ("-q", "-v0", "-s2M", "-m128M", "-D1T")),
        ]:
            with self.subTest(program=program, opts=opts):
                args = self.argparser_parse_args(["src", "dst", f"--{program}-program-opts={' '.join(opts)}"])
                params = self.make_params(args=args)
                self.assertEqual(opts, getattr(params, f"{program}_program_opts"))

    def test_compression_program_opts_preserves_attached_option_arguments(self) -> None:
        """Respects attached option-arguments through CLI parsing so values remain intact without invoking compressors."""
        for program, opts in [
            ("zstd", "-qD=--filelist"),
            ("zstd", "--threads=4"),
            ("zstd", "-T4"),
            ("lz4", "-qDdictionary"),
            ("pzstd", "-p4"),
            ("gzip", "-qS.foo"),
            ("gzip", "-qb15"),
            ("pigz", "-qAfoo"),
            ("pigz", "-p4"),
        ]:
            with self.subTest(program=program, opts=opts):
                args = self.argparser_parse_args(
                    ["src", "dst", f"--compression-program={program}", f"--compression-program-opts={opts}"]
                )
                params = self.make_params(args=args)
                self.assertEqual((opts,), params.compression_program_opts)

    def test_validate_posix_opts_reports_forbidden_options(self) -> None:
        """Reports normalized options once per command-line argument, checking subsequent arguments after an attached
        option-argument."""
        args = ["-qof/path", "-pvS", "--trace=/tmp/trace", "--foo=--output=x", "output=o", "-qFoutput=o", "-qL20M", "-qo"]
        args += ["--", "-", ""]
        self.assertEqual(
            ["-o", "-S", "--trace", "-o"],
            list(configuration._validate_posix_opts({"-o", "-S", "-M", "--trace"}, iter(args), short_opts_with_args="FLo")),
        )

    def test_program_opts_disallows_abbreviated_long_options(self) -> None:
        """Rejects forbidden GNU-style long-option abbreviations, including ambiguous prefixes, for pv and gzip."""
        cases = [
            ("pv", "--out"),
            ("pv", "--out /tmp/output"),
            ("pv", "--out=/tmp/output"),
            ("pv", "--pidf=/tmp/pid"),
            ("pv", "--sto"),
            ("pv", "--s"),
            ("compression", "--out"),
            ("compression", "--out /tmp/output"),
            ("compression", "--out=/tmp/output"),
        ]
        for program, opts in cases:
            with self.subTest(program=program, opts=opts):
                args = self.argparser_parse_args(
                    ["src", "dst", "--compression-program=gzip", f"--{program}-program-opts={opts}"]
                )
                with self.assertRaises(SystemExit) as cm:
                    self.make_params(args=args)
                self.assertEqual(DIE_STATUS, cm.exception.code)

    def test_compression_program_opts_preserves_exact_long_option_matching(self) -> None:
        """Keeps exact long-option matching for compressors whose parsers do not support GNU-style abbreviations."""
        for program in ["zstd", "lz4", "pzstd", "pigz"]:
            with self.subTest(program=program):
                args = self.argparser_parse_args(
                    ["src", "dst", f"--compression-program={program}", "--compression-program-opts=--out"]
                )
                params = self.make_params(args=args)
                self.assertEqual(("--out",), params.compression_program_opts)

    def test_validate_posix_opts_abbreviated_long_options(self) -> None:
        """Checks opt-in conservative prefix matching, preserving unrelated arguments and excluding bare -- from matching."""
        forbidden = {"-o", "--output", "--stop-at-size", "--store-and-forward"}
        args = ["--out", "/tmp/output", "--out=/tmp/output", "--o", "--sto", "--output", "-qo/tmp/output"]
        args += ["--output-extra", "--format=--out", "output", "--", "--=value", "-", ""]
        self.assertEqual(["--output", "-o"], list(configuration._validate_posix_opts(forbidden, iter(args))))
        self.assertEqual(
            ["--out", "--out", "--o", "--sto", "--output", "-o"],
            list(configuration._validate_posix_opts(forbidden, iter(args), allow_abbreviations=True)),
        )

    def test_logparams_handles_setup_cleanup_race(self) -> None:
        """Simulates a race where another bzfs instance deletes a sibling '.current/<run-id>/' directory while this process
        is still assembling its symlink set.

        That can surface as FileNotFoundError during the temporary 'current' symlink setup. The expected behavior is robust
        tolerance: no crash, proceed without updating the convenience 'current' pointer, and still produce a usable log file.
        """
        with tempfile.TemporaryDirectory() as tmpdir:
            log_parent_dir = os.path.join(tmpdir, "bzfs-logs")
            os.makedirs(log_parent_dir, exist_ok=True)

            def raise_and_remove_dir(src: str, dst_dir: str, dst: str) -> None:  # matches _create_symlink signature
                # Simulate a race: directory was removed between creation and symlink placement
                shutil.rmtree(dst_dir, ignore_errors=True)
                raise FileNotFoundError("simulated race: directory removed")

            args = self.argparser_parse_args(["src", "dst", "--log-dir", log_parent_dir])
            with patch("bzfs_main.configuration._create_symlink", side_effect=raise_and_remove_dir):
                lp = configuration.LogParams(args)  # must not raise

            # The specific 'current' symlink may or may not exist; key expectation is no crash and log file created
            self.assertTrue(os.path.isfile(lp.log_file))

    def test_resolve_r2r_mode_returns_off_when_replication_is_skipped(self) -> None:
        """Skip-replication overrides any requested r2r mode without warning."""
        params, log = self.make_r2r_params(mode="pull", src_host="src-host", dst_host="dst-host", skip_replication=True)
        self.assertEqual("off", resolve_r2r_mode(params))
        log.warning.assert_not_called()

    def test_resolve_r2r_mode_returns_off_when_requested_mode_is_off(self) -> None:
        """Explicit off short-circuits all remote-to-remote checks."""
        params, log = self.make_r2r_params(mode="off", src_host="src-host", dst_host="dst-host")
        self.assertEqual("off", resolve_r2r_mode(params))
        log.warning.assert_not_called()

    def test_resolve_r2r_mode_returns_off_for_local_replication(self) -> None:
        """Local-to-local replication never needs r2r transport."""
        params, log = self.make_r2r_params(mode="pull")
        self.assertEqual("off", resolve_r2r_mode(params))
        log.warning.assert_not_called()

    def test_resolve_r2r_mode_warns_when_remote_sh_is_unavailable(self) -> None:
        """Falls back when the remote shell required by the chosen r2r direction is missing."""
        for mode, required_location, expected_host, available_locations in [
            ("pull", "dst", "dst-host", ("src",)),
            ("push", "src", "src-host", ("dst",)),
        ]:
            with self.subTest(mode=mode):
                params, log = self.make_r2r_params(
                    mode=mode,
                    src_host="src-host",
                    dst_host="dst-host",
                    available_program_locations=available_locations,
                )

                self.assertEqual("off", resolve_r2r_mode(params))
                log.warning.assert_called_once_with(
                    f"--r2r={mode} requires sh on {required_location} host: {expected_host} "
                    "for remote-to-remote replication; falling back to --r2r=off."
                )

    def test_resolve_r2r_mode_warns_when_remote_ssh_is_unavailable(self) -> None:
        """Falls back when the nested ssh client required by the chosen r2r direction is missing."""
        for mode, required_location, expected_host in [
            ("pull", "dst", "dst-host"),
            ("push", "src", "src-host"),
        ]:
            with self.subTest(mode=mode):
                params, log = self.make_r2r_params(mode=mode, src_host="src-host", dst_host="dst-host")
                params.available_programs[required_location].pop("ssh", None)

                self.assertEqual("off", resolve_r2r_mode(params))
                log.warning.assert_called_once_with(
                    f"--r2r={mode} requires ssh on {required_location} host: {expected_host} "
                    "for remote-to-remote replication; falling back to --r2r=off."
                )

    def test_resolve_r2r_mode_keeps_requested_mode_for_same_remote(self) -> None:
        """Returns the requested mode when both endpoints resolve to the same remote."""
        for mode in ["push", "pull"]:
            with self.subTest(mode=mode):
                params, log = self.make_r2r_params(
                    mode=mode,
                    src_host="user@example",
                    dst_host="user@example",
                    src_port=2222,
                    dst_port=2222,
                )

                self.assertEqual(mode, resolve_r2r_mode(params))
                log.warning.assert_not_called()

    def test_resolve_r2r_mode_keeps_requested_mode_for_supported_remote_to_remote(self) -> None:
        """Keeps the requested mode when remote-to-remote prerequisites are satisfied."""
        for mode in ["push", "pull"]:
            with self.subTest(mode=mode):
                params, log = self.make_r2r_params(mode=mode, src_host="src-host", dst_host="dst-host")

                self.assertEqual(mode, resolve_r2r_mode(params))
                log.warning.assert_not_called()

    def test_resolve_r2r_mode_returns_off_when_one_endpoint_is_local(self) -> None:
        """Ignores r2r silently when either endpoint is local, regardless of remote shell availability."""
        scenarios = [
            ("pull", "", "dst-host", ("src",)),
            ("push", "src-host", "", ("dst",)),
        ]
        for mode, src_host, dst_host, available_locations in scenarios:
            with self.subTest(mode=mode):
                params, log = self.make_r2r_params(
                    mode=mode,
                    src_host=src_host,
                    dst_host=dst_host,
                    available_program_locations=available_locations,
                )
                self.assertEqual("off", resolve_r2r_mode(params))
                log.warning.assert_not_called()

    def test_resolve_r2r_mode_rejects_remote_to_remote_config_file_combos(self) -> None:
        """Disables r2r when the chosen direction requires an unsupported ssh config file."""
        with tempfile.TemporaryDirectory() as tmpdir:
            src_cfg = os.path.join(tmpdir, "bzfs_ssh_config_src")
            dst_cfg = os.path.join(tmpdir, "bzfs_ssh_config_dst")
            Path(src_cfg).touch()
            Path(dst_cfg).touch()

            scenarios = [
                (
                    "pull",
                    src_cfg,
                    None,
                    "--r2r=pull cannot use --ssh-src-config-file for remote-to-remote ssh; cowardly falling back to --r2r=off.",
                ),
                (
                    "push",
                    None,
                    dst_cfg,
                    "--r2r=push cannot use --ssh-dst-config-file for remote-to-remote ssh; cowardly falling back to --r2r=off.",
                ),
            ]
            for mode, src_config_file, dst_config_file, expected_warning in scenarios:
                with self.subTest(mode=mode):
                    params, log = self.make_r2r_params(
                        mode=mode,
                        src_host="src-host",
                        dst_host="dst-host",
                        src_config_file=src_config_file,
                        dst_config_file=dst_config_file,
                    )

                    self.assertEqual("off", resolve_r2r_mode(params))
                    log.warning.assert_called_once_with(expected_warning)

    def test_is_same_remote_returns_true_for_local_endpoints(self) -> None:
        """Treats two local endpoints as the same remote."""
        params, _ = self.make_r2r_params(mode="pull")
        self.assertTrue(is_same_remote(params.src, params.dst))

    def test_is_same_remote_returns_true_when_remote_identity_matches(self) -> None:
        """Matches identical user@host, port and ssh config tuples."""
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg = os.path.join(tmpdir, "bzfs_ssh_config")
            Path(cfg).touch()
            params, _ = self.make_r2r_params(
                mode="pull",
                src_host="user@example",
                dst_host="user@example",
                src_port=2222,
                dst_port=2222,
                src_config_file=cfg,
                dst_config_file=cfg,
            )

        self.assertTrue(is_same_remote(params.src, params.dst))

    def test_is_same_remote_returns_false_when_remote_identity_differs(self) -> None:
        """Distinguishes endpoints when host, port or ssh config file differ."""
        with tempfile.TemporaryDirectory() as tmpdir:
            cfg_a = os.path.join(tmpdir, "bzfs_ssh_config_a")
            cfg_b = os.path.join(tmpdir, "bzfs_ssh_config_b")
            Path(cfg_a).touch()
            Path(cfg_b).touch()
            scenarios = [
                ("host", self.make_r2r_params(mode="pull", src_host="user@src", dst_host="user@dst")[0]),
                (
                    "port",
                    self.make_r2r_params(
                        mode="pull",
                        src_host="user@example",
                        dst_host="user@example",
                        src_port=22,
                        dst_port=2222,
                    )[0],
                ),
                (
                    "config",
                    self.make_r2r_params(
                        mode="pull",
                        src_host="user@example",
                        dst_host="user@example",
                        src_config_file=cfg_a,
                        dst_config_file=cfg_b,
                    )[0],
                ),
            ]

            for name, params in scenarios:
                with self.subTest(field=name):
                    self.assertFalse(is_same_remote(params.src, params.dst))
