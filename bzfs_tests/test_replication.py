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
"""Unit tests for replication.py utilities without requiring the zfs CLI."""

from __future__ import (
    annotations,
)
import json
import platform
import shlex
import subprocess
import threading
import unittest
from collections import (
    defaultdict,
)
from collections.abc import (
    Callable,
)
from typing import (
    TYPE_CHECKING,
    Final,
)
from unittest.mock import (
    MagicMock,
    call,
    patch,
)

from bzfs_main.argparse_actions import (
    SnapshotFilter,
)
from bzfs_main.bzfs import (
    Job,
)
from bzfs_main.detect import (
    POOL_GUID,
)
from bzfs_main.filter import (
    SNAPSHOT_REGEX_FILTER_NAME,
)
from bzfs_main.replication import (
    INJECT_DST_PIPE_FAIL_KBYTES,
    _add_recv_property_options,
    _check_zfs_dataset_busy,
    _clear_resumable_recv_state_if_necessary,
    _compress_cmd,
    _Continuity,
    _create_zfs_filesystem,
    _decode_resume_token,
    _decompress_cmd,
    _delete_snapshot_cmd,
    _estimate_send_size,
    _estimate_send_sizes_in_parallel,
    _format_size,
    _incremental_send_steps_wrapper,
    _is_zfs_dataset_busy,
    _mbuffer_cmd,
    _prepare_zfs_send_receive,
    _pv_cmd,
    _recv_resume_token,
    _run_zfs_send_receive,
    _sanitize_recv_opts_for_dataset_type,
    _zfs_get,
    _zfs_set,
    delete_datasets,
    replicate_dataset,
)
from bzfs_main.util.retry import (
    Retry,
    RetryableError,
    RetryPolicy,
)
from bzfs_main.util.utils import (
    DIE_STATUS,
    LOG_DEBUG,
    POSIX_END_OF_OPTIONS,
    SynchronizedBool,
    compile_regexes,
    sha256_urlsafe_base64,
)
from bzfs_tests.abstract_testcase import (
    AbstractTestCase,
)

if TYPE_CHECKING:  # pragma: no cover - for type hints only
    from bzfs_main.configuration import (
        Params,
        Remote,
    )


###############################################################################
def suite() -> unittest.TestSuite:
    test_cases = [
        TestQuoting,
        TestResumeErrorParsing,
        TestReplication,
    ]
    return unittest.TestSuite(unittest.TestLoader().loadTestsFromTestCase(test_case) for test_case in test_cases)


###############################################################################
def _make_params(**kwargs: object) -> MagicMock:
    """Creates a Params mock with split_args helper."""
    params = MagicMock()
    params.split_args.side_effect = lambda *parts, **_kwargs: shlex.split(" ".join(str(p) for p in parts if p))
    params.bwlimit = ""
    for key, value in kwargs.items():
        setattr(params, key, value)
    return params


def _make_job(**params_kwargs: object) -> MagicMock:
    """Returns a Job mock with its Params configured for testing."""
    job = MagicMock()
    job.params = _make_params(**params_kwargs)
    job.max_workers = {"src": 1, "dst": 1, "local": 1}
    job.termination_event = threading.Event()
    return job


def _prepare_job(
    src_host: str = "",
    dst_host: str = "",
    is_program_available: Callable[[str, str], bool] | None = None,
) -> MagicMock:
    """Creates a Job mock with hosts and program availability for pipeline tests."""
    if is_program_available is None:

        def is_program_available(_p: str, _l: str) -> bool:
            return True

    job = _make_job(
        src=MagicMock(ssh_user_host=src_host, ssh_port=None, ssh_config_file=None, is_nonlocal=bool(src_host)),
        dst=MagicMock(ssh_user_host=dst_host, ssh_port=None, ssh_config_file=None, is_nonlocal=bool(dst_host)),
        shell_program="sh",
        r2r_mode="off",
        r2r_mode_requested="off",
        min_pipe_transfer_size=0,
        no_estimate_send_size=False,
        is_program_available=MagicMock(side_effect=is_program_available),
    )
    job.src_properties = {"pool/ds": MagicMock(recordsize=1)}
    inject_params: dict[str, bool | int] = {}
    job.inject_params = inject_params
    return job


def _prepare_r2r_job(
    mode: str,
    min_pipe_transfer_size: int,
    zstd_available: bool,
    use_ssh_options: bool,
) -> MagicMock:
    """Creates a Job mock for remote-to-remote pipeline assembly tests."""

    def is_program_available(program: str, _loc: str) -> bool:
        if program == "zstd":
            return zstd_available
        return program in {"sh", "pv", "mbuffer"}

    src = MagicMock(
        ssh_user_host="src-host",
        ssh_port=2222 if use_ssh_options else None,
        ssh_config_file="src_bzfs_ssh_config" if use_ssh_options else None,
        ssh_extra_opts=(),
        ssh_cipher="aes128-ctr" if use_ssh_options else None,
        is_nonlocal=True,
    )
    dst = MagicMock(
        ssh_user_host="dst-host",
        ssh_port=3333 if use_ssh_options else None,
        ssh_config_file="dst_bzfs_ssh_config" if use_ssh_options else None,
        ssh_extra_opts=(),
        ssh_cipher="aes256-ctr" if use_ssh_options else None,
        is_nonlocal=True,
    )
    job = _make_job(
        src=src,
        dst=dst,
        shell_program="sh",
        ssh_program="ssh",
        r2r_mode=mode,
        r2r_mode_requested=mode,
        min_pipe_transfer_size=min_pipe_transfer_size,
        no_estimate_send_size=False,
        compression_program="zstd",
        compression_program_opts=("-3",),
        mbuffer_program="mbuffer",
        mbuffer_program_opts=("-q",),
        pv_program="pv",
        pv_program_opts=(),
        log_params=MagicMock(pv_log_file="/tmp/test.pv", quiet=True),
        is_program_available=MagicMock(side_effect=is_program_available),
    )
    job.src_properties = {"pool/ds": MagicMock(recordsize=1)}
    inject_params: dict[str, bool | int] = {}
    job.inject_params = inject_params
    return job


def _prepare_pipeline(
    job: Job,
    *,
    send_cmd: list[str] | None = None,
    recv_cmd: list[str] | None = None,
    src_ssh_cmd: tuple[str, ...] = (),
    dst_ssh_cmd: tuple[str, ...] = (),
) -> str:
    """Builds a test pipeline while keeping outer SSH commands optional."""
    return _prepare_zfs_send_receive(
        job,
        "pool/ds",
        ["zfs", "send"] if send_cmd is None else send_cmd,
        ["zfs", "recv"] if recv_cmd is None else recv_cmd,
        1,
        "1B",
        src_ssh_cmd,
        dst_ssh_cmd,
    )


###############################################################################
class TestQuoting(AbstractTestCase):
    """Covers command builders and safety helpers in replication."""

    def test_prepare_zfs_send_never_passes_trailing_backslash_to_dquote(self) -> None:
        """Purpose: For security, verify `_prepare_zfs_send_receive` never passes a string ending with a bare backslash to
        `dquote`.

        Assumptions: Pipelines are built via shlex.join and shlex.quote. Program opts and the pv log path may include
        backslashes.

        Design Rationale: Patch stage builders to deterministic minimal commands and patch `_dquote` to capture inputs;
        use a nested helper (with `+=`) instead of a lambda for mypy-friendly mutation and clarity.
        """
        # both legs remote so _dquote is exercised for src and dst
        job = _prepare_job(src_host="src", dst_host="dst", is_program_available=lambda program, _loc: program != "zstd")
        # make sure options end with a backslash
        job.params.pv_program = "pv"
        job.params.pv_program_opts = ("Y\\",)
        job.params.mbuffer_program = "mbuffer"
        job.params.mbuffer_program_opts = ("X\\",)
        job.params.compression_program = "zstd"
        job.params.compression_program_opts = ("Z\\",)
        job.params.log_params = MagicMock(pv_log_file="/tmp/pv.log\\")  # pv log path ending in backslash

        seen: list[str] = []
        with (
            patch(  # force mbuffer to be present on all legs and include our trailing-backslash opt
                "bzfs_main.replication._mbuffer_cmd",
                side_effect=lambda p, loc, _rec: shlex.join((p.mbuffer_program, "-s", "1") + p.mbuffer_program_opts),
            ),
            patch(  # force pv to be present and include our backslashy opts + backslashy log path
                "bzfs_main.replication._pv_cmd",
                side_effect=lambda j, _sz, _human, disable_progress_bar=False: (
                    f"LC_ALL=C {shlex.join((j.params.pv_program,) + j.params.pv_program_opts)} 2>> {shlex.quote(j.params.log_params.pv_log_file)}"
                ),
            ),
            patch(  # keep squote a no-op so we see the raw strings
                "bzfs_main.replication.squote", side_effect=lambda _r, s: s
            ),
            patch(  # capture the exact strings sent to dquote
                "bzfs_main.replication.dquote", side_effect=lambda s: (seen.__iadd__([s]), s)[1]
            ),
        ):
            _prepare_pipeline(job)

        self.assertTrue(seen)  # we should have seen src and dst
        self.assertTrue(all(not s.endswith("\\") for s in seen), f"_dquote saw trailing backslash: {seen!r}")

    def test_prepare_r2r_pipeline_preserves_awkward_args_across_shell_layers(self) -> None:
        """Verifies shell parsing preserves awkward argv without asserting exact quote syntax.

        Assumptions: Remote-to-remote mode wraps the pipeline in multiple `sh -c` layers and may nest a remote `ssh`.

        Design Rationale: Parse each shell layer with `shlex.split` and assert the original awkward arguments survive,
        which checks quoting behavior without brittle string comparisons.
        """
        send_arg, recv_arg, level2 = self._prepare_r2r_quoted_pipeline(same_remote=False)
        level3: list[str] = shlex.split(level2[2])
        self.assertEqual(["sh", "-c"], level3[:2])
        self.assertIn("ssh", level3)
        self.assertIn("dst-host", level3)

        send_tokens: list[str] = shlex.split(level3[2])
        self.assertEqual(["zfs", "send", send_arg], send_tokens[:3])

        remote_tokens: list[str] = shlex.split(level3[-1])
        self.assertEqual(["sh", "-c"], remote_tokens[:2])

        recv_tokens: list[str] = shlex.split(remote_tokens[2])
        self.assertEqual(["zfs", "recv", recv_arg], recv_tokens[-3:])

    def test_prepare_r2r_same_remote_pipeline_preserves_awkward_args_across_shell_layers(self) -> None:
        """Verifies same-remote shell parsing preserves awkward argv without nested ssh."""
        send_arg, recv_arg, level2 = self._prepare_r2r_quoted_pipeline(same_remote=True)
        self.assertNotIn("ssh", level2[2])

        pipeline_tokens: list[str] = shlex.split(level2[2])
        self.assertEqual(["zfs", "send", send_arg], pipeline_tokens[:3])
        self.assertEqual("|", pipeline_tokens[3])
        self.assertEqual(["zfs", "recv", recv_arg], pipeline_tokens[4:7])
        self.assertNotIn("ssh", pipeline_tokens)

    def _prepare_r2r_quoted_pipeline(self, same_remote: bool) -> tuple[str, str, list[str]]:
        """Builds one quoted r2r pipeline and returns preserved args plus outer shell tokens."""
        send_arg = "send 'quote \\ slash"
        recv_arg = "recv 'quote \\ slash"
        job = _prepare_r2r_job(mode="push", min_pipe_transfer_size=0, zstd_available=True, use_ssh_options=True)

        with patch("bzfs_main.replication.is_same_remote", return_value=same_remote):
            src_pipe = _prepare_pipeline(
                job,
                send_cmd=["zfs", "send", send_arg],
                recv_cmd=["zfs", "recv", recv_arg],
            )

        level1: list[str] = shlex.split(src_pipe)
        self.assertEqual(1, len(level1))

        level2: list[str] = shlex.split(level1[0])
        self.assertEqual(["sh", "-c"], level2[:2])
        return send_arg, recv_arg, level2

    def test_prepare_r2r_same_remote_preserves_literal_dollar_and_backticks(self) -> None:
        """Verifies same-remote r2r preserves literal metacharacters as argv and stdin data."""
        payload = "$(uname)-`id`"
        send_py = "import sys; sys.stdout.write(sys.argv[1])"
        recv_py = 'import sys, json; print(json.dumps({"argv": sys.argv[1:], "stdin": sys.stdin.read()}))'
        job = _prepare_r2r_job(mode="push", min_pipe_transfer_size=1024**2, zstd_available=False, use_ssh_options=False)

        with patch("bzfs_main.replication.is_same_remote", return_value=True):
            src_pipe = _prepare_pipeline(
                job,
                send_cmd=["python3", "-c", send_py, payload],
                recv_cmd=["python3", "-c", recv_py, payload],
            )

        remote_cmd = shlex.split(src_pipe)[0]
        proc = subprocess.run(["sh", "-c", remote_cmd], stdin=subprocess.DEVNULL, capture_output=True, text=True, check=True)
        result = json.loads(proc.stdout.strip())
        self.assertEqual([payload], result["argv"])
        self.assertEqual(payload, result["stdin"])


###############################################################################
class TestResumeErrorParsing(AbstractTestCase):
    """Covers parsing of multi-line stderr for resumable receive recovery."""

    def test_clear_resumable_on_incremental_source_missing_with_prefix(self) -> None:
        """Ensures multi-line stderr still triggers clearing of resumable recv state.

        In the future, some platforms may prepend extra lines before the actual error. The parser must not rely on the
        message being on the first line and should match anywhere in stderr.
        """
        job = _make_job(
            zfs_program="zfs",
            dry_run=False,
            dst=MagicMock(sudo="sudo"),
            log=MagicMock(),
        )
        stderr = (
            "random prefix line A\n"
            "random prefix line B\n"
            "cannot resume send: incremental source 0xa0b1c2d3 no longer exists\n"
            "random suffix line\n"
        )
        with patch.object(job, "try_ssh_command") as mock_try_ssh_command:
            cleared: bool = _clear_resumable_recv_state_if_necessary(job, "pool/ds", stderr)
        self.assertTrue(cleared)
        self.assertTrue(mock_try_ssh_command.called)


###############################################################################
class TestReplication(AbstractTestCase):
    """Covers command builders and safety helpers in replication."""

    def test_native_send_errors_with_successful_receive_are_retryable(self) -> None:
        """Verify that replication rejects native `zfs send` errors despite a zero `zfs receive` exit code.

        Mock the completed pipeline to exercise error handling without ZFS. Cover unterminated mbuffer progress before
        diagnostics, single-line and multiline send failures, optional warning prefixes for quoted errors, multiple
        diagnostics, CRLF, and an unterminated final line so reason capture stays independent of surrounding output.
        """
        mbuffer_status = "in @  0.0 kiB/s, out @  0.0 kiB/s, 20.0 MiB total, buffer 100% full"
        cases = [
            ("warning: cannot send 'pool/src@s2': ", "source key must be loaded", "\n"),
            ("warning: cannot send 'pool/src@s2': ", "permission denied", "\n"),
            (
                "warning: cannot send 'pool/src@s2': ",
                "Input/output error",
                "\nwarning: cannot send 'pool/src@s3': Invalid argument\n",
            ),
            ("cannot send 'pool/src@s2': ", "Invalid argument", "\r\n"),
            ("warning: cannot send 'pool/src@s2': ", "unsupported version or feature", ""),
            ("cannot send 'pool/src@s2': ", "dataset key must be loaded", "\n"),
            ("warning: cannot send 'pool/src@s2': ", "incremental source (@s1) does not exist", "\n"),
            (mbuffer_status + "warning: cannot send 'pool/src@s2': ", "permission denied", "\n"),
            (mbuffer_status + "cannot send 'pool/src@s2': ", "source key must be loaded", "\n"),
            ("foo\n" + mbuffer_status + "cannot send 'pool/src@s2': ", "source key must be loaded", "\nfoo\n"),
            ("WARNING: could not send pool/src@s3: ", "does not exist", "\n"),
            ("WARNING: could not send pool/src@s3:\n", "incremental source (pool/src@s1) does not exist", "\n"),
            ("WARNING: could not send pool/src@s3:\n", "incremental source (pool/src@s1) is not earlier than it", ""),
            (
                "WARNING: could not send pool/src child@daily: 12:00:\r\n",
                "incremental source (pool/src child@daily: 11:00) does not exist",
                "\r\n",
            ),
            ("WARNING: could not send pool/src child@daily: 12:00: ", "does not exist", ""),
            (mbuffer_status + "WARNING: could not send pool/src/child@s3: ", "does not exist", "\n"),
            (
                mbuffer_status + "WARNING: could not send pool/src@s3:\n",
                "incremental source (pool/src@s1) does not exist",
                "\nWARNING: could not send pool/src@s4: does not exist\n",
            ),
        ]
        pipeline = "zfs send -I pool/src@s1 pool/src@s3 | zfs receive pool/dst"
        for prefix, reason, suffix in cases:
            with self.subTest(prefix=prefix, reason=reason):
                job = _make_job(r2r_mode="off", shell_program_local="sh")
                job.timeout_nanos = None
                stderr = f"TIME        SENT   SNAPSHOT\n{prefix}{reason}{suffix}"
                job.subprocesses.subprocess_run.return_value = subprocess.CompletedProcess(
                    ["sh", "-c", pipeline], 0, stdout="", stderr=stderr
                )
                with (
                    patch("bzfs_main.replication._prepare_zfs_send_receive", return_value=pipeline),
                    self.assertRaises(RetryableError) as raised,
                ):
                    _run_zfs_send_receive(job, "pool/src", "pool/dst", [], [], 0, "0B", False)
                self.assertEqual("zfs send", raised.exception.display_msg)
                self.assertIsInstance(raised.exception.__cause__, RuntimeError)
                self.assertEqual(f"Cannot send pool/src: {reason}", str(raised.exception.__cause__))
                self.assertFalse(raised.exception.retry_immediately_once)
                job.subprocesses.subprocess_run.assert_called_once()

    def test_missing_snapshots_only_release_safe_descendants(self) -> None:
        """Checks recursive scheduling after a parent's source snapshots have been pruned.

        Command results model absent, consistent and interrupted destination parents. The real scheduler and snapshot
        filtering must preserve recovery by skipping descendants of inconsistent parents, while allowing an absent
        parent with the continue policy. Failed state queries must also prevent descendant processing. Each case uses
        isolated command results.
        """
        query_error = subprocess.CalledProcessError(255, ["ssh", "host"], stderr="Connection reset by peer")
        cases: list[tuple[str, bool, str | Exception | None, bool]] = [
            ("continue", True, "1\n", False),
            ("continue", False, None, True),
            ("continue", True, "0\n", True),
            ("dataset", True, "1\n", False),
            ("dataset", False, None, False),
            ("dataset", True, "0\n", True),
            ("continue", True, query_error, False),
            ("dataset", True, query_error, False),
        ]

        def list_snapshots(remote: Remote, _level: int, *, cmd: list[str], **_kwargs: object) -> str | None:
            if remote is p.src:
                listed_src_datasets.append(cmd[-1])
                return ""
            return "" if dst_exists else None

        for policy, dst_exists, state, expect_child in cases:
            with self.subTest(policy=policy, dst_exists=dst_exists, state=state):
                src_dataset, dst_dataset = "pool/src", "pool/dst"
                args = self.argparser_parse_args(
                    [
                        src_dataset,
                        dst_dataset,
                        "--recursive",
                        f"--skip-missing-snapshots={policy}",
                        "--skip-on-error=dataset",
                        "--retries=0",
                        "--no-use-bookmark",
                        "--create-bookmarks=none",
                    ]
                )
                job = Job()
                job.is_test_mode = True
                p = job.params = self.make_params(args)
                p.src.root_dataset, p.dst.root_dataset = src_dataset, dst_dataset
                listed_src_datasets: list[str] = []

                with (
                    patch.object(job, "try_ssh_command", side_effect=list_snapshots),
                    patch.object(
                        job,
                        "run_ssh_command",
                        return_value=state,
                        side_effect=state if isinstance(state, Exception) else None,
                    ) as query_state,
                ):
                    failed = job.replicate_datasets([src_dataset, src_dataset + "/child"], "test", max_workers=1)

                self.assertEqual(isinstance(state, Exception) or (policy == "continue" and state == "1\n"), failed)
                self.assertEqual([src_dataset] + ([src_dataset + "/child"] if expect_child else []), listed_src_datasets)
                if not dst_exists:
                    query_state.assert_not_called()

    def test_inconsistent_leaf_does_not_fail_recursive_replication(self) -> None:
        """Allows the continue policy to skip an inconsistent leaf with no selected snapshots.

        The scheduler's dataset list defines selected work; similarly named siblings are not descendants. Real snapshot
        filtering and scheduling must succeed when no descendant would be skipped, including a dataset whose children
        were excluded from this replication task.
        """
        src_dataset, dst_dataset = "pool/src", "pool/dst"
        leaf = src_dataset + "/leaf"
        for datasets in ([leaf], [leaf, leaf + "-sibling", leaf + "2"]):
            with self.subTest(datasets=datasets):
                args = self.argparser_parse_args(
                    [
                        src_dataset,
                        dst_dataset,
                        "--recursive",
                        "--skip-missing-snapshots=continue",
                        "--skip-on-error=fail",
                        "--retries=0",
                        "--no-use-bookmark",
                        "--create-bookmarks=none",
                    ]
                )
                job = Job()
                job.is_test_mode = True
                p = job.params = self.make_params(args)
                p.src.root_dataset, p.dst.root_dataset = src_dataset, dst_dataset
                with (
                    patch.object(job, "try_ssh_command", return_value="") as list_commands,
                    patch.object(job, "run_ssh_command", return_value="1\n"),
                ):
                    self.assertFalse(job.replicate_datasets(datasets, "test", max_workers=1))

                self.assertEqual(0, job.all_exceptions_count)
                listed_src_datasets = [c.kwargs["cmd"][-1] for c in list_commands.call_args_list if c.args[0] is p.src]
                self.assertEqual(datasets, listed_src_datasets)

    def test_inconsistent_parent_reports_blocked_descendants_as_failure(self) -> None:
        """Reports blocked child backups when the continue policy cannot safely recurse.

        An interrupted initial receive leaves an inconsistent parent after its source snapshot is pruned; the child
        still has a selected snapshot. Real scheduling and snapshot filtering must fail without visiting that child or
        claiming the parent is up to date. Healthy siblings proceed according to the error policy, even when a sibling
        sorts between the parent and its first descendant. Selected grandchildren also require safe ancestors.
        """
        src_dataset, dst_dataset = "pool/src", "pool/dst"
        src_parent, dst_parent = src_dataset + "/parent", dst_dataset + "/parent"
        src_sibling = src_parent + "-sibling"

        def list_snapshots(remote: Remote, _level: int, *, cmd: list[str], **_kwargs: object) -> str | None:
            dataset = cmd[-1]
            if remote.location == "src":
                return "" if dataset == src_parent else f"123\t{dataset}@s1\n"
            if dataset == dst_parent:
                return ""
            return f"123\t{dataset}@s1\n" if dataset == dst_parent + "-sibling" else None

        for skip_on_error, suffix in (
            ("fail", "/child"),
            ("tree", "/child"),
            ("dataset", "/child"),
            ("dataset", "/child/grandchild"),
        ):
            with self.subTest(skip_on_error=skip_on_error, suffix=suffix):
                args = self.argparser_parse_args(
                    [
                        src_dataset,
                        dst_dataset,
                        "--recursive",
                        "--skip-missing-snapshots=continue",
                        f"--skip-on-error={skip_on_error}",
                        "--retries=0",
                        "--no-use-bookmark",
                        "--create-bookmarks=none",
                    ]
                )
                job = Job()
                job.is_test_mode = True
                p = job.params = self.make_params(args)
                p.src.root_dataset, p.dst.root_dataset = src_dataset, dst_dataset
                datasets = [src_parent, src_sibling, src_parent + suffix]

                with (
                    patch.object(job, "try_ssh_command", side_effect=list_snapshots) as list_commands,
                    patch.object(job, "run_ssh_command", return_value="1\n"),
                    patch.object(p.log, "info") as log_info,
                ):
                    if skip_on_error == "fail":
                        with self.assertRaises(SystemExit) as ctx:
                            job.replicate_datasets(datasets, "test", max_workers=1)
                        self.assertEqual(DIE_STATUS, ctx.exception.code)
                        error_message = str(ctx.exception)
                    else:
                        self.assertTrue(job.replicate_datasets(datasets, "test", max_workers=1))
                        self.assertEqual(1, job.all_exceptions_count)
                        error_message = str(job.worst_exception)

                self.assertIn(dst_parent, error_message)
                self.assertIn("inconsistent", error_message)
                self.assertIn("descendant", error_message)
                expected_datasets = [src_parent] + ([] if skip_on_error == "fail" else [src_sibling])
                listed_src_datasets = [c.kwargs["cmd"][-1] for c in list_commands.call_args_list if c.args[0] is p.src]
                self.assertEqual(expected_datasets, listed_src_datasets)
                self.assertNotIn(call("1/3 Already-up-to-date: %s", dst_parent), log_info.call_args_list)

    def test_prepare_adds_outer_ssh_commands(self) -> None:
        """Verifies each transfer mode uses the expected outer SSH connection.

        Assumptions: SRC and DST uniquely mark the outer commands. Design Rationale: A small table isolates the new
        command-assembly responsibility from the existing pipeline-stage tests.
        """
        src_ssh_cmd = ("SRC", "'src option'")
        dst_ssh_cmd = ("DST", "'dst option'")
        for mode, expected_prefix in [
            ("off", "SRC 'src option' "),
            ("push", "SRC 'src option' "),
            ("pull", "DST 'dst option' "),
        ]:
            with self.subTest(mode=mode):
                job = _prepare_r2r_job(mode, 2, zstd_available=False, use_ssh_options=False)
                job.params.is_program_available.side_effect = lambda program, _loc: program == "sh"
                cmd = _prepare_pipeline(job, src_ssh_cmd=src_ssh_cmd, dst_ssh_cmd=dst_ssh_cmd)
                self.assertTrue(cmd.startswith(expected_prefix), cmd)
                self.assertEqual(mode == "off", " | DST 'dst option' " in cmd)

    def test_continuity_tmp_bookmark_uses_dst_pool_guid_and_dataset_name(self) -> None:
        """Verifies the destination identity combines its pool GUID with its full dataset name."""
        src_dataset = "srcpool/src"
        dst_dataset = "dstpool/backups/src"
        snapshot = f"{src_dataset}@snap"
        snapshot_guid = "15813919022682057"
        dst_pool_guid = "34534654564564"
        p = MagicMock()
        p.dst.location = "dst"
        p.dst.pool = "dstpool"
        p.zpool_features = {
            "dst": {
                "dstpool": {
                    POOL_GUID: dst_pool_guid,
                }
            }
        }

        continuity = _Continuity(
            p,
            src_dataset,
            dst_dataset,
            [f"{snapshot_guid}\t{snapshot}"],
            [],
        )
        tmp_bookmark, actual_guid = continuity._tmp_bookmark_name_and_guid(snapshot)
        prefix_and_snapshot, compact_snapshot_guid, compact_pool_guid, dst_dataset_hash = tmp_bookmark.rsplit(".", 3)

        self.assertEqual(f"{src_dataset}#.TMPBZFS.snap", prefix_and_snapshot)
        self.assertEqual(_Continuity._compact_guid(snapshot_guid), compact_snapshot_guid)
        self.assertEqual(_Continuity._compact_guid(dst_pool_guid), compact_pool_guid)
        self.assertEqual(sha256_urlsafe_base64(dst_dataset)[:11].replace("_", ":"), dst_dataset_hash)
        self.assertEqual(snapshot_guid, actual_guid)

    def test_continuity_requires_dst_pool_guid(self) -> None:
        """Verifies continuity creation fails when zpool detection supplied no destination pool GUID."""
        p = MagicMock()
        p.dst.location = "dst"
        p.dst.pool = "dstpool"
        p.zpool_features = {"dst": {"dstpool": dict[str, str]()}}

        with self.assertRaises(SystemExit) as context:
            _Continuity(p, "srcpool/src", "dstpool/backups/src", [], [])

        self.assertIn(
            "Cannot create bookmarks to guarantee continuity because the destination zpool GUID could not be detected",
            str(context.exception),
        )

    def test_compact_guid_is_reversible(self) -> None:
        """Verifies compact ZFS GUIDs are lossless and recover their decimal representation across the 64-bit range."""
        expected_compact_guids: dict[str, str] = {
            "0": "AAAAAAAAAAA",
            "1": "AAAAAAAAAAE",
            "2": "AAAAAAAAAAI",
            "992": "AAAAAAAAA-A",
            "1008": "AAAAAAAAA:A",
            "4294967295": "AAAAAP::::8",
            "34534654564564": "AAAfaLnRWNQ",
            "15813919022682057": "ADgurPHaj8k",
            "15832610720354249": "ADg:rPHaj8k",
            str(2**63): "gAAAAAAAAAA",
            str(2**64 - 1): "::::::::::8",
        }
        for decimal_guid, expected_compact_guid in expected_compact_guids.items():
            with self.subTest(decimal_guid=decimal_guid):
                compact_guid: str = _Continuity._compact_guid(decimal_guid)
                self.assertEqual(expected_compact_guid, compact_guid)
                self.assertEqual(11, len(compact_guid))
                self.assertEqual(decimal_guid, _Continuity._decimal_guid(compact_guid))

    def _assert_prepare_r2r_pipeline(
        self,
        mode: str,
        same_remote: bool,
        zstd_available: bool,
        min_pipe_transfer_size: int,
        use_ssh_options: bool,
    ) -> None:
        """Verifies pipeline components for one remote-to-remote replication variant."""
        job = _prepare_r2r_job(
            mode=mode,
            min_pipe_transfer_size=min_pipe_transfer_size,
            zstd_available=zstd_available,
            use_ssh_options=use_ssh_options,
        )
        expects_network_pipeline = not same_remote and min_pipe_transfer_size == 0
        expects_compression = expects_network_pipeline and zstd_available

        with (
            patch("bzfs_main.replication.is_same_remote", return_value=same_remote),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
            patch("bzfs_main.replication._pv_cmd") as pv_cmd,
        ):
            src_pipe = _prepare_pipeline(job)

        self.assertIn("sh -c", src_pipe)
        self.assertIn("zfs send", src_pipe)
        self.assertIn("zfs recv", src_pipe)
        self.assertEqual(0, src_pipe.count("pv"))
        pv_cmd.assert_not_called()

        self.assertEqual(2 if expects_network_pipeline else 0, src_pipe.count("mbuffer"))
        self.assertEqual(1 if expects_compression else 0, src_pipe.count("zstd -c"))
        self.assertEqual(1 if expects_compression else 0, src_pipe.count("zstd -dc"))

        if same_remote:
            self.assertNotIn("src-host", src_pipe)
            self.assertNotIn("dst-host", src_pipe)
            self.assertNotIn("src_bzfs_ssh_config", src_pipe)
            self.assertNotIn("dst_bzfs_ssh_config", src_pipe)
            self.assertNotIn("aes128-ctr", src_pipe)
            self.assertNotIn("aes256-ctr", src_pipe)
            self.assertNotIn("-p 2222", src_pipe)
            self.assertNotIn("-p 3333", src_pipe)
            self.assertLess(src_pipe.index("zfs send"), src_pipe.index("zfs recv"))
            return

        if mode == "push":
            self.assertNotIn("src-host", src_pipe)
            self.assertIn(" -- dst-host ", src_pipe)
            self.assertLess(src_pipe.index("zfs send"), src_pipe.index("dst-host"))
            self.assertLess(src_pipe.index("dst-host"), src_pipe.rindex("zfs recv"))
            if use_ssh_options:
                self.assertIn("dst_bzfs_ssh_config", src_pipe)
                self.assertIn("aes256-ctr", src_pipe)
                self.assertIn("-p 3333", src_pipe)
            else:
                self.assertNotIn("dst_bzfs_ssh_config", src_pipe)
                self.assertNotIn("aes256-ctr", src_pipe)
                self.assertNotIn("-p 3333", src_pipe)
        else:
            self.assertEqual("pull", mode)
            self.assertIn(" -- src-host ", src_pipe)
            self.assertNotIn("dst-host", src_pipe)
            self.assertLess(src_pipe.index("src-host"), src_pipe.index("zfs send"))
            self.assertLess(src_pipe.index("zfs send"), src_pipe.rindex("zfs recv"))
            if use_ssh_options:
                self.assertIn("src_bzfs_ssh_config", src_pipe)
                self.assertIn("aes128-ctr", src_pipe)
                self.assertIn("-p 2222", src_pipe)
            else:
                self.assertNotIn("src_bzfs_ssh_config", src_pipe)
                self.assertNotIn("aes128-ctr", src_pipe)
                self.assertNotIn("-p 2222", src_pipe)

    def test_format_size(self) -> None:
        self.assertEqual("0B".rjust(7), _format_size(0))
        self.assertEqual("1MiB".rjust(7), _format_size(1048576))

    def test_mbuffer_cmd_formats_command_even_if_unavailable(self) -> None:
        """Verifies mbuffer command formatting is independent of feature-selection policy."""
        p = _make_params(
            min_pipe_transfer_size=1,
            src=MagicMock(is_nonlocal=True),
            dst=MagicMock(is_nonlocal=False),
            is_program_available=MagicMock(return_value=False),
            mbuffer_program="mbuffer",
            mbuffer_program_opts=("-O", "localhost:0"),
            no_estimate_send_size=False,
        )
        watchdog = " -W300" if platform.system() == "FreeBSD" else ""
        self.assertEqual(f"mbuffer -s 2097152 -O localhost:0{watchdog}", _mbuffer_cmd(p, "src", 1024))

    def test_mbuffer_cmd_uses_bwlimit_for_send_and_receive(self) -> None:
        """Verifies mbuffer uses the correct bwlimit flag for src and dst legs."""
        cases = [
            ("src", True, False, "-R"),
            ("dst", False, True, "-r"),
            ("local", True, True, "-r"),
        ]
        watchdog = " -W300" if platform.system() == "FreeBSD" else ""
        for loc, src_is_nonlocal, dst_is_nonlocal, rate_flag in cases:
            with self.subTest(loc=loc):
                p = _make_params(
                    min_pipe_transfer_size=1,
                    src=MagicMock(is_nonlocal=src_is_nonlocal),
                    dst=MagicMock(is_nonlocal=dst_is_nonlocal),
                    is_program_available=MagicMock(return_value=True),
                    mbuffer_program="mbuffer",
                    mbuffer_program_opts=("-m", "8M"),
                    bwlimit="20m",
                    no_estimate_send_size=False,
                )
                self.assertEqual(f"mbuffer -s 2097152 -m 8M{watchdog} {rate_flag} 20M", _mbuffer_cmd(p, loc, 4096))

    def test_compress_cmd_formats_command_even_if_unavailable(self) -> None:
        """Verifies compression command formatting is independent of feature-selection policy."""
        p = _make_params(
            min_pipe_transfer_size=10,
            src=MagicMock(is_nonlocal=False),
            dst=MagicMock(is_nonlocal=False),
            is_program_available=MagicMock(return_value=False),
            compression_program="zstd",
            compression_program_opts=("-3",),
            no_estimate_send_size=False,
        )
        self.assertEqual("zstd -c -3", _compress_cmd(p))

    def test_compress_cmd_uses_zstd(self) -> None:
        p = _make_params(
            min_pipe_transfer_size=1,
            src=MagicMock(is_nonlocal=True),
            dst=MagicMock(is_nonlocal=False),
            is_program_available=MagicMock(return_value=True),
            compression_program="zstd",
            compression_program_opts=("-3",),
            no_estimate_send_size=False,
        )
        self.assertEqual("zstd -c -3", _compress_cmd(p))

    def test_decompress_cmd_formats_command_even_if_unavailable(self) -> None:
        """Verifies decompression formatting is independent of feature-selection policy."""
        p = _make_params(
            min_pipe_transfer_size=10,
            src=MagicMock(is_nonlocal=False),
            dst=MagicMock(is_nonlocal=False),
            is_program_available=MagicMock(return_value=False),
            compression_program="zstd",
            no_estimate_send_size=False,
        )
        self.assertEqual("zstd -dc", _decompress_cmd(p))

    def test_decompress_cmd_uses_zstd(self) -> None:
        p = _make_params(
            min_pipe_transfer_size=1,
            src=MagicMock(is_nonlocal=True),
            dst=MagicMock(is_nonlocal=False),
            is_program_available=MagicMock(return_value=True),
            compression_program="zstd",
            no_estimate_send_size=False,
        )
        self.assertEqual("zstd -dc", _decompress_cmd(p))

    def test_pv_cmd_builds_command(self) -> None:
        log_params = MagicMock(pv_log_file="/tmp/pv.log")
        p = _make_params(
            is_program_available=MagicMock(return_value=True),
            pv_program="pv",
            pv_program_opts=("-L1",),
            log_params=log_params,
            quiet=True,
            no_estimate_send_size=False,
        )
        job = MagicMock(
            params=p,
            is_first_replication_task=SynchronizedBool(True),
            isatty=False,
            progress_reporter=MagicMock(),
            progress_update_intervals=None,
        )
        result = _pv_cmd(job, 1048576, "1MB")
        self.assertEqual("LC_ALL=C pv -L1 --force --name=1MB --size=1048576 2>> /tmp/pv.log", result)

    def test_pv_cmd_formats_command_even_if_unavailable(self) -> None:
        """Verifies pv command formatting is independent of feature-selection policy."""
        p = _make_params(
            is_program_available=MagicMock(return_value=False),
            pv_program="pv",
            pv_program_opts=(),
            log_params=MagicMock(pv_log_file="/tmp/pv.log", quiet=True),
            no_estimate_send_size=False,
        )
        job = MagicMock(
            params=p,
            is_first_replication_task=SynchronizedBool(False),
            progress_update_intervals=None,
        )
        self.assertEqual("LC_ALL=C pv --force --name=1B --size=1 2>> /tmp/pv.log", _pv_cmd(job, 1, "1B"))

    def test_delete_snapshot_cmd(self) -> None:
        p = _make_params(
            zfs_program="zfs",
            force_hard="-f",
            verbose_destroy="-v",
            dry_run_destroy="-n",
        )
        remote = MagicMock(sudo="sudo")
        cmd = _delete_snapshot_cmd(p, remote, "pool/ds@s1,pool/ds@s2")
        self.assertListEqual(
            ["sudo", "zfs", "destroy", "-f", "-v", "-n", "--", "pool/ds@s1,pool/ds@s2"],
            cmd,
        )

    def test_delete_datasets_skips_descendants_across_siblings(self) -> None:
        """Delete each selected subtree once, including punctuation siblings. Inspect exact commands with mocked I/O to catch
        redundant child deletions and preserve dataset names containing spaces."""
        for separator in ("-", ".", " "):
            with self.subTest(separator=separator):
                args = self.argparser_parse_args(["src", "dst", "--dryrun"])
                job = Job()
                job.is_test_mode = True
                job.params = self.make_params(args=args)
                sibling = f"dst/a{separator}copy"
                datasets = ["dst/a", "dst/a/child", "dst/a/child/grandchild", sibling, sibling + "/child", "dst/z"]
                expected = [
                    call(
                        job.params.dst,
                        LOG_DEBUG,
                        is_dry=False,
                        print_stdout=True,
                        cmd=["zfs", "destroy", "-r", "-v", "-n", "--", dataset],
                    )
                    for dataset in ("dst/a", sibling, "dst/z")
                ]
                with patch.object(job, "run_ssh_command") as run:
                    delete_datasets(job, job.params.dst, iter(sorted(datasets)))
                self.assertEqual(expected, run.call_args_list)

    def test_is_zfs_dataset_busy(self) -> None:
        """Recognizes ordinary ZFS commands with either proctitle setting, since the flag only gates native titles."""
        procs = [
            "sudo -n zfs send pool/ds@s1",
            "sudo -n zfs receive pool/ds",
        ]
        for check_proctitle in [False, True]:
            with self.subTest(check_proctitle=check_proctitle):
                self.assertTrue(_is_zfs_dataset_busy(procs, "pool/ds", True, check_proctitle=check_proctitle))
                self.assertTrue(_is_zfs_dataset_busy(procs, "pool/ds", False, check_proctitle=check_proctitle))
                self.assertFalse(_is_zfs_dataset_busy(["other"], "pool/ds", True, check_proctitle=check_proctitle))

    def test_check_zfs_dataset_busy(self) -> None:
        log = MagicMock()
        p = _make_params(
            is_program_available=MagicMock(return_value=True),
            ps_program="ps",
            zfs_send_has_proctitle=False,
            log=log,
        )
        job = MagicMock(
            params=p,
            inject_params={},
        )
        with patch.object(job, "try_ssh_command", new=MagicMock(return_value="")):
            remote = MagicMock(location="dst")
            self.assertTrue(_check_zfs_dataset_busy(job, remote, "pool/ds"))
            job.inject_params["is_zfs_dataset_busy"] = True
            with self.assertRaises(RetryableError):
                _check_zfs_dataset_busy(job, remote, "pool/ds")

    def test_recv_resume_token_disabled(self) -> None:
        job = _make_job(resume_recv=False, log=MagicMock())
        job.dst_dataset_exists = {"pool/ds": True}
        token, send_opts, recv_opts = _recv_resume_token(job, "pool/ds")
        self.assertIsNone(token)
        self.assertEqual([], send_opts)
        self.assertEqual([], recv_opts)

    @patch("bzfs_main.replication.is_zpool_feature_enabled_or_active", return_value=False)
    def test_recv_resume_token_feature_disabled(self, _feat: MagicMock) -> None:
        log = MagicMock()
        job = _make_job(resume_recv=True, log=log)
        job.dst_dataset_exists = {"pool/ds": True}
        token, send_opts, recv_opts = _recv_resume_token(job, "pool/ds")
        self.assertIsNone(token)
        self.assertEqual([], send_opts)
        self.assertEqual([], recv_opts)

    @patch("bzfs_main.replication.is_zpool_feature_enabled_or_active", return_value=True)
    def test_recv_resume_token_reads_value(self, _feat: MagicMock) -> None:
        job = _make_job(
            resume_recv=True,
            zfs_program="zfs",
            dry_run=False,
            dry_run_no_send=False,
            verbose_zfs=False,
            dst=MagicMock(),
            log=MagicMock(),
            is_program_available=MagicMock(return_value=True),
        )
        job.dst_dataset_exists = {"pool/ds": True}
        with patch.object(job, "run_ssh_command", return_value="tok\n") as mock_run_ssh_command:
            token, send_opts, recv_opts = _recv_resume_token(job, "pool/ds")
        self.assertEqual("tok", token)
        self.assertEqual(["-t", "tok"], send_opts)
        self.assertEqual(["-s"], recv_opts)
        mock_run_ssh_command.assert_called_once()

    @patch("bzfs_main.replication.is_zpool_feature_enabled_or_active", return_value=True)
    def test_recv_resume_token_dryrun_send_adds_send_noop(self, _feat: MagicMock) -> None:
        job = _make_job(
            resume_recv=True,
            zfs_program="zfs",
            dry_run=True,
            dry_run_no_send=True,
            verbose_zfs=False,
            dst=MagicMock(),
            log=MagicMock(),
            is_program_available=MagicMock(return_value=True),
        )
        job.dst_dataset_exists = {"pool/ds": True}
        with patch.object(job, "run_ssh_command", return_value="tok\n"):
            token, send_opts, recv_opts = _recv_resume_token(job, "pool/ds")
        self.assertEqual("tok", token)
        self.assertEqual(["-n", "-t", "tok"], send_opts)
        self.assertEqual(["-s"], recv_opts)

    def test_decode_resume_token_validates_source_dataset_and_name(self) -> None:
        """Verifies decoded resume targets are syntactically valid and belong to the replicated source dataset."""
        job = _make_job(
            zfs_program="zfs",
            src=MagicMock(sudo="sudo"),
            log=MagicMock(),
        )

        def decode(stdout: str) -> str:
            with patch.object(job, "run_ssh_command", return_value=stdout):
                return _decode_resume_token(job, "token", "src/pool", "dst/pool", {"2748": "src/pool@s1"})

        self.assertEqual("src/pool@s1", decode("  toname = src/pool@s1\n  toguid = abc\n"))
        with self.assertRaises(RetryableError):
            decode("  toname = other/pool@s1\n  toguid = abc\n")
        with self.assertRaises(AssertionError):
            decode("  toname = src/pool@\n  toguid = abc\n")

    def test_create_zfs_filesystem_creates_missing(self) -> None:
        job = _make_job(
            zfs_program="zfs",
            dst=MagicMock(sudo="sudo"),
            dry_run=False,
            is_program_available=MagicMock(return_value=True),
        )
        job.dst_dataset_exists = defaultdict(lambda: False, {"a": True})
        with patch.object(job, "run_ssh_command") as mock_run_ssh_command:
            _create_zfs_filesystem(job, "a/b/c")
        expected = [
            ["sudo", "zfs", "create", "-p", "-u", "--", "a/b"],
            ["sudo", "zfs", "create", "-p", "-u", "--", "a/b/c"],
        ]
        mock_run_ssh_command.assert_has_calls(
            [
                call(job.params.dst, LOG_DEBUG, is_dry=False, print_stdout=True, cmd=expected[0]),
                call(job.params.dst, LOG_DEBUG, is_dry=False, print_stdout=True, cmd=expected[1]),
            ]
        )

    def test_estimate_send_size_parses_output(self) -> None:
        job = _make_job(
            no_estimate_send_size=False,
            zfs_program="zfs",
            dry_run=False,
            curr_zfs_send_program_opts=[],
        )
        remote = MagicMock(sudo="sudo")
        with patch.object(job, "try_ssh_command", return_value="size\t123\n") as mock_try_ssh_command:
            size = _estimate_send_size(job, remote, "pool/ds", None, "src@snap")
        self.assertEqual(123, size)
        mock_try_ssh_command.assert_called_once()

    @patch("bzfs_main.replication._clear_resumable_recv_state_if_necessary", return_value=True)
    def test_estimate_send_size_retryable_error(self, clear: MagicMock) -> None:
        cp_error = subprocess.CalledProcessError(1, "cmd", stderr="cannot resume send: fail")
        job = _make_job(
            no_estimate_send_size=False,
            zfs_program="zfs",
            dry_run=False,
            curr_zfs_send_program_opts=[],
            log=MagicMock(),
        )
        remote = MagicMock(sudo="sudo")

        def raise_retryable(*_args: object, **_kwargs: object) -> str:
            raise RetryableError("boom") from cp_error

        with patch.object(job, "try_ssh_command", side_effect=raise_retryable):
            with self.assertRaises(RetryableError) as ctx:
                _estimate_send_size(job, remote, "pool/ds", "token", "src@snap")
        self.assertTrue(ctx.exception.retry_immediately_once)
        clear.assert_called_once_with(job, "pool/ds", cp_error.stderr)

    @patch("bzfs_main.replication._estimate_send_size")
    def test_estimate_send_sizes_parallel_respects_no_estimate(self, est: MagicMock) -> None:
        """When p.no_estimate_send_size is True, sizes should be zeros and no calls made."""
        job = _make_job(no_estimate_send_size=True)
        remote = MagicMock(location="src")
        steps = [
            ("-i", "pool/src@s1", "pool/src@s2", ["pool/src@s2"]),
            ("-i", "pool/src@s2", "pool/src@s3", ["pool/src@s3"]),
        ]
        sizes = _estimate_send_sizes_in_parallel(job, remote, "pool/ds", None, steps)
        self.assertEqual([0, 0], sizes)
        est.assert_not_called()

    @patch("bzfs_main.replication.run_ssh_cmd_batched")
    def test_zfs_set_batches_properties(self, batched: MagicMock) -> None:
        """Keep property operands after the option terminator, preserving option-like names and multiline values."""
        remote = MagicMock(sudo="sudo")
        job = _make_job(zfs_program="zfs", dry_run=False)
        properties = ["foo=bar", "baz=qux", "-org.test:single=first\nsecond\t \n", "--org.test:double=value"]
        _zfs_set(job, properties, remote, "pool/ds")
        batched.assert_called_once()
        self.assertEqual(["sudo", "zfs", "set", POSIX_END_OF_OPTIONS, "pool/ds"], batched.call_args[0][2])
        self.assertEqual(properties, batched.call_args[0][3])
        batched.call_args[0][4](properties)
        self.assertEqual(
            ["sudo", "zfs", "set", POSIX_END_OF_OPTIONS] + properties + ["pool/ds"],
            job.run_ssh_command.call_args.kwargs["cmd"],
        )

    def test_zfs_get_uses_cache(self) -> None:
        job = _make_job(zfs_program="zfs", log=MagicMock())
        remote = MagicMock(location="src")
        cache: dict = {}
        with patch.object(job, "run_ssh_command", return_value="prop\tval\n") as mock_run_ssh_command:
            result1 = _zfs_get(job, remote, "pool/ds", "none", "property,value", "prop", True, cache)
            result2 = _zfs_get(job, remote, "pool/ds", "none", "property,value", "prop", True, cache)
        self.assertEqual({"prop": "val"}, result1)
        self.assertEqual(result1, result2)
        mock_run_ssh_command.assert_called_once()

    def test_add_recv_property_options_preserves_multiline_values(self) -> None:
        """Use ZFS-style output to check name-only exclusions, batched value reads and cache reuse. Include option-like
        property names and multiline values to catch option confusion and record parsing errors."""
        for group in ("zfs-recv-o", "zfs-recv-x", "zfs-set"):
            for full_send in (False, True):
                for value in ("first\nsecond\t \n\n", "first\ncompression\toff"):
                    with self.subTest(group=group, full_send=full_send, value=value):
                        props = {
                            "compression": "lz4",
                            "recordsize": "131072",
                            "mountpoint": "/mnt/" + value,
                            "keylocation": "file:///keys/" + value,
                            "sharenfs": "rw=" + value,
                            "sharesmb": "description=" + value,
                            "context": value,
                            "fscontext": value,
                            "defcontext": value,
                            "rootcontext": value,
                            "org.test:multiline": value,
                            "-org.test:single": value,
                            "--org.test:double": value,
                            "org.test:excluded": value,
                        }
                        params = self.make_params(
                            args=self.argparser_parse_args(
                                [
                                    "pool/src",
                                    "pool/dst",
                                    "--zfs-recv-o-include-regex",
                                    f"--{group}-include-regex=.*",
                                    f"--{group}-exclude-regex=org.test:excluded",
                                    f"--{group}-targets=full+incremental",
                                ]
                            )
                        )
                        job = MagicMock(params=params)
                        job.src_properties = {"pool/src": MagicMock(recordsize=131072)}

                        def zfs_get_output(
                            _remote: Remote, _loglevel: int, *, cmd: list[str], properties: dict[str, str] = props
                        ) -> str:
                            if cmd[4] == "property":
                                return "".join(f"{name}\n" for name in properties)
                            return "".join(f"{name}\t{properties[name]}\n" for name in cmd[-2].split(","))

                        job.run_ssh_command.side_effect = zfs_get_output
                        recv_opts = ["-u"]
                        cache: dict[tuple[str, ...], dict[str, str | None]] = {}
                        expected_recv = recv_opts.copy()
                        expected_set: list[str] = []
                        for name in sorted(props):
                            if name == "org.test:excluded":
                                continue
                            if group == "zfs-recv-o":
                                expected_recv.extend(["-o", f"{name}={props[name]}"])
                            elif group == "zfs-recv-x":
                                expected_recv.extend(["-x", name])
                            else:
                                expected_set.append(f"{name}={props[name]}")
                        expected = expected_recv, expected_set
                        self.assertEqual(expected, _add_recv_property_options(job, full_send, recv_opts, "pool/src", cache))
                        self.assertEqual(["-u"], recv_opts)
                        reads = [entry.kwargs["cmd"][-2] for entry in job.run_ssh_command.call_args_list]
                        expected_reads = ["all"]
                        if group != "zfs-recv-x":
                            expected_reads += ["compression,recordsize"] + list(props)[2:-1]
                        self.assertEqual(expected_reads, reads)
                        for entry in job.run_ssh_command.call_args_list:
                            self.assertEqual(POSIX_END_OF_OPTIONS, entry.kwargs["cmd"][-3])
                            self.assertEqual("local", entry.kwargs["cmd"][-4])
                        job.run_ssh_command.reset_mock()
                        self.assertEqual(expected, _add_recv_property_options(job, full_send, recv_opts, "pool/src", cache))
                        job.run_ssh_command.assert_not_called()

    def test_recv_excludes_received_properties_when_requested(self) -> None:
        """Model a relay with local and received properties to check the default and explicit receive exclusions."""

        def zfs_get_names(_remote: Remote, _loglevel: int, *, cmd: list[str]) -> str:
            sources = cmd[cmd.index("-s") + 1].split(",")
            properties = {"local": "org.test:relay", "received": "org.test:upstream"}
            return "".join(f"{name}\n" for source, name in properties.items() if source in sources)

        for options, expected in (
            ((), ["-x", "org.test:relay"]),
            (("--zfs-recv-x-sources=local,received",), ["-x", "org.test:relay", "-x", "org.test:upstream"]),
        ):
            with self.subTest(options=options):
                args = self.argparser_parse_args(
                    ["pool/src", "pool/dst", "--zfs-recv-o-include-regex", "--zfs-recv-x-include-regex=.*", *options]
                )
                job = MagicMock(params=self.make_params(args))
                job.src_properties = {"pool/src": MagicMock(recordsize=131072)}
                job.run_ssh_command.side_effect = zfs_get_names
                self.assertEqual((expected, []), _add_recv_property_options(job, True, [], "pool/src", {}))

    def test_add_recv_property_options_respects_preserve_properties(self) -> None:
        """Use parsed CLI settings to verify protected native and user properties stay excluded from post-receive copying,
        even when explicit receive exclusions consume preservation names. Unprotected properties must still copy."""
        params = self.make_params(
            args=self.argparser_parse_args(
                [
                    "pool/src",
                    "pool/dst",
                    "--preserve-properties",
                    "readonly",
                    "org.test:policy",
                    "--zfs-recv-program-opts=-u -x readonly -x atime",
                    "--zfs-recv-o-include-regex",
                    "--zfs-set-include-regex=.*",
                    "--zfs-set-targets=full+incremental",
                ]
            )
        )
        params.zfs_recv_ox_names = Job.recv_option_property_names(params.zfs_recv_program_getopts)
        job = MagicMock(params=params)
        job.src_properties = {"pool/src": MagicMock(recordsize=131072)}
        for full_send in (False, True):
            with self.subTest(full_send=full_send):
                job.run_ssh_command.side_effect = [
                    "atime\nreadonly\norg.test:policy\n",
                    "atime\toff\nreadonly\toff\n",
                    "org.test:policy\tsource\n",
                ]
                _, set_opts = _add_recv_property_options(job, full_send, params.zfs_recv_program_opts, "pool/src", {})
                self.assertEqual(["atime=off"], set_opts)

    def test_zfs_get_cache_is_scoped_by_remote_and_dataset(self) -> None:
        job = _make_job(zfs_program="zfs", log=MagicMock())
        src = MagicMock(location="src")
        dst = MagicMock(location="dst")
        cache: dict = {}
        values = iter(["prop\tsrc-val\n", "prop\tdst-val\n", "prop\tchild-val\n"])
        with patch.object(job, "run_ssh_command", side_effect=lambda *_args, **_kwargs: next(values)) as run_ssh_command:
            src_result = _zfs_get(job, src, "pool/ds", "none", "property,value", "prop", True, cache)
            dst_result = _zfs_get(job, dst, "pool/ds", "none", "property,value", "prop", True, cache)
            child_result = _zfs_get(job, dst, "pool/ds/child", "none", "property,value", "prop", True, cache)
        self.assertEqual({"prop": "src-val"}, src_result)
        self.assertEqual({"prop": "dst-val"}, dst_result)
        self.assertEqual({"prop": "child-val"}, child_result)
        self.assertEqual(3, run_ssh_command.call_count)

    def test_zfs_get_refresh_discards_stale_cache_before_command(self) -> None:
        job = _make_job(zfs_program="zfs", log=MagicMock())
        remote = MagicMock(location="dst")
        cache_key = ("dst", "pool/ds", "none", "property,value", "prop")
        cache: dict[tuple[str, ...], dict[str, str | None]] = {cache_key: {"prop": "stale"}}
        with patch.object(job, "run_ssh_command", side_effect=subprocess.CalledProcessError(1, "zfs get")):
            with self.assertRaises(subprocess.CalledProcessError):
                _zfs_get(job, remote, "pool/ds", "none", "property,value", "prop", True, cache, refresh=True)
        self.assertNotIn(cache_key, cache)

    def test_sanitize_recv_opts_for_dataset_type_returns_new_list(self) -> None:
        recv_opts = [
            "-u",
            "-o",
            "devices=off",
            "-o",
            "canmount=noauto",
            "-x",
            "devices",
            "-x",
            "mountpoint",
            "-o",
            "volmode=none",
            "-x",
            "casesensitivity",
            "-o",
            "recordsize=128K",
        ]
        self.assertEqual(
            ["-u", "-x", "devices", "-x", "mountpoint", "-o", "volmode=none"],
            _sanitize_recv_opts_for_dataset_type(recv_opts, is_volume=True),
        )

    def test_sanitize_recv_opts_for_dataset_type_keeps_trailing_standalone_flags(self) -> None:
        recv_opts = ["-u", "-F"]
        self.assertEqual(["-u", "-F"], _sanitize_recv_opts_for_dataset_type(recv_opts, is_volume=False))

    def test_sanitize_recv_opts_for_dataset_type_keeps_trailing_erroneous_flags(self) -> None:
        recv_opts = ["-u", "-o"]
        self.assertEqual(["-u", "-o"], _sanitize_recv_opts_for_dataset_type(recv_opts, is_volume=False))

    def test_prepare_src_local_pv(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog in {"sh", "pv"}

        job = _prepare_job(dst_host="host", is_program_available=avail)
        with (
            patch("bzfs_main.replication._pv_cmd") as pv,
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            pv.return_value = "pv_src"
            cmd = _prepare_pipeline(job)
        self.assertEqual("zfs send | pv_src | zfs recv", cmd)
        self.assertFalse(pv.call_args.kwargs.get("disable_progress_bar", False))

    def test_prepare_dst_local_pv(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog in {"sh", "pv"}

        job = _prepare_job(src_host="host", is_program_available=avail)
        with (
            patch("bzfs_main.replication._pv_cmd") as pv,
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            pv.return_value = "pv_dst"
            cmd = _prepare_pipeline(job)
        self.assertEqual("zfs send | pv_dst | zfs recv", cmd)

    def test_prepare_local_pv_with_compress_disabled_progress(self) -> None:
        job = _prepare_job(
            src_host="src",
            dst_host="dst",
            is_program_available=lambda program, _loc: program in {"sh", "pv", "zstd"},
        )
        with (
            patch("bzfs_main.replication._pv_cmd") as pv,
            patch("bzfs_main.replication._compress_cmd", return_value="comp"),
            patch("bzfs_main.replication._decompress_cmd", return_value="decomp"),
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            pv.return_value = "pv_loc"
            cmd = _prepare_pipeline(job)
        self.assertEqual("sh -c zfs send | comp | pv_loc | sh -c decomp | zfs recv", cmd)
        self.assertTrue(pv.call_args.kwargs["disable_progress_bar"])

    def test_prepare_local_pv_without_compress_no_disable(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog in {"sh", "pv"}

        job = _prepare_job(src_host="src", dst_host="dst", is_program_available=avail)
        with (
            patch("bzfs_main.replication._pv_cmd") as pv,
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            pv.return_value = "pv_loc"
            cmd = _prepare_pipeline(job)
        self.assertEqual("zfs send | pv_loc | zfs recv", cmd)
        self.assertFalse(pv.call_args.kwargs.get("disable_progress_bar", False))

    def test_prepare_local_buffer_constructs_pipe(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog == "sh" or (prog in {"mbuffer", "pv"} and loc == "local")

        job = _prepare_job(src_host="src", dst_host="dst", is_program_available=avail)

        def mbuf(_p: MagicMock, loc: str, *_a: object) -> str:
            self.assertEqual("local", loc)
            return "LBUF"

        with (
            patch("bzfs_main.replication._pv_cmd", return_value="PV"),
            patch("bzfs_main.replication._mbuffer_cmd", side_effect=mbuf),
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertEqual("zfs send | LBUF | PV | LBUF | zfs recv", cmd)

    def test_prepare_omits_unavailable_local_tools(self) -> None:
        """Verifies unavailable relay tools add no pipeline stages."""

        def avail(prog: str, loc: str) -> bool:
            return prog == "sh"

        job = _prepare_job(src_host="src", dst_host="dst", is_program_available=avail)
        with (
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertEqual("zfs send | zfs recv", cmd)

    def test_prepare_local_buffer_without_pv_uses_single_buffer(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog == "sh" or (prog == "mbuffer" and loc == "local")

        job = _prepare_job(src_host="src", dst_host="dst", is_program_available=avail)

        def mbuf(_p: MagicMock, loc: str, *_a: object) -> str:
            self.assertEqual("local", loc)
            return "LBUF"

        with (
            patch("bzfs_main.replication._mbuffer_cmd", side_effect=mbuf),
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertEqual("zfs send | LBUF | zfs recv", cmd)

    def test_prepare_pipeline_preserves_complete_stage_order(self) -> None:
        """Verifies all enabled stages retain byte-stream order across the three pipeline legs.

        Assumptions: Symbolic helpers isolate assembly from program-option details. Design Rationale: Exact leg assertions
        protect failure, transformation, monitoring, buffering, and endpoint ordering during declarative refactoring.
        """
        job = _prepare_job(src_host="src", dst_host="dst", is_program_available=lambda _prog, _loc: True)
        job.inject_params.update(
            {
                "inject_src_pipe_fail_offset": 123,
                "inject_src_pipe_garble": True,
                "inject_src_send_error": True,
                "inject_dst_pipe_fail": True,
                "inject_dst_pipe_garble": True,
                "inject_dst_receive_error": True,
            }
        )

        with (
            patch("bzfs_main.replication._pv_cmd", return_value="PV"),
            patch(
                "bzfs_main.replication._mbuffer_cmd",
                side_effect=lambda _p, loc, _recordsize: f"{loc.upper()}BUF",
            ),
            patch("bzfs_main.replication._compress_cmd", return_value="COMPRESS"),
            patch("bzfs_main.replication._decompress_cmd", return_value="DECOMPRESS"),
            patch("bzfs_main.replication.squote", side_effect=lambda _remote, command: command),
            patch("bzfs_main.replication.dquote", side_effect=lambda command: command),
        ):
            cmd = _prepare_pipeline(job)

        self.assertEqual(
            "sh -c zfs send --injectedGarbageParameter"
            " | (dd bs=1 count=123 2>/dev/null && false)"
            " | gzip -1 -c -n | COMPRESS | SRCBUF"
            " | LOCALBUF | PV | LOCALBUF"
            " | sh -c DSTBUF | DECOMPRESS"
            f" | dd bs=1024 count={INJECT_DST_PIPE_FAIL_KBYTES} 2>/dev/null"
            " | gzip -1 -c -n | zfs recv --injectedGarbageParameter",
            cmd,
        )
        self.assertNotIn("inject_src_pipe_fail_offset", job.inject_params)

    def test_prepare_src_pipe_inject_fail(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog == "sh"

        job = _prepare_job(is_program_available=avail)
        job.inject_params["inject_src_pipe_fail"] = True
        with (
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertIn("dd bs=64", cmd)

    def test_prepare_src_pipe_inject_dataset_fail_uses_resumable_cutoff_once(self) -> None:
        """Purpose: Verify dataset-specific test injection reaches resumable receive state and is consumed once."""

        def avail(prog: str, loc: str) -> bool:
            return prog == "sh"

        job = _prepare_job(is_program_available=avail)
        job.inject_params["inject_src_pipe_fail_pool/ds"] = True
        with (
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
            retry_cmd = _prepare_pipeline(job)
        self.assertIn(f"dd bs=1024 count={INJECT_DST_PIPE_FAIL_KBYTES}", cmd)
        self.assertNotIn(f"dd bs=1024 count={INJECT_DST_PIPE_FAIL_KBYTES}", retry_cmd)

    def test_prepare_src_pipe_inject_fail_offset_once(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog == "sh"

        job = _prepare_job(is_program_available=avail)
        job.inject_params["inject_src_pipe_fail_offset"] = 123
        with (
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
            retry_cmd = _prepare_pipeline(job)
        self.assertIn("(dd bs=1 count=123 2>/dev/null && false)", cmd)
        self.assertNotIn("inject_src_pipe_fail_offset", job.inject_params)
        self.assertNotIn("dd bs=1 count=123", retry_cmd)

    def test_prepare_src_pipe_inject_garble(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog == "sh"

        job = _prepare_job(is_program_available=avail)
        job.inject_params["inject_src_pipe_garble"] = True
        with (
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertIn("gzip", cmd)

    def test_prepare_src_send_error_injected(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog == "sh"

        job = _prepare_job(is_program_available=avail)
        job.inject_params["inject_src_send_error"] = True
        with (
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertTrue(cmd.startswith("zfs send --injectedGarbageParameter"))

    def test_prepare_dst_pipe_inject_fail(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog == "sh"

        job = _prepare_job(is_program_available=avail)
        job.inject_params["inject_dst_pipe_fail"] = True
        with (
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertIn("dd bs=1024", cmd)

    def test_prepare_dst_pipe_inject_garble(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog == "sh"

        job = _prepare_job(is_program_available=avail)
        job.inject_params["inject_dst_pipe_garble"] = True
        with (
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertIn("gzip", cmd)

    def test_prepare_dst_receive_error_injected(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog == "sh"

        job = _prepare_job(is_program_available=avail)
        job.inject_params["inject_dst_receive_error"] = True
        with (
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertTrue(cmd.endswith("--injectedGarbageParameter"))

    def test_prepare_src_buffer_added(self) -> None:
        def mbuf(_p: MagicMock, loc: str, *_a: object) -> str:
            self.assertEqual("src", loc)
            return "SRCBUF"

        job = _prepare_job(
            dst_host="dst",
            is_program_available=lambda program, loc: program == "sh" or (program == "mbuffer" and loc == "src"),
        )
        with (
            patch("bzfs_main.replication._mbuffer_cmd", side_effect=mbuf),
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertTrue(cmd.startswith("zfs send"))
        self.assertIn("SRCBUF", cmd)

    def test_prepare_dst_buffer_added(self) -> None:
        def mbuf(_p: MagicMock, loc: str, *_a: object) -> str:
            self.assertEqual("dst", loc)
            return "DSTBUF"

        job = _prepare_job(
            src_host="src",
            is_program_available=lambda program, loc: program == "sh" or (program == "mbuffer" and loc == "dst"),
        )
        with (
            patch("bzfs_main.replication._mbuffer_cmd", side_effect=mbuf),
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertIn("DSTBUF", cmd)
        self.assertTrue(cmd.endswith("zfs recv"))

    def test_prepare_compression_commands_included(self) -> None:
        job = _prepare_job(dst_host="dst", is_program_available=lambda program, _loc: program in {"sh", "zstd"})
        with (
            patch("bzfs_main.replication._compress_cmd", return_value="COMP") as comp,
            patch("bzfs_main.replication._decompress_cmd", return_value="DECOMP") as decomp,
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertTrue(cmd.startswith("zfs send"))
        self.assertIn("COMP", cmd)
        self.assertIn("DECOMP", cmd)
        self.assertTrue(cmd.endswith("zfs recv"))
        comp.assert_called_once()
        decomp.assert_called_once()

    def test_prepare_no_compression_skips_commands(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog == "sh"

        job = _prepare_job(is_program_available=avail)
        with (
            patch("bzfs_main.replication._compress_cmd") as comp,
            patch("bzfs_main.replication._decompress_cmd") as decomp,
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            _prepare_pipeline(job)
        comp.assert_not_called()
        decomp.assert_not_called()

    def test_prepare_enables_compression_only_if_both_hosts_have_shell(self) -> None:
        """Scenario: src host has sh, but the dst host has no sh on the PATH. This should disable zstd."""

        def avail(prog: str, loc: str) -> bool:
            if prog == "sh" and loc == "dst":
                return False
            return prog in {"sh", "zstd"}

        job = _prepare_job(src_host="src", dst_host="dst", is_program_available=avail)

        with (
            patch("bzfs_main.replication._compress_cmd", return_value="COMP"),
            patch("bzfs_main.replication._decompress_cmd", return_value="DECOMP"),
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertEqual("zfs send | zfs recv", cmd)

    def test_prepare_no_shell_src(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog != "sh" or loc != "src"

        job = _prepare_job(is_program_available=avail)
        with (
            patch("bzfs_main.replication._pv_cmd", return_value="pv"),
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertTrue(cmd.startswith("zfs send |"))
        self.assertNotIn("pv", cmd)

    def test_prepare_no_shell_dst(self) -> None:
        def avail(prog: str, loc: str) -> bool:
            return prog != "sh" or loc != "dst"

        job = _prepare_job(is_program_available=avail)
        with (
            patch("bzfs_main.replication._pv_cmd", return_value="pv"),
            patch("bzfs_main.replication.squote", side_effect=lambda _r, s: s),
            patch("bzfs_main.replication.dquote", side_effect=lambda s: s),
        ):
            cmd = _prepare_pipeline(job)
        self.assertTrue(cmd.endswith("| zfs recv"))

    def test_prepare_src_remote_quoted(self) -> None:
        job = _prepare_job(src_host="host", is_program_available=lambda prog, loc: prog == "sh")
        cmd = _prepare_pipeline(job)
        self.assertEqual("'zfs send' | zfs recv", cmd)

    def test_prepare_dst_remote_quoted(self) -> None:
        job = _prepare_job(dst_host="host", is_program_available=lambda prog, loc: prog == "sh")
        cmd = _prepare_pipeline(job)
        self.assertEqual("zfs send | 'zfs recv'", cmd)

    def test_prepare_r2r_pipeline_components(self) -> None:
        """Covers pull and push pipelines across remote identity, zstd, and threshold variants."""
        for mode in ["pull", "push"]:
            for use_ssh_options in [False, True]:
                for same_remote in [False, True]:
                    for zstd_available in [False, True]:
                        for min_pipe_transfer_size in [0, 1024 * 1024]:
                            with self.subTest(
                                mode=mode,
                                use_ssh_options=use_ssh_options,
                                same_remote=same_remote,
                                zstd_available=zstd_available,
                                min_pipe_transfer_size=min_pipe_transfer_size,
                            ):
                                self._assert_prepare_r2r_pipeline(
                                    mode=mode,
                                    same_remote=same_remote,
                                    zstd_available=zstd_available,
                                    min_pipe_transfer_size=min_pipe_transfer_size,
                                    use_ssh_options=use_ssh_options,
                                )

    def test_replicate_dataset_e2e_skips_hourly_in_steps(self) -> None:
        """End-to-end verification that incremental replication planning never includes snapshots excluded by policy,
        specifically hourlies, even when bookmarks are present and bookmark-aware planning is enabled.

        Setup: The source dataset has a daily d1, an hourly h1 (both as a bookmark and a true snapshot), and a
        newer daily d2. The destination already contains d1. We configure snapshot selection with an include-all
        rule and an exclude-"h.*" rule, thereby allowing only dailies to be replicated. We build a real Params via
        the parser with `--dryrun=send` so side effects are suppressed while exercising production splitting and
        validation logic.

        Isolation: We patch replication helpers to avoid unrelated behavior (I/O, threads, property propagation),
        return canned src/dst snapshot lists, and force `are_bookmarks_enabled=True` to take the bookmark-aware
        code path. We also stub `_create_zfs_bookmarks` and `_run_zfs_send_receive` because the test is concerned
        only with planning, not execution.

        Assertion: We spy on `_incremental_send_steps_wrapper` to capture the sequence of computed `-i/-I` steps
        and flatten each step's `to_snapshots` payload. The final check asserts that `@h1` is absent from the union
        of all `to_snapshots`, proving that snapshot filtering fully propagates into planning regardless of the
        presence of a same-GUID bookmark. This validates correct interplay between filtering, GUID alignment, and
        step construction, including the latest-common-snapshot logic.
        """
        src_dataset = "pool/src"
        dst_dataset = "pool/dst"
        p = self.make_params(args=self.argparser_parse_args([src_dataset, dst_dataset, "--dryrun=send"]))
        p.src.root_dataset, p.dst.root_dataset = src_dataset, dst_dataset

        exclude_regexes = compile_regexes(["h.*"])  # exclude hourlies
        include_regexes = compile_regexes([".*"])  # include everything else
        p.snapshot_filters = [[SnapshotFilter(SNAPSHOT_REGEX_FILTER_NAME, None, (exclude_regexes, include_regexes))]]
        job = _make_job()
        job.params = p

        src_list = "\n".join(
            [
                f"1\t{src_dataset}@d1",
                f"2\t{src_dataset}#h1",  # bookmark for hourly
                f"2\t{src_dataset}@h1",
                f"3\t{src_dataset}@d2",
            ]
        )
        dst_list = f"1\t{dst_dataset}@d1\n"

        def fake_try_ssh_command(_job: Job, remote: Remote, _lvl: int, **kwargs: dict[str, list[str]]) -> str:
            cmd_opt = kwargs.get("cmd")
            cmd: list[str] = cmd_opt if isinstance(cmd_opt, list) else []
            text = " ".join(cmd)
            if remote is p.src and " list -t " in text and "-o guid,name" in text:
                self.assertEqual(src_dataset, cmd[-1])
                return src_list
            if remote is p.dst and " list -t snapshot" in text and "-o guid,name" in text:
                self.assertEqual(dst_dataset, cmd[-1])
                return dst_list
            return ""

        captured_steps: list[list[tuple[str, str, str, list[str]]]] = []
        original_incremental_send_steps_wrapper: Final = _incremental_send_steps_wrapper  # workaround for PEP810 lazy import

        def observing_incremental_send_steps_wrapper(
            pp: Params, src_snaps: list[str], src_guids: list[str], included: set[str], is_resume: bool
        ) -> list[tuple]:
            steps = original_incremental_send_steps_wrapper(pp, src_snaps, src_guids, included, is_resume)
            captured_steps.append(steps)
            return steps

        with (
            patch("bzfs_main.replication.are_bookmarks_enabled", return_value=True),
            patch("bzfs_main.replication._recv_resume_token", return_value=(None, [], [])),
            patch("bzfs_main.replication._estimate_send_size", return_value=0),
            patch(
                "bzfs_main.replication._add_recv_property_options",
                side_effect=lambda j, _full, recv_opts, _ds, _c: (recv_opts, []),
            ),
            patch("bzfs_main.replication._check_zfs_dataset_busy", return_value=True),
            patch("bzfs_main.replication._create_zfs_bookmarks", side_effect=lambda *_a, **_kw: None),
            patch(
                "bzfs_main.replication._incremental_send_steps_wrapper", side_effect=observing_incremental_send_steps_wrapper
            ),
            patch("bzfs_main.replication._run_zfs_send_receive", side_effect=lambda *_args, **_kw: None),
        ):
            with patch.object(
                job, "try_ssh_command", side_effect=lambda *args, **kwargs: fake_try_ssh_command(job, *args, **kwargs)
            ):
                replicate_dataset(
                    job,
                    src_dataset,
                    tid="1/1",
                    retry=Retry(
                        count=0,
                        call_start_time_nanos=0,
                        before_attempt_start_time_nanos=0,
                        attempt_start_time_nanos=0,
                        idle_nanos=0,
                        policy=RetryPolicy(),
                        log=None,
                        previous_outcomes=(),
                        call_context=None,
                    ),
                    has_descendant_dataset=False,
                )

        self.assertTrue(captured_steps, "No steps captured")
        to_snaps_all = [snap for step in captured_steps[0] for snap in step[3]]
        self.assertIn(f"{src_dataset}@d2", to_snaps_all)
        self.assertNotIn(f"{src_dataset}@h1", to_snaps_all)
