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
"""The core replication algorithm is in replicate_dataset(), which performs reliable full and/or incremental 'zfs send' and
'zfs receive' operations on snapshots, using resumable ZFS sends when possible.

For replication of multiple datasets, including recursive replication, see bzfs.py:replicate_datasets().
"""

from __future__ import (
    annotations,
)
import base64
import logging
import os
import platform
import re
import shlex
import subprocess
import sys
import threading
import time
from collections.abc import (
    Iterable,
    Iterator,
    Mapping,
    Sequence,
)
from concurrent.futures import (
    Executor,
    Future,
)
from subprocess import (
    DEVNULL,
    PIPE,
)
from typing import (
    TYPE_CHECKING,
    Final,
    final,
)

from bzfs_main.argparse_actions import (
    has_timerange_filter,
)
from bzfs_main.argparse_cli import (
    MBUFFER_PROGRAM_OPTS_DEFAULT,
)
from bzfs_main.configuration import (
    is_same_remote,
)
from bzfs_main.detect import (
    POOL_GUID,
    ZFS_VERSION_IS_AT_LEAST_2_1_0,
    ZFS_VERSION_IS_AT_LEAST_2_2_0,
    are_bookmarks_enabled,
    is_zpool_feature_enabled_or_active,
)
from bzfs_main.filter import (
    filter_properties,
    filter_snapshots,
)
from bzfs_main.incremental_send_steps import (
    incremental_send_steps,
)
from bzfs_main.parallel_batch_cmd import (
    run_ssh_cmd_batched,
    run_ssh_cmd_parallel,
)
from bzfs_main.progress_reporter import (
    PV_FILE_THREAD_SEPARATOR,
)
from bzfs_main.util.connection import (
    DEDICATED,
    SHARED,
    ConnectionPool,
    dquote,
    squote,
    timeout,
)
from bzfs_main.util.parallel_iterator import (
    parallel_iterator,
    run_in_parallel,
)
from bzfs_main.util.retry import (
    Attempt,
    RetryableError,
)
from bzfs_main.util.utils import (
    DONT_SKIP_DATASET,
    FILE_PERMISSIONS,
    LOG_DEBUG,
    LOG_TRACE,
    POSIX_END_OF_OPTIONS,
    Subprocesses,
    cut,
    die,
    getenv_bool,
    human_readable_bytes,
    is_descendant,
    list_formatter,
    open_nofollow,
    replace_prefix,
    sha256_urlsafe_base64,
    sort_datasets,
    stderr_to_str,
    validate_property_name,
    validate_snapshot_prefix,
    validate_zfs_guid,
    xprint,
)

if TYPE_CHECKING:  # pragma: no cover - for type hints only
    from bzfs_main.bzfs import (
        Job,
    )
    from bzfs_main.configuration import (
        Params,
        Remote,
    )


# constants:
INJECT_DST_PIPE_FAIL_KBYTES: Final[int] = 400  # for testing only
_RIGHT_JUST: Final[int] = 7


def replicate_dataset(job: Job, src_dataset: str, tid: str, attempt: Attempt, *, has_descendant_dataset: bool) -> bool:
    """Replicates src_dataset to dst_dataset (thread-safe); For replication of multiple datasets, including recursive
    replication, see bzfs.py:replicate_datasets(); Return False to skip descendants; True to recurse into them."""
    p, log = job.params, job.params.log
    src, dst = p.src, p.dst
    dst_dataset: str = replace_prefix(src_dataset, old_prefix=src.root_dataset, new_prefix=dst.root_dataset)
    log.debug(p.dry(f"{tid} Replicating: %s"), f"{src_dataset} --> {dst_dataset} ...")

    list_result: bool | tuple[list[str], list[str], list[str], dict[str, str], str, str, _Continuity | None] = (
        _list_and_filter_src_and_dst_snapshots(job, src_dataset, dst_dataset, tid, has_descendant_dataset)
    )
    if isinstance(list_result, bool):
        return list_result
    (
        basis_src_snapshots_with_guids,
        _src_snapshots_with_guids,
        dst_snapshots_with_guids,
        included_src_guids,
        latest_src_snapshot,
        oldest_src_snapshot,
        continuity,
    ) = list_result
    assert latest_src_snapshot
    assert oldest_src_snapshot
    latest_dst_snapshot: str = ""
    latest_common_src_snapshot: str = ""
    done_checking: bool = False

    if job.dst_dataset_exists[dst_dataset]:
        rollback_result: tuple[str, str, bool] = _rollback_dst_dataset_if_necessary(
            job,
            dst_dataset,
            latest_src_snapshot,
            basis_src_snapshots_with_guids,
            dst_snapshots_with_guids,
            done_checking,
            tid,
        )
        latest_dst_snapshot, latest_common_src_snapshot, done_checking = rollback_result
        if latest_src_snapshot and latest_src_snapshot == latest_common_src_snapshot:
            log.info(f"{tid} Already up-to-date: %s", dst_dataset)
            return True

    log.debug("latest_common_src_snapshot: %s", latest_common_src_snapshot)  # is a snapshot or bookmark
    log.log(LOG_TRACE, "latest_dst_snapshot: %s", latest_dst_snapshot)
    props_cache: dict[tuple[str, ...], dict[str, str | None]] = {}  # fresh empty ZFS props cache for each dataset
    dry_run_no_send: bool = False
    if not latest_common_src_snapshot:
        # no common snapshot exists; delete all dst snapshots and perform a full send of the oldest selected src snapshot
        full_result: tuple[str, bool, bool] = _replicate_dataset_fully(
            job,
            src_dataset,
            dst_dataset,
            oldest_src_snapshot,
            latest_src_snapshot,
            latest_dst_snapshot,
            included_src_guids,
            dst_snapshots_with_guids,
            continuity,
            props_cache,
            dry_run_no_send,
            done_checking,
            tid,
        )
        # we have now created a common snapshot
        latest_common_src_snapshot, dry_run_no_send, done_checking = full_result
    if latest_common_src_snapshot:
        # finally, incrementally replicate all selected snapshots from latest common snapshot until latest src snapshot
        recv_resume_token_result: tuple[str | None, list[str], list[str]] = _recv_resume_token(job, dst_dataset)
        recv_resume_token, _send_resume_opts, _recv_resume_opts = recv_resume_token_result
        if recv_resume_token:
            latest_common_src_snapshot = _replicate_dataset_incrementally(
                job,
                src_dataset,
                dst_dataset,
                latest_common_src_snapshot,
                latest_src_snapshot,
                basis_src_snapshots_with_guids,
                included_src_guids,
                recv_resume_token_result,
                continuity,
                props_cache,
                dry_run_no_send,
                done_checking,
                tid,
            )
            recv_resume_token = None  # we have now caught up
            recv_resume_token_result = (recv_resume_token,) + recv_resume_token_result[1:]
            dry_run_no_send = dry_run_no_send or p.dry_run

        latest_common_src_snapshot = _replicate_dataset_incrementally(
            job,
            src_dataset,
            dst_dataset,
            latest_common_src_snapshot,
            latest_src_snapshot,
            basis_src_snapshots_with_guids,
            included_src_guids,
            recv_resume_token_result,
            continuity,
            props_cache,
            dry_run_no_send,
            done_checking,
            tid,
        )
    return True


def _list_and_filter_src_and_dst_snapshots(
    job: Job, src_dataset: str, dst_dataset: str, tid: str, has_descendant: bool
) -> bool | tuple[list[str], list[str], list[str], dict[str, str], str, str, _Continuity | None]:
    """On replication, list and filter src and dst snapshots; return early with False to skip descendants; True to recurse
    into them."""
    p, log = job.params, job.params.log
    src, dst = p.src, p.dst

    # list GUID and name for dst snapshots, sorted ascending by createtxg (more precise than creation time)
    dst_cmd: list[str] = p.split_args(
        f"{p.zfs_program} list -t snapshot -d 1 -s createtxg -Hp -o guid,name", POSIX_END_OF_OPTIONS, dst_dataset
    )

    # list GUID and name for src snapshots + bookmarks, primarily sort ascending by transaction group (which is more
    # precise than creation time), secondarily sort such that snapshots appear after bookmarks for the same GUID.
    # Note: A snapshot and its ZFS bookmarks always have the same GUID, creation time and transaction group. A snapshot
    # changes its transaction group but retains its creation time and GUID on 'zfs receive' on another pool, i.e.
    # comparing createtxg is only meaningful within a single pool, not across pools from src to dst. Comparing creation
    # time remains meaningful across pools from src to dst. Creation time is a UTC Unix time in integer seconds.
    # Note that 'zfs create', 'zfs snapshot' and 'zfs bookmark' CLIs enforce that snapshot names must not contain a '#'
    # char, bookmark names must not contain a '@' char, and dataset names must not contain a '#' or '@' char.
    # GUID and creation time also do not contain a '#' or '@' char.
    filter_needs_creation_time: bool = has_timerange_filter(p.snapshot_filters)
    types: str = "snapshot"
    types += ",bookmark" if (p.use_bookmark or p.create_bookmarks != "none") and are_bookmarks_enabled(p, src) else ""
    props: str = job.creation_prefix + "creation,guid,name" if filter_needs_creation_time else "guid,name"
    src_cmd = p.split_args(
        f"{p.zfs_program} list -t {types} -s createtxg -s type -d 1 -Hp -o {props}", POSIX_END_OF_OPTIONS, src_dataset
    )
    job.maybe_inject_delete(src, dataset=src_dataset, delete_trigger="zfs_list_snapshot_src")
    src_snapshots_and_bookmarks, dst_snapshots_with_guids_str = run_in_parallel(  # list src+dst snapshots in parallel
        lambda: job.try_ssh_command(src, LOG_TRACE, cmd=src_cmd),
        lambda: job.try_ssh_command(dst, LOG_TRACE, cmd=dst_cmd, error_trigger="zfs_list_snapshot_dst"),
    )
    job.dst_dataset_exists[dst_dataset] = dst_snapshots_with_guids_str is not None
    dst_snapshots_with_guids: list[str] = (dst_snapshots_with_guids_str or "").splitlines()
    for line in dst_snapshots_with_guids:
        guid, name = line.split("\t")
        validate_zfs_guid(guid)
        validate_snapshot_prefix(name, dst_dataset)
    if src_snapshots_and_bookmarks is None:
        log.warning("Third party deleted source: %s", src_dataset)
        return False  # src dataset has been deleted by some third party while we're running - nothing to do anymore
    raw_src_snapshots_with_guids: list[str] = src_snapshots_and_bookmarks.splitlines()
    src_snapshots_with_guids: list[str] = raw_src_snapshots_with_guids.copy()
    _validate_src_snapshots(
        src_snapshots_with_guids, src_dataset, filter_needs_creation_time, allow_bookmark="bookmark" in types
    )
    if not p.use_bookmark:
        src_snapshots_with_guids = [snapshot for snapshot in src_snapshots_with_guids if "@" in snapshot]
    src_snapshots_and_bookmarks = None
    if len(dst_snapshots_with_guids) == 0 and "bookmark" in types:
        # src bookmarks serve no purpose if the destination dataset has no snapshot; ignore them
        src_snapshots_with_guids = [snapshot for snapshot in src_snapshots_with_guids if "@" in snapshot]
    num_src_snapshots_found: int = sum(1 for snapshot in src_snapshots_with_guids if "@" in snapshot)
    with job.stats_lock:
        job.num_snapshots_found += num_src_snapshots_found
    # apply include/exclude regexes to ignore irrelevant src snapshots
    basis_src_snapshots_with_guids: list[str] = src_snapshots_with_guids
    src_snapshots_with_guids = filter_snapshots(job, src_snapshots_with_guids)
    if filter_needs_creation_time:
        raw_src_snapshots_with_guids = cut(field=2, lines=raw_src_snapshots_with_guids)
        src_snapshots_with_guids = cut(field=2, lines=src_snapshots_with_guids)
        basis_src_snapshots_with_guids = cut(field=2, lines=basis_src_snapshots_with_guids)

    # find oldest and latest selected "true" snapshot, and map selected snapshot GUIDs to names.
    # a snapshot is "true" if it is not a bookmark.
    oldest_src_snapshot: str = ""
    latest_src_snapshot: str = ""
    included_src_guids: dict[str, str] = {}
    for line in src_snapshots_with_guids:
        guid, snapshot = line.split("\t")
        assert guid
        assert snapshot
        if "@" in snapshot:
            included_src_guids[guid] = snapshot
            latest_src_snapshot = snapshot
            if not oldest_src_snapshot:
                oldest_src_snapshot = snapshot
    if len(src_snapshots_with_guids) == 0:
        if p.skip_missing_snapshots == "fail":
            die(f"Source dataset includes no snapshot: {src_dataset!r}. Consider using --skip-missing-snapshots=dataset")
        elif p.skip_missing_snapshots == "dataset":
            log.warning("Skipping source dataset because it includes no snapshot: %s", src_dataset)
            recurse = has_descendant and job.dst_dataset_exists[dst_dataset] and not is_inconsistent(job, dst, dst_dataset)
            if has_descendant and not recurse:
                log.warning("Skipping descendant datasets as dst dataset does not exist or is inconsistent: %s", dst_dataset)
            return recurse
    log.debug("latest_src_snapshot: %s", latest_src_snapshot)
    if latest_src_snapshot == "":
        recurse = has_descendant and not (job.dst_dataset_exists[dst_dataset] and is_inconsistent(job, dst, dst_dataset))
        if has_descendant and not recurse:
            die(
                f"Cannot replicate descendant datasets as destination dataset is inconsistent: {dst_dataset!r} "
                f"and source dataset selects no snapshot: {src_dataset!r}. Resolve the interrupted receive before retrying."
            )
        log.info(f"{tid} Already-up-to-date: %s", dst_dataset)
        return recurse
    if p.create_bookmarks != "none" and are_bookmarks_enabled(p, src) and not p.dry_run:
        continuity: _Continuity | None = _Continuity(
            p,
            src_dataset,
            dst_dataset,
            raw_src_snapshots_with_guids,
            dst_snapshots_with_guids,
        )
    else:
        continuity = None
    return (
        basis_src_snapshots_with_guids,
        src_snapshots_with_guids,
        dst_snapshots_with_guids,
        included_src_guids,
        latest_src_snapshot,
        oldest_src_snapshot,
        continuity,
    )


def _validate_src_snapshots(
    src_snapshots_with_guids: list[str], src_dataset: str, filter_needs_creation_time: bool, *, allow_bookmark: bool
) -> None:
    for line in src_snapshots_with_guids:
        fields: list[str] = line.split("\t")
        if filter_needs_creation_time:
            creation, guid, name = fields
            assert creation.isdecimal()
        else:
            guid, name = fields
        validate_zfs_guid(guid)
        validate_snapshot_prefix(name, src_dataset, allow_bookmark=allow_bookmark)
        c: int = line.count("@")
        d: int = line.count("#")
        if not allow_bookmark:
            assert d == 0
        assert c + d == 1  # it's either a snapshot or a bookmark


def _rollback_dst_dataset_if_necessary(
    job: Job,
    dst_dataset: str,
    latest_src_snapshot: str,
    src_snapshots_with_guids: list[str],
    dst_snapshots_with_guids: list[str],
    done_checking: bool,
    tid: str,
) -> tuple[str, str, bool]:
    """On replication, rollback dst if necessary; error out if not permitted."""
    p, log = job.params, job.params.log
    dst = p.dst
    latest_dst_snapshot: str = ""
    latest_dst_guid: str = ""
    if len(dst_snapshots_with_guids) > 0:
        latest_dst_guid, latest_dst_snapshot = dst_snapshots_with_guids[-1].split("\t")
        if p.force_rollback_to_latest_snapshot:
            log.info(p.dry(f"{tid} Rolling back destination to most recent snapshot: %s"), latest_dst_snapshot)
            # rollback just in case the dst dataset was modified since its most recent snapshot
            done_checking = done_checking or _check_zfs_dataset_busy(job, dst, dst_dataset)
            cmd: list[str] = p.split_args(f"{dst.sudo} {p.zfs_program} rollback", POSIX_END_OF_OPTIONS, latest_dst_snapshot)
            job.try_ssh_command(dst, LOG_DEBUG, is_dry=p.dry_run, print_stdout=True, cmd=cmd, exists=False)

    # find most recent snapshot (or bookmark) that src and dst have in common - we'll start to replicate
    # from there up to the most recent src snapshot. any two snapshots are "common" iff their ZFS GUIDs (i.e.
    # contents) are equal. See https://github.com/openzfs/zfs/commit/305bc4b370b20de81eaf10a1cf724374258b74d1
    def latest_common_snapshot(snapshots_with_guids: list[str], intersect_guids: set[str]) -> tuple[str | None, str]:
        """Returns a true snapshot instead of its bookmark with the same GUID, per the sort order previously used for 'zfs
        list -s ...'."""
        for _line in reversed(snapshots_with_guids):
            guid_, snapshot_ = _line.split("\t")
            if guid_ in intersect_guids:
                return guid_, snapshot_  # can be a snapshot or bookmark
        return None, ""

    latest_common_guid, latest_common_src_snapshot = latest_common_snapshot(
        src_snapshots_with_guids, set(cut(field=1, lines=dst_snapshots_with_guids))
    )
    log.debug("latest_common_src_snapshot: %s", latest_common_src_snapshot)  # is a snapshot or bookmark
    log.log(LOG_TRACE, "latest_dst_snapshot: %s", latest_dst_snapshot)

    if latest_common_src_snapshot and latest_common_guid != latest_dst_guid:
        # found latest common snapshot but dst has an even newer snapshot. rollback dst to that common snapshot.
        assert latest_common_guid
        _, latest_common_dst_snapshot = latest_common_snapshot(dst_snapshots_with_guids, {latest_common_guid})
        assert latest_common_dst_snapshot
        if not (p.force_rollback_to_latest_common_snapshot or p.force):
            die(
                f"Conflict: Most recent destination snapshot {latest_dst_snapshot} is more recent than "
                f"most recent common snapshot {latest_common_dst_snapshot}. Rollback destination first, "
                "for example via --force-rollback-to-latest-common-snapshot (or --force) option."
            )
        _handle_force_once(p)
        log.info(p.dry(f"{tid} Rolling back destination to most recent common snapshot: %s"), latest_common_dst_snapshot)
        done_checking = done_checking or _check_zfs_dataset_busy(job, dst, dst_dataset)
        cmd = p.split_args(
            f"{dst.sudo} {p.zfs_program} rollback -r {p.force_unmount} {p.force_hard}",
            POSIX_END_OF_OPTIONS,
            latest_common_dst_snapshot,
        )
        try:
            job.run_ssh_command(dst, LOG_DEBUG, is_dry=p.dry_run, print_stdout=True, cmd=cmd)
        except (subprocess.CalledProcessError, UnicodeDecodeError) as e:
            stderr: str = stderr_to_str(e.stderr) if isinstance(e, subprocess.CalledProcessError) else ""
            retry_immediately_once: bool = _clear_resumable_recv_state_if_necessary(job, dst_dataset, stderr)
            # op isn't idempotent so retries regather current state from the start of replicate_dataset()
            raise RetryableError(display_msg="zfs rollback", retry_immediately_once=retry_immediately_once) from e

    return latest_dst_snapshot, latest_common_src_snapshot, done_checking


def _replicate_dataset_fully(
    job: Job,
    src_dataset: str,
    dst_dataset: str,
    oldest_src_snapshot: str,
    latest_src_snapshot: str,
    latest_dst_snapshot: str,
    included_src_guids: Mapping[str, str],
    dst_snapshots_with_guids: list[str],
    continuity: _Continuity | None,
    props_cache: dict[tuple[str, ...], dict[str, str | None]],
    dry_run_no_send: bool,
    done_checking: bool,
    tid: str,
) -> tuple[str, bool, bool]:
    """On replication, deletes all dst snapshots and performs a full send of the oldest selected src snapshot, which in turn
    creates a common snapshot; error out if not permitted."""
    p, log = job.params, job.params.log
    src, dst = p.src, p.dst
    latest_common_src_snapshot: str = ""
    force_overwrite_snapshotless_dataset: bool = bool(p.force_overwrite_snapshotless_dataset) or bool(p.force)
    if latest_dst_snapshot:
        if not p.force:
            die(
                f"Conflict: No common snapshot found between {src_dataset} and {dst_dataset} even though "
                "destination has at least one snapshot. Aborting. Consider using --force option to first "
                "delete all existing destination snapshots in order to be able to proceed with replication."
            )
        _handle_force_once(p)
        done_checking = done_checking or _check_zfs_dataset_busy(job, dst, dst_dataset)
        # extract SNAPSHOT_TAG from GUID<TAB>DATASET@SNAPSHOT_TAG
        delete_snapshots(job, dst, dst_dataset, snapshot_tags=cut(2, separator="@", lines=dst_snapshots_with_guids))
        if p.dry_run:
            # As we're in --dryrun (--force) mode this conflict resolution step (see above) wasn't really executed:
            # "no common snapshot was found. delete all dst snapshots". In turn, this would cause the subsequent
            # 'zfs receive -n' to fail with "cannot receive new filesystem stream: destination has snapshots; must
            # destroy them to overwrite it". So we skip the zfs send/receive step and keep on trucking.
            dry_run_no_send = True

    # to start with, fully replicate oldest snapshot, which in turn creates a common snapshot
    if p.no_stream:
        oldest_src_snapshot = latest_src_snapshot
    if oldest_src_snapshot:
        if not job.dst_dataset_exists[dst_dataset]:
            # on destination, create parent filesystem and ancestors if they do not yet exist
            dst_dataset_parent: str = os.path.dirname(dst_dataset)
            if not job.dst_dataset_exists[dst_dataset_parent]:
                if p.dry_run:
                    dry_run_no_send = True
                if dst_dataset_parent:
                    _create_zfs_filesystem(job, dst_dataset_parent)

        recv_resume_token_result: tuple[str | None, list[str], list[str]] = _recv_resume_token(job, dst_dataset)
        recv_resume_token, send_resume_opts, recv_resume_opts = recv_resume_token_result
        curr_size: int = _estimate_send_size(
            job, src, dst_dataset, recv_resume_token, POSIX_END_OF_OPTIONS, oldest_src_snapshot
        )
        humansize: str = _format_size(curr_size)
        if recv_resume_token:
            oldest_src_snapshot = _decode_resume_token(job, recv_resume_token, src_dataset, dst_dataset, included_src_guids)
            send_opts: list[str] = p.curr_zfs_send_resume_opts + send_resume_opts  # e.g. curr + ["-t", "1-c740b4779-..."]
        else:
            send_opts = p.curr_zfs_send_program_opts + [POSIX_END_OF_OPTIONS, oldest_src_snapshot]
        send_cmd: list[str] = p.split_args(f"{src.sudo} {p.zfs_program} send", send_opts)
        recv_opts: list[str] = list(p.zfs_full_recv_opts) + recv_resume_opts
        recv_opts, set_opts = _add_recv_property_options(job, True, recv_opts, src_dataset, props_cache)
        recv_f_flag: str = ""
        if job.dst_dataset_exists[dst_dataset] and force_overwrite_snapshotless_dataset:
            recv_f_flag = "-F"  # note that the 'zfs allow' permission 'receive:append' rejects any use of the -F flag
            _handle_force_once(p)
        recv_cmd: list[str] = p.split_args(
            f"{dst.sudo} {p.zfs_program} receive {recv_f_flag}",
            p.dry_run_recv,
            recv_opts,
            POSIX_END_OF_OPTIONS,
            dst_dataset,
            allow_all=True,
        )
        log.info(p.dry(f"{tid} Full send: %s"), f"{oldest_src_snapshot} --> {dst_dataset} ({humansize.strip()}) ...")
        done_checking = done_checking or _check_zfs_dataset_busy(job, dst, dst_dataset)
        dry_run_no_send = dry_run_no_send or p.dry_run_no_send
        job.maybe_inject_params(error_trigger="full_zfs_send_params")
        humansize = humansize.rjust(_RIGHT_JUST * 3 + 2)
        if continuity is not None:
            continuity.create_tmp_bookmarks(job, src, [oldest_src_snapshot])
        _run_zfs_send_receive(  # do the real work
            job, src_dataset, dst_dataset, send_cmd, recv_cmd, curr_size, humansize, dry_run_no_send, "full_zfs_send"
        )
        latest_common_src_snapshot = oldest_src_snapshot  # we have now created a common snapshot
        if not p.dry_run:
            job.dst_dataset_exists[dst_dataset] = True
        with job.stats_lock:
            job.num_snapshots_replicated += 1
        if continuity is not None:
            continuity.mark_snapshots_as_replicated([oldest_src_snapshot])
            continuity.promote_and_gc_bookmarks(job, src)
        _zfs_set(job, set_opts, dst, dst_dataset)
        dry_run_no_send = dry_run_no_send or p.dry_run

    return latest_common_src_snapshot, dry_run_no_send, done_checking


def _replicate_dataset_incrementally(
    job: Job,
    src_dataset: str,
    dst_dataset: str,
    latest_common_src_snapshot: str,
    latest_src_snapshot: str,
    basis_src_snapshots_with_guids: list[str],
    included_src_guids: Mapping[str, str],
    recv_resume_token_result: tuple[str | None, list[str], list[str]],
    continuity: _Continuity | None,
    props_cache: dict[tuple[str, ...], dict[str, str | None]],
    dry_run_no_send: bool,
    done_checking: bool,
    tid: str,
) -> str:
    """Incrementally replicates all selected snapshots from latest common snapshot until latest src snapshot."""
    p, log = job.params, job.params.log
    src, dst = p.src, p.dst
    recv_resume_token, send_resume_opts, recv_resume_opts = recv_resume_token_result
    set_opts: list[str] = []

    def replication_candidates() -> tuple[list[str], list[str]]:
        assert len(basis_src_snapshots_with_guids) > 0
        result_snapshots: list[str] = []
        result_guids: list[str] = []
        last_appended_guid: str = ""
        snapshot_itr: Iterator[str] = reversed(basis_src_snapshots_with_guids)
        while True:
            guid, snapshot = next(snapshot_itr).split("\t")
            if "@" in snapshot:
                result_snapshots.append(snapshot)
                result_guids.append(guid)
                last_appended_guid = guid
            if snapshot == latest_common_src_snapshot:  # latest_common_src_snapshot is a snapshot or bookmark
                if guid != last_appended_guid and "@" not in snapshot:
                    # only appends the src bookmark if it has no snapshot. If the bookmark has a snapshot then that
                    # snapshot has already been appended, per the sort order previously used for 'zfs list -s ...'
                    result_snapshots.append(snapshot)
                    result_guids.append(guid)
                break
        result_snapshots.reverse()
        result_guids.reverse()
        assert len(result_snapshots) > 0
        assert len(result_snapshots) == len(result_guids)
        return result_guids, result_snapshots

    if recv_resume_token:
        estimate_send_sizes: list[int] = [_estimate_send_size(job, src, dst_dataset, recv_resume_token)]
        decoded_src_snapshot: str = _decode_resume_token(
            job, recv_resume_token, src_dataset, dst_dataset, included_src_guids
        )
        steps_todo: list[tuple[str, str, str, list[str]]] = [
            ("-i", latest_common_src_snapshot, decoded_src_snapshot, [decoded_src_snapshot])
        ]
    else:
        # collect the most recent common snapshot (which may be a bookmark) followed by all src snapshots
        # (that are not a bookmark) that are more recent than that.
        cand_guids, cand_snapshots = replication_candidates()
        if len(cand_snapshots) == 1:
            # latest_src_snapshot is a (true) snapshot that is equal to latest_common_src_snapshot or LESS recent
            # than latest_common_src_snapshot. The latter case can happen if latest_common_src_snapshot is a
            # bookmark whose snapshot has been deleted on src.
            return latest_common_src_snapshot  # nothing more tbd
        if p.no_stream:
            if not any(guid in included_src_guids for guid in cand_guids[1:]):
                # The cand_snapshots list (and basis_src_snapshots_with_guids) can contain snapshots that are newer than
                # what the user selected via --include/exclude-snapshot-*. These newer snapshots are irrelevant here.
                # Example: A resume token represents @s3, and @s4 exists on src but is excluded by --exclude-snapshot-*.
                # Replanning from @s3 sees [@s3, @s4] in cand_snapshots, but no selected snapshot remains after @s3, so
                # replication is done.
                return latest_common_src_snapshot  # nothing more tbd
            # skip intermediate snapshots
            steps_todo = [("-i", latest_common_src_snapshot, latest_src_snapshot, [latest_src_snapshot])]
        else:
            # include intermediate src snapshots that pass --{include,exclude}-snapshot-* policy, using
            # a series of -i/-I send/receive steps that skip excluded src snapshots.
            steps_todo = _incremental_send_steps_wrapper(p, cand_snapshots, cand_guids, set(included_src_guids), False)
        estimate_send_sizes = _estimate_send_sizes_in_parallel(job, src, dst_dataset, recv_resume_token, steps_todo)

    log.log(LOG_TRACE, "steps_todo: %s", list_formatter(steps_todo, "; "))
    total_size: int = sum(estimate_send_sizes)
    total_num: int = sum(len(to_snapshots) for incr_flag, from_snap, to_snap, to_snapshots in steps_todo)
    done_size: int = 0
    done_num: int = 0
    for i, (incr_flag, from_snap, to_snap, to_snapshots) in enumerate(steps_todo):
        curr_num_snapshots: int = len(to_snapshots)
        curr_size: int = estimate_send_sizes[i]
        humansize: str = _format_size(total_size) + "/" + _format_size(done_size) + "/" + _format_size(curr_size)
        human_num: str = f"{total_num}/{done_num}/{curr_num_snapshots} snapshots"
        if recv_resume_token:
            send_opts: list[str] = p.curr_zfs_send_resume_opts + send_resume_opts  # e.g. curr + ["-t", "1-c740b4779-..."]
        else:
            send_opts = p.curr_zfs_send_program_opts + [incr_flag, from_snap, POSIX_END_OF_OPTIONS, to_snap]
        send_cmd: list[str] = p.split_args(f"{src.sudo} {p.zfs_program} send", send_opts)
        recv_opts: list[str] = list(p.zfs_recv_program_opts) + recv_resume_opts
        recv_opts, set_opts = _add_recv_property_options(job, False, recv_opts, src_dataset, props_cache)
        recv_cmd: list[str] = p.split_args(
            f"{dst.sudo} {p.zfs_program} receive",
            p.dry_run_recv,
            recv_opts,
            POSIX_END_OF_OPTIONS,
            dst_dataset,
            allow_all=True,
        )
        dense_size: str = p.two_or_more_spaces_regex.sub("", humansize.strip())
        log.info(
            p.dry(f"{tid} Incremental send {incr_flag}: %s"),
            f"{from_snap} .. {to_snap[to_snap.index('@') :]} --> {dst_dataset} ({dense_size}) ({human_num}) ...",
        )
        done_checking = done_checking or _check_zfs_dataset_busy(job, dst, dst_dataset, busy_if_send=False)
        if p.dry_run and not job.dst_dataset_exists[dst_dataset]:
            dry_run_no_send = True
        dry_run_no_send = dry_run_no_send or p.dry_run_no_send

        assert p.create_bookmarks
        snaps_to_bookmark: list[str] = []
        if p.create_bookmarks == "all":
            snaps_to_bookmark = to_snapshots
        elif p.create_bookmarks != "none":
            threshold_millis: int = p.xperiods.label_milliseconds("_" + p.create_bookmarks)
            snaps_to_bookmark = [snap for snap in to_snapshots if p.xperiods.label_milliseconds(snap) >= threshold_millis]
            if i == len(steps_todo) - 1 and (len(snaps_to_bookmark) == 0 or snaps_to_bookmark[-1] != to_snap):
                snaps_to_bookmark.append(to_snap)  # ensure latest common snapshot is bookmarked
        if continuity is not None:
            continuity.create_tmp_bookmarks(job, src, snaps_to_bookmark)

        job.maybe_inject_params(error_trigger="incr_zfs_send_params")
        _run_zfs_send_receive(  # do the real work
            job, src_dataset, dst_dataset, send_cmd, recv_cmd, curr_size, humansize, dry_run_no_send, "incr_zfs_send"
        )
        done_size += curr_size
        done_num += curr_num_snapshots
        latest_common_src_snapshot = to_snap
        with job.stats_lock:
            job.num_snapshots_replicated += curr_num_snapshots
        if continuity is not None:
            continuity.mark_snapshots_as_replicated(to_snapshots)
    if continuity is not None:
        continuity.promote_and_gc_bookmarks(job, src)
    _zfs_set(job, set_opts, dst, dst_dataset)
    return latest_common_src_snapshot


def _handle_force_once(p: Params) -> None:
    if p.force_once:
        p.force.value = False
        p.force_rollback_to_latest_common_snapshot.value = False
        p.force_overwrite_snapshotless_dataset.value = False


def _format_size(num_bytes: int) -> str:
    """Formats a byte count for human-readable logs."""
    return human_readable_bytes(num_bytes, separator="").rjust(_RIGHT_JUST)


def _prepare_zfs_send_receive(
    job: Job,
    src_dataset: str,
    send_cmd: list[str],
    recv_cmd: list[str],
    size_estimate_bytes: int,
    size_estimate_human: str,
    src_ssh_cmd: tuple[str, ...],
    dst_ssh_cmd: tuple[str, ...],
) -> str:
    """Constructs zfs send/recv pipelines with optional compression, mbuffer and pv."""
    p = job.params
    src, dst = p.src, p.dst
    send_cmd_str: str = shlex.join(send_cmd)
    recv_cmd_str: str = shlex.join(recv_cmd)
    recordsize: int = abs(job.src_properties[src_dataset].recordsize)
    same_remote: bool = is_same_remote(src, dst)
    r2r_mode: str = p.r2r_mode
    assert r2r_mode in ("off", "pull", "push"), r2r_mode

    is_large_enough: bool = p.no_estimate_send_size or size_estimate_bytes >= p.min_pipe_transfer_size
    is_networked: bool = src.is_nonlocal or dst.is_nonlocal
    src_has_shell: bool = p.is_program_available("sh", "src")
    dst_has_shell: bool = p.is_program_available("sh", "dst")
    use_src_pipeline: bool = src_has_shell and (r2r_mode == "off" or not same_remote)
    use_dst_pipeline: bool = dst_has_shell and (r2r_mode == "off" or not same_remote)
    use_compression: bool = p.is_program_available("zstd", "src") and p.is_program_available("zstd", "dst")
    use_compression = use_compression and is_large_enough and is_networked and use_src_pipeline and use_dst_pipeline
    use_src_buffer: bool = is_large_enough and is_networked and use_src_pipeline and p.is_program_available("mbuffer", "src")
    use_dst_buffer: bool = is_large_enough and is_networked and use_dst_pipeline and p.is_program_available("mbuffer", "dst")
    use_local_buffer: bool = p.is_program_available("mbuffer", "local")
    use_local_buffer = use_local_buffer and r2r_mode == "off" and is_large_enough and src.is_nonlocal and dst.is_nonlocal

    pv_location: str = ""
    if r2r_mode == "off" and p.is_program_available("pv", "local"):
        if not src.ssh_user_host:
            pv_location = "src"
        elif not dst.ssh_user_host:
            pv_location = "dst"
        else:
            pv_location = "local"

    # assemble pipeline running on source leg
    src_stages: list[str] = []
    src_pipe_fail_offset = job.inject_params.pop("inject_src_pipe_fail_offset", None)
    if src_pipe_fail_offset is not None:
        assert isinstance(src_pipe_fail_offset, int)
        src_stages.append(f"(dd bs=1 count={src_pipe_fail_offset} 2>/dev/null && false)")
    elif job.inject_params.pop(f"inject_src_pipe_fail_{src_dataset}", False):
        # for testing; forward enough bytes that zfs receive can usually leave resumable state
        src_stages.append(f"(dd bs=1024 count={INJECT_DST_PIPE_FAIL_KBYTES} 2>/dev/null && false)")
    elif job.inject_params.get("inject_src_pipe_fail", False):
        # for testing; initially forward some bytes and then fail
        src_stages.append("(dd bs=64 count=1 2>/dev/null && false)")
    if job.inject_params.get("inject_src_pipe_garble", False):
        src_stages.append("gzip -1 -c -n")  # for testing; forward garbled bytes
    if pv_location == "src":
        src_stages.append(_pv_cmd(job, size_estimate_bytes, size_estimate_human))
    if use_compression:
        src_stages.append(_compress_cmd(p))
    if use_src_buffer:
        src_stages.append(_mbuffer_cmd(p, "src", recordsize))
    if job.inject_params.get("inject_src_send_error", False):
        send_cmd_str = f"{send_cmd_str} --injectedGarbageParameter"  # for testing; induce CLI parse error
    src_pipe: str = " | ".join([send_cmd_str] + src_stages)
    if len(src_stages) > 0 and src.ssh_user_host:
        src_pipe = p.shell_program + " -c " + dquote(src_pipe)

    # assemble pipeline running on destination leg
    dst_stages: list[str] = []
    if use_dst_buffer:
        dst_stages.append(_mbuffer_cmd(p, "dst", recordsize))
    if use_compression:
        dst_stages.append(_decompress_cmd(p))
    if pv_location == "dst":
        dst_stages.append(_pv_cmd(job, size_estimate_bytes, size_estimate_human))
    if job.inject_params.get("inject_dst_pipe_fail", False):
        # interrupt zfs receive for testing retry/resume; initially forward some bytes and then stop forwarding
        dst_stages.append(f"dd bs=1024 count={INJECT_DST_PIPE_FAIL_KBYTES} 2>/dev/null")
    if job.inject_params.get("inject_dst_pipe_garble", False):
        dst_stages.append("gzip -1 -c -n")  # for testing; forward garbled bytes
    if job.inject_params.get("inject_dst_receive_error", False):
        recv_cmd_str = f"{recv_cmd_str} --injectedGarbageParameter"  # for testing; induce CLI parse error
    dst_pipe: str = " | ".join(dst_stages + [recv_cmd_str])
    if len(dst_stages) > 0 and dst.ssh_user_host:
        dst_pipe = p.shell_program + " -c " + dquote(dst_pipe)

    if r2r_mode == "off":
        # If there's no support for shell pipelines, we can't do compression, mbuffering, monitoring and rate-limiting,
        # so we fall back to simple zfs send/receive.
        if not src_has_shell:
            src_pipe = send_cmd_str
        if not dst_has_shell:
            dst_pipe = recv_cmd_str

        # assemble pipeline running on middle leg between source and destination. only enabled for pull-push mode
        local_stages: list[str] = []
        if use_local_buffer:
            local_stages.append(_mbuffer_cmd(p, "local", recordsize))
        if pv_location == "local":
            # pull-push mode with compression enabled: reporting "percent complete" isn't straightforward because
            # localhost observes the compressed data instead of the uncompressed data, so we disable the progress bar.
            local_stages.append(_pv_cmd(job, size_estimate_bytes, size_estimate_human, disable_progress_bar=use_compression))
            if use_local_buffer:
                local_stages.append(_mbuffer_cmd(p, "local", recordsize))

        src_leg: str = " ".join(src_ssh_cmd + (squote(src, src_pipe),))
        dst_leg: str = " ".join(dst_ssh_cmd + (squote(dst, dst_pipe),))
        return " | ".join([src_leg] + local_stages + [dst_leg])

    def nested_ssh_cmd(remote: Remote) -> str:
        """Builds nested ssh command text for r2r leg."""
        if same_remote:
            # Perf: use local replication if initiator sees src+dst have same user@host, port and ssh configfile.
            # Example: ssh alice@src.example.com "sh -c 'zfs send <src_dataset> | zfs receive <dst_dataset>'"
            return ""
        cmd: list[str] = [p.ssh_program]
        cmd += remote.ssh_extra_opts
        if remote.ssh_config_file:
            cmd += ["-F", remote.ssh_config_file]
        if remote.ssh_cipher:
            cmd += ["-c", remote.ssh_cipher]
        if remote.ssh_port:
            cmd += ["-p", str(remote.ssh_port)]
        assert remote.ssh_user_host
        cmd += [POSIX_END_OF_OPTIONS, remote.ssh_user_host]
        return shlex.join(cmd)

    if r2r_mode == "push":
        # Example: ssh alice@src.example.com "sh -c 'zfs send ... | ssh bob@dst.example.com zfs receive ...'"
        dst_pipe = dst_pipe if same_remote else shlex.quote(dst_pipe)
        outer_ssh_cmd: tuple[str, ...] = src_ssh_cmd
        r2r_cmd: str = f"{src_pipe} | {nested_ssh_cmd(dst)} {dst_pipe}"
    else:
        assert r2r_mode == "pull", r2r_mode
        # Example: ssh bob@dst.example.com "sh -c 'ssh alice@src.example.com zfs send ... | zfs receive ...'"
        src_pipe = src_pipe if same_remote else shlex.quote(src_pipe)
        outer_ssh_cmd = dst_ssh_cmd
        r2r_cmd = f"{nested_ssh_cmd(src)} {src_pipe} | {dst_pipe}"
    r2r_cmd = shlex.quote(p.shell_program + " -c " + shlex.quote(r2r_cmd))
    return " ".join(outer_ssh_cmd + (r2r_cmd,))


def _run_zfs_send_receive(
    job: Job,
    src_dataset: str,
    dst_dataset: str,
    send_cmd: list[str],
    recv_cmd: list[str],
    size_estimate_bytes: int,
    size_estimate_human: str,
    dry_run_no_send: bool,
    error_trigger: str | None = None,
) -> None:
    """Executes a zfs send/receive pipeline between source and destination."""
    p, log = job.params, job.params.log
    r2r_mode: str = p.r2r_mode
    assert r2r_mode in ("off", "pull", "push"), r2r_mode
    log.log(LOG_TRACE, "r2r_mode: %s", r2r_mode)
    conn_pool_name: str = DEDICATED if p.dedicated_tcp_connection_per_zfs_send and r2r_mode == "off" else SHARED
    src_conn_pool: ConnectionPool = p.connection_pools[p.src.location].pool(conn_pool_name)
    dst_conn_pool: ConnectionPool = p.connection_pools[p.dst.location].pool(conn_pool_name)
    with src_conn_pool.connection() as src_conn, dst_conn_pool.connection() as dst_conn:
        src_ssh_cmd: tuple[str, ...] = src_conn.ssh_cmd_quoted
        dst_ssh_cmd: tuple[str, ...] = dst_conn.ssh_cmd_quoted
        cmd_str: str = _prepare_zfs_send_receive(
            job, src_dataset, send_cmd, recv_cmd, size_estimate_bytes, size_estimate_human, src_ssh_cmd, dst_ssh_cmd
        )
        src_conn.refresh_ssh_connection_if_necessary(job)
        dst_conn.refresh_ssh_connection_if_necessary(job)
        cmd = [p.shell_program_local, "-c", cmd_str]
        msg: str = "Would execute: %s" if dry_run_no_send else "Executing: %s"
        log.debug(msg, cmd_str.lstrip())
        if not dry_run_no_send:
            try:
                job.maybe_inject_error(cmd=cmd, error_trigger=error_trigger)
                sp: Subprocesses = job.subprocesses
                process = sp.subprocess_run(
                    cmd, stdin=DEVNULL, stdout=PIPE, stderr=PIPE, text=True, timeout=timeout(job), check=True, log=log
                )
            except (subprocess.CalledProcessError, UnicodeDecodeError) as e:
                retry_immediately_once: bool = False
                if not isinstance(e, UnicodeDecodeError):
                    xprint(log, stderr_to_str(e.stdout), file=sys.stdout)
                    log.warning("%s", stderr_to_str(e.stderr).rstrip())
                if isinstance(e, subprocess.CalledProcessError):
                    retry_immediately_once = _clear_resumable_recv_state_if_necessary(
                        job, dst_dataset, stderr_to_str(e.stderr)
                    )
                # op isn't idempotent so retries regather current state from the start of replicate_dataset()
                raise RetryableError(display_msg="zfs send/receive", retry_immediately_once=retry_immediately_once) from e
            else:
                xprint(log, process.stdout, file=sys.stdout)
                xprint(log, process.stderr, file=sys.stderr)
                if match := re.search(
                    r"(cannot send '[^'\r\n]+': |WARNING: could not send [^@\r\n]+@[^@\r\n]+:( |\r?\n))([^\r\n]+)",
                    process.stderr,
                ):
                    msg = f"Cannot send {src_dataset}: {match.group(3)}"
                    raise RetryableError(display_msg="zfs send") from RuntimeError(msg)


def _clear_resumable_recv_state(job: Job, dst_dataset: str) -> bool:
    p, log = job.params, job.params.log
    log.warning(p.dry("Aborting an interrupted zfs receive -s, deleting partially received state: %s"), dst_dataset)
    cmd: list[str] = p.split_args(f"{p.dst.sudo} {p.zfs_program} receive -A", POSIX_END_OF_OPTIONS, dst_dataset)
    job.try_ssh_command(p.dst, LOG_TRACE, is_dry=p.dry_run, print_stdout=True, cmd=cmd)
    log.log(LOG_TRACE, p.dry("Done Aborting an interrupted zfs receive -s: %s"), dst_dataset)
    return True


def _clear_resumable_recv_state_if_necessary(job: Job, dst_dataset: str, stderr: str) -> bool:
    """Deletes leftover ZFS resume token state on the receiving dataset if necessary to continue operations.

    To make resumable ZFS receive a reliable feature, we cope with the following ZFS facts:
    - A failed `zfs receive -s` prohibits the following subsequent operations, until the situation is explicitly resolved
      via a successful subsequent `zfs receive`, or cleared via `zfs receive -A`:
        - `zfs receive` without the resumable receive token (`zfs send -t <token>` is now required)
        - `zfs destroy <snapshot>`
        - `zfs rollback`
    - `zfs send -t` does not support sending more than a single snapshot; e.g. https://github.com/openzfs/zfs/issues/16764
    - A stale receive token prohibits subsequent `zfs send -t` if not handled (meanwhile, state changed on src or dst).
    - `zfs receive -A` fails if the receiving dataset has no ZFS resume token (anymore).
    """

    # No i18n needed here. OpenZFS ships no translation catalogs, so gettext falls back to English msgids and locale settings
    # have no effect. If translations ever appear, revisit this or inject LC_ALL=C.

    # "cannot resume send: 'wb_src/tmp/src@s1' is no longer the same snapshot used in the initial send"
    # "cannot resume send: 'wb_src/tmp/src@s1' used in the initial send no longer exists"
    # "cannot resume send: incremental source 0xa000000000000000 no longer exists"
    if "cannot resume send" in stderr and (
        "is no longer the same snapshot used in the initial send" in stderr
        or "used in the initial send no longer exists" in stderr
        or re.search(r"incremental source [0-9a-fx]+ no longer exists", stderr)
    ):
        return _clear_resumable_recv_state(job, dst_dataset)

    # "cannot receive resume stream: incompatible embedded data stream feature with encrypted receive."
    #     see https://github.com/openzfs/zfs/issues/12480
    # 'cannot receive new filesystem stream: destination xx contains partially-complete state from "zfs receive -s"'
    #     this indicates that --no-resume-recv detects that dst contains a previously interrupted recv -s
    elif "cannot receive" in stderr and (
        "cannot receive resume stream: incompatible embedded data stream feature with encrypted receive" in stderr
        or 'contains partially-complete state from "zfs receive -s"' in stderr
    ):
        return _clear_resumable_recv_state(job, dst_dataset)

    elif (  # this signals normal behavior on interrupt of 'zfs receive -s' if running without --no-resume-recv
        "cannot receive new filesystem stream: checksum mismatch or incomplete stream" in stderr
        and "Partially received snapshot is saved" in stderr
    ):
        return True

    # "cannot destroy 'wb_dest/tmp/dst@s1': snapshot has dependent clones ... use '-R' to destroy the following
    # datasets: wb_dest/tmp/dst/%recv" # see https://github.com/openzfs/zfs/issues/10439#issuecomment-642774560
    # This msg indicates a failed 'zfs destroy' via --delete-dst-snapshots. This "clone" is caused by a previously
    # interrupted 'zfs receive -s'. The fix used here is to delete the partially received state of said
    # 'zfs receive -s' via 'zfs receive -A', followed by an automatic retry, which will now succeed to delete the
    # snapshot without user intervention.
    elif (
        "cannot destroy" in stderr
        and "snapshot has dependent clone" in stderr
        and "use '-R' to destroy the following dataset" in stderr
        and f"\n{dst_dataset}/%recv\n" in stderr
    ):
        return _clear_resumable_recv_state(job, dst_dataset)

    # Same cause as above, except that this error can occur during 'zfs rollback'
    # Also see https://github.com/openzfs/zfs/blob/master/cmd/zfs/zfs_main.c
    elif (
        "cannot rollback to" in stderr
        and "clones of previous snapshots exist" in stderr
        and "use '-R' to force deletion of the following clones and dependents" in stderr
        and f"\n{dst_dataset}/%recv\n" in stderr
    ):
        return _clear_resumable_recv_state(job, dst_dataset)

    return False


def _recv_resume_token(job: Job, dst_dataset: str) -> tuple[str | None, list[str], list[str]]:
    """Gets recv_resume_token ZFS property from dst_dataset and returns corresponding opts to use for send+recv."""
    p, log = job.params, job.params.log
    if not p.resume_recv:
        return None, [], []
    warning: str | None = None
    if not is_zpool_feature_enabled_or_active(p, p.dst, "feature@extensible_dataset"):
        warning = "not available on destination dataset"
    elif not p.is_program_available(ZFS_VERSION_IS_AT_LEAST_2_1_0, "dst"):
        warning = "unreliable as zfs version is too old"  # e.g. zfs-0.8.3 "internal error: Unknown error 1040"
    if warning:
        log.warning(f"ZFS receive resume feature is {warning}. Falling back to --no-resume-recv: %s", dst_dataset)
        return None, [], []
    recv_resume_token: str | None = None
    send_resume_opts: list[str] = []
    if job.dst_dataset_exists[dst_dataset]:
        cmd: list[str] = p.split_args(
            f"{p.zfs_program} get -Hp -o value -s none", POSIX_END_OF_OPTIONS, "receive_resume_token", dst_dataset
        )
        job.maybe_inject_delete(p.dst, dataset=dst_dataset, delete_trigger="zfs_get_recv_resume_token")
        try:
            recv_resume_token = job.run_ssh_command(p.dst, LOG_TRACE, cmd=cmd).rstrip()
        except (subprocess.CalledProcessError, UnicodeDecodeError) as e:
            raise RetryableError(display_msg="zfs get receive_resume_token") from e
        if recv_resume_token == "-" or not recv_resume_token:  # noqa: S105
            recv_resume_token = None
        else:
            send_resume_opts += ["-n"] if p.dry_run_no_send else []
            send_resume_opts += ["-t", recv_resume_token]
    recv_resume_opts = ["-s"]
    return recv_resume_token, send_resume_opts, recv_resume_opts


def _decode_resume_token(
    job: Job, recv_resume_token: str, src_dataset: str, dst_dataset: str, included_src_guids: Mapping[str, str]
) -> str:
    """Return the token's source snapshot after validating identity, GUID/name and effective raw mode."""
    p, log = job.params, job.params.log
    decode_cmd: list[str] = p.split_args(f"{p.src.sudo} {p.zfs_program} send -n -v -t", recv_resume_token)
    try:
        decoded_resume_token: str = job.run_ssh_command(p.src, LOG_DEBUG, cmd=decode_cmd)
    except (subprocess.CalledProcessError, UnicodeDecodeError) as e:
        stderr: str = stderr_to_str(e.stderr) if isinstance(e, subprocess.CalledProcessError) else ""
        retry_immediately_once: bool = _clear_resumable_recv_state_if_necessary(job, dst_dataset, stderr)
        # op isn't idempotent so retries regather current state from the start of replicate_dataset()
        raise RetryableError(display_msg="zfs send -t", retry_immediately_once=retry_immediately_once) from e

    name_match: re.Match[str] | None = re.search(r"(?m)^\s+toname\s=\s(.+)$", decoded_resume_token)
    guid_match: re.Match[str] | None = re.search(r"(?m)^\s+toguid\s=\s(.+)$", decoded_resume_token)
    rawok_match: re.Match[str] | None = re.search(r"(?m)^\s+rawok\s=", decoded_resume_token)
    assert name_match is not None and guid_match is not None, f"Cannot parse {recv_resume_token}, {decoded_resume_token}"
    decoded_src_snapshot: str = name_match.group(1)
    decoded_src_guid: str = str(int(guid_match.group(1).strip(), base=16))
    log.log(LOG_TRACE, f"decoded recv_resume_token src snapshot: {decoded_src_snapshot}, guid: {decoded_src_guid}")
    assert "@" in decoded_src_snapshot, decoded_src_snapshot
    decoded_src_dataset, decoded_src_tag = decoded_src_snapshot.split("@", 1)
    assert decoded_src_tag
    if decoded_src_dataset != src_dataset:
        _clear_resumable_recv_state(job, dst_dataset)
        msg = "because zfs receive resume token is stale"
        raise RetryableError(display_msg=msg, retry_immediately_once=True) from RuntimeError(msg)
    if included_src_guids.get(decoded_src_guid) != decoded_src_snapshot:
        _clear_resumable_recv_state(job, dst_dataset)
        msg = "because zfs receive resume token does not match a selected source snapshot GUID and name"
        raise RetryableError(display_msg=msg, retry_immediately_once=True) from RuntimeError(msg)

    is_raw_token: bool = bool(rawok_match)
    is_raw_send: bool = any(opt in p.zfs_send_program_opt_names for opt in ("--raw", "-w"))
    is_raw_mode_conflict: bool = is_raw_token != is_raw_send
    if is_raw_mode_conflict and not is_raw_token:
        # `--raw` does not produce a raw stream for an unencrypted source, so a token without `rawok` remains compatible.
        cmd: list[str] = p.split_args(
            f"{p.zfs_program} get -Hp -o value -s none", POSIX_END_OF_OPTIONS, "encryptionroot", src_dataset
        )
        encryptionroot: str = (job.try_ssh_command(p.src, LOG_TRACE, cmd=cmd, exists=False) or "").rstrip("\n")
        assert encryptionroot
        is_raw_mode_conflict = encryptionroot != "-"  # encryptionroot != "-" indicates an encrypted dataset
    if is_raw_mode_conflict:
        _clear_resumable_recv_state(job, dst_dataset)
        if p.dry_run:
            die("Cannot clear the ZFS receive resume token because --dryrun never modifies state.")
        msg = f"as zfs receive resume token raw mode conflicts with --zfs-send-program-opts: {p.curr_zfs_send_program_opts}"
        raise RetryableError(display_msg=msg, retry_immediately_once=True) from RuntimeError(msg)
    return decoded_src_snapshot


def _mbuffer_cmd(p: Params, loc: str, recordsize: int) -> str:
    """Use mbuffer in the network pipe between 'zfs send' and 'zfs receive' to smooth out the rate of data flow and prevent
    bottlenecks caused by network latency or speed fluctuation."""
    mbuffer_program_opts: list[str] = [p.mbuffer_program, "-q", "-s", str(max(recordsize, 2 * 1024 * 1024))]

    # Without -m, mbuffer would use its default block count of ~1024 blocks * 2 MB (from -s) for a total of 2 GB; too high.
    # Thus, we inject -m 128M as a much more reasonable default, which the user can override because the last -m wins.
    mbuffer_program_opts += MBUFFER_PROGRAM_OPTS_DEFAULT
    mbuffer_program_opts += p.mbuffer_program_opts

    if (platform.system() == "FreeBSD" or p.available_programs.get(loc, {}).get("os") == "FreeBSD") and not any(
        opt.startswith("-W") for opt in p.mbuffer_program_opts
    ):
        # workaround to prevent deadlock due to spurious mbuffer race on FreeBSD's bidirectional stderr pipe
        mbuffer_program_opts += ["-W300"]  # trigger timeout when I/O activity has stalled for > N seconds, then retry

    if p.bwlimit:
        mbuffer_program_opts += ["-R" if loc == "src" else "-r", p.bwlimit.upper()]
    return shlex.join(mbuffer_program_opts)


def _compress_cmd(p: Params) -> str:
    """Use compression (e.g. zstd) in the network pipe between 'zfs send' and 'zfs receive' to reduce network bottlenecks."""
    return shlex.join((p.compression_program, "-c") + p.compression_program_opts)


def _decompress_cmd(p: Params) -> str:
    """Formats the decompression half of an enabled compression pair."""
    return shlex.join((p.compression_program, "-dc"))


_WORKER_THREAD_NUMBER_REGEX: Final[re.Pattern[str]] = re.compile(r"ThreadPoolExecutor-\d+_(\d+)")


def _pv_cmd(job: Job, size_estimate_bytes: int, size_estimate_human: str, disable_progress_bar: bool = False) -> str:
    """`pv` monitors the progress of data transfer from 'zfs send' to 'zfs receive'; Progress can be viewed via
    `tail -f $pv_log_file` aka `tail -f ~/bzfs-logs/current/current.pv` or similar."""
    p = job.params
    size: str = f"--size={size_estimate_bytes}"
    if disable_progress_bar or p.no_estimate_send_size:
        size = ""
    pv_log_file: str = p.log_params.pv_log_file
    thread_name: str = threading.current_thread().name
    if match := _WORKER_THREAD_NUMBER_REGEX.fullmatch(thread_name):
        worker = int(match.group(1))
        if worker > 0:
            pv_log_file += PV_FILE_THREAD_SEPARATOR + f"{worker:04}"
    if job.is_first_replication_task.get_and_set(False):
        if not p.log_params.quiet:
            job.progress_reporter.start()
        job.replication_start_time_nanos = time.monotonic_ns()
    if not p.log_params.quiet:
        with open_nofollow(pv_log_file, mode="a", encoding="utf-8", perm=FILE_PERMISSIONS) as fd:
            fd.write("\n")  # mark start of new stream so ProgressReporter can reliably reset bytes_in_flight
        job.progress_reporter.enqueue_pv_log_file(pv_log_file)
    pv_program_opts: list[str] = [p.pv_program, *p.pv_program_opts]
    if job.progress_update_intervals is not None:  # for testing
        pv_program_opts += [f"--interval={job.progress_update_intervals[0]}"]
    pv_program_opts += ["--force", f"--name={size_estimate_human}"]
    pv_program_opts += [size] if size else []
    return f"LC_ALL=C {shlex.join(pv_program_opts)} 2>> {shlex.quote(pv_log_file)}"


def is_inconsistent(job: Job, remote: Remote, dataset: str) -> bool:
    """Returns the `inconsistent` ZFS property of the given dataset."""
    p = job.params
    cmd: list[str] = p.split_args(
        f"{p.zfs_program} list -t filesystem,volume -Hp -o inconsistent", POSIX_END_OF_OPTIONS, dataset
    )
    try:
        return job.run_ssh_command(remote, LOG_TRACE, cmd=cmd).rstrip() != "0"
    except (subprocess.CalledProcessError, UnicodeDecodeError) as e:
        raise RetryableError(display_msg="zfs list -o inconsistent") from e


def delete_snapshots(job: Job, remote: Remote, dataset: str, snapshot_tags: list[str]) -> None:
    """Deletes snapshots in manageable batches on the specified remote."""
    if len(snapshot_tags) == 0:
        return
    p, log = job.params, job.params.log
    log.info(p.dry(f"Deleting {len(snapshot_tags)} snapshots within %s: %s"), dataset, snapshot_tags)
    # delete snapshots in batches without creating a command line that's too big for the OS to handle
    run_ssh_cmd_batched(
        job,
        remote,
        _delete_snapshot_cmd(p, remote, dataset + "@"),
        snapshot_tags,
        lambda batch: _delete_snapshot(job, remote, dataset, dataset + "@" + ",".join(batch)),
        max_batch_items=job.params.max_snapshots_per_minibatch_on_delete_snaps,
        sep=",",
    )


def _delete_snapshot(job: Job, r: Remote, dataset: str, snapshots_to_delete: str) -> None:
    """Runs zfs destroy for a comma-separated snapshot list."""
    p = job.params
    cmd: list[str] = _delete_snapshot_cmd(p, r, snapshots_to_delete)
    is_dry: bool = False  # False is safe because we're using the 'zfs destroy -n' flag
    try:
        job.maybe_inject_error(cmd=cmd, error_trigger="zfs_delete_snapshot")
        job.run_ssh_command(r, LOG_DEBUG, is_dry=is_dry, print_stdout=True, cmd=cmd)
    except (subprocess.CalledProcessError, UnicodeDecodeError) as e:
        stderr: str = stderr_to_str(e.stderr) if isinstance(e, subprocess.CalledProcessError) else ""
        retry_immediately_once: bool = _clear_resumable_recv_state_if_necessary(job, dataset, stderr)
        # op isn't idempotent so retries regather current state from the start of delete_destination_snapshots() or similar
        raise RetryableError(display_msg="zfs destroy snapshot", retry_immediately_once=retry_immediately_once) from e


def _delete_snapshot_cmd(p: Params, r: Remote, snapshots_to_delete: str) -> list[str]:
    """Builds zfs destroy command for given snapshots."""
    return p.split_args(
        f"{r.sudo} {p.zfs_program} destroy",
        p.force_hard,
        p.verbose_destroy,
        p.dry_run_destroy,
        POSIX_END_OF_OPTIONS,
        snapshots_to_delete,
    )


def delete_bookmarks(job: Job, remote: Remote, dataset: str, snapshot_tags: list[str], loglevel: int = logging.INFO) -> None:
    """Removes bookmarks individually since zfs lacks batch deletion."""
    if len(snapshot_tags) == 0:
        return
    # Unfortunately ZFS has no syntax yet to delete multiple bookmarks in a single CLI invocation
    p, log = job.params, job.params.log
    log.log(
        loglevel,
        p.dry(f"Deleting {len(snapshot_tags)} bookmarks within %s: %s"),
        dataset,
        dataset + "#" + ",".join(snapshot_tags),
    )
    cmd: list[str] = p.split_args(f"{remote.sudo} {p.zfs_program} destroy", POSIX_END_OF_OPTIONS)
    run_ssh_cmd_parallel(
        job,
        remote,
        [(cmd, (f"{dataset}#{snapshot_tag}" for snapshot_tag in snapshot_tags))],
        lambda _cmd, batch: job.try_ssh_command(remote, LOG_DEBUG, is_dry=p.dry_run, print_stdout=True, cmd=_cmd + batch),
        max_batch_items=1,
    )


def delete_datasets(job: Job, remote: Remote, datasets: Iterable[str]) -> None:
    """Deletes the given datasets via zfs destroy -r on the given remote."""
    # Impl is batch optimized to minimize CLI + network roundtrips: only need to run zfs destroy if previously
    # destroyed dataset (within sorted datasets) is not a prefix (aka ancestor) of current dataset
    p, log = job.params, job.params.log
    last_deleted_dataset: str = DONT_SKIP_DATASET
    for dataset in sort_datasets(datasets):
        if is_descendant(dataset, of_root_dataset=last_deleted_dataset):
            continue
        log.info(p.dry("Deleting dataset tree: %s"), f"{dataset} ...")
        cmd: list[str] = p.split_args(
            f"{remote.sudo} {p.zfs_program} destroy -r {p.force_unmount} {p.force_hard} {p.verbose_destroy}",
            p.dry_run_destroy,
            POSIX_END_OF_OPTIONS,
            dataset,
        )
        is_dry: bool = False  # False is safe because we're using the 'zfs destroy -n' flag
        job.run_ssh_command(remote, LOG_DEBUG, is_dry=is_dry, print_stdout=True, cmd=cmd)
        last_deleted_dataset = dataset


def _create_zfs_filesystem(job: Job, filesystem: str) -> None:
    """Creates destination filesystem hierarchies without mounting them."""
    # zfs create -p -u $filesystem
    # To ensure the filesystems that we create do not get mounted, we apply a separate 'zfs create -p -u'
    # invocation for each non-existing ancestor. This is because a single 'zfs create -p -u' applies the '-u'
    # part only to the immediate filesystem, rather than to the not-yet existing ancestors.
    p = job.params
    parent: str = ""
    no_mount: str = "-u" if p.is_program_available(ZFS_VERSION_IS_AT_LEAST_2_1_0, "dst") else ""
    for component in filesystem.split("/"):
        parent += component
        if not job.dst_dataset_exists[parent]:
            cmd: list[str] = p.split_args(f"{p.dst.sudo} {p.zfs_program} create -p", no_mount, POSIX_END_OF_OPTIONS, parent)
            try:
                job.maybe_inject_error(cmd=cmd, error_trigger="zfs_create_filesystem")
                job.run_ssh_command(p.dst, LOG_DEBUG, is_dry=p.dry_run, print_stdout=True, cmd=cmd)
            except (subprocess.CalledProcessError, UnicodeDecodeError) as e:
                # ignore harmless error caused by 'zfs create' without the -u flag, or by dataset already existing
                stderr: str = stderr_to_str(e.stderr) if isinstance(e, subprocess.CalledProcessError) else ""
                is_harmless: bool = (
                    "filesystem successfully created, but it may only be mounted by root" in stderr
                    or "filesystem successfully created, but not mounted" in stderr  # SolarisZFS
                    or "dataset already exists" in stderr
                    or "filesystem already exists" in stderr  # SolarisZFS?
                )
                if not is_harmless:
                    raise RetryableError(display_msg="zfs create") from e
            if not p.dry_run:
                job.dst_dataset_exists[parent] = True
        parent += "/"


def _create_zfs_bookmarks(
    job: Job, remote: Remote, snapshots: list[str], bookmarks: list[str], *, expected_guids: list[str]
) -> None:
    """Creates bookmarks with the given names for the given snapshots (or bookmarks), using the 'zfs bookmark' CLI;
    accepts an existing target bookmark only when its GUID matches the expected GUID."""
    # Unfortunately ZFS has no syntax yet to create multiple bookmarks in a single CLI invocation
    p = job.params
    assert len(snapshots) == len(bookmarks)
    assert len(snapshots) == len(expected_guids)
    bookmark_dict: dict[str, tuple[str, str]] = {}
    for i, snapshot in enumerate(snapshots):
        bookmark_dict[snapshot] = (bookmarks[i], expected_guids[i])
    assert len(snapshots) == len(bookmark_dict)

    def _create_zfs_bookmark(cmd: list[str]) -> None:
        snapshot = cmd[-1]
        bookmark, expected_guid = bookmark_dict[snapshot]
        try:
            job.run_ssh_command(remote, LOG_DEBUG, is_dry=p.dry_run, print_stderr=False, cmd=cmd + [bookmark])
        except (subprocess.CalledProcessError, UnicodeDecodeError) as e:
            stderr: str = stderr_to_str(e.stderr) if isinstance(e, subprocess.CalledProcessError) else ""
            if ": bookmark exists" in stderr:
                # verify value of actual bookmark GUID is as expected
                query_cmd: list[str] = p.split_args(
                    f"{p.zfs_program} list -t bookmark -Hp -o guid", POSIX_END_OF_OPTIONS, bookmark
                )
                try:
                    job.maybe_inject_error(cmd=query_cmd, error_trigger="zfs_list_bookmark_guid")
                    actual_guid: str = job.run_ssh_command(remote, LOG_DEBUG, cmd=query_cmd).rstrip()
                except (subprocess.CalledProcessError, UnicodeDecodeError) as query_error:
                    raise RetryableError(display_msg="zfs list -t bookmark") from query_error
                if actual_guid == expected_guid:
                    return  # harmless
                die(
                    f"Conflict: Cannot create bookmark {bookmark!r} with expected GUID {expected_guid!r} from {snapshot!r} "
                    f"because the bookmark already exists with a different GUID {actual_guid!r}"
                )
            xprint(p.log, stderr, file=sys.stderr, end="")
            raise RetryableError(display_msg="zfs bookmark") from e

    cmd: list[str] = p.split_args(f"{remote.sudo} {p.zfs_program} bookmark", POSIX_END_OF_OPTIONS)
    run_ssh_cmd_parallel(
        job, remote, [(cmd, snapshots)], lambda _cmd, batch: _create_zfs_bookmark(_cmd + batch), max_batch_items=1
    )


def _estimate_send_size(job: Job, remote: Remote, dst_dataset: str, recv_resume_token: str | None, *items: str) -> int:
    """Estimates num bytes to transfer via 'zfs send -nvP'; Thread-safe."""
    p = job.params
    if p.no_estimate_send_size:
        return 0
    zfs_send_program_opts: list[str] = p.curr_zfs_send_resume_opts if recv_resume_token else p.curr_zfs_send_program_opts
    zfs_send_program_opts = zfs_send_program_opts.copy()
    if not any(opt in p.zfs_send_program_opt_names for opt in ("-v", "--verbose")):
        zfs_send_program_opts += ["-v"]
    zfs_send_program_opts += ["-n", "--parsable"]
    if recv_resume_token:
        zfs_send_program_opts += ["-t", recv_resume_token]
        items = ()
    cmd: list[str] = p.split_args(f"{remote.sudo} {p.zfs_program} send", zfs_send_program_opts, items)
    try:
        lines: str | None = job.try_ssh_command(remote, LOG_TRACE, cmd=cmd)
    except RetryableError as retryable_error:
        assert retryable_error.__cause__ is not None
        if recv_resume_token:
            e = retryable_error.__cause__
            stderr: str = stderr_to_str(getattr(e, "stderr", ""))
            retryable_error.retry_immediately_once = _clear_resumable_recv_state_if_necessary(job, dst_dataset, stderr)
        # op isn't idempotent so retries regather current state from the start of replicate_dataset()
        raise
    if lines is None:
        return 0  # src dataset or snapshot has been deleted by third party
    size: str = lines.splitlines()[-1]
    assert size.startswith("size")
    return int(size[size.index("\t") + 1 :])


def _estimate_send_sizes_in_parallel(
    job: Job,
    r: Remote,
    dst_dataset: str,
    recv_resume_token: str | None,
    steps_todo: list[tuple[str, str, str, list[str]]],
) -> list[int]:
    """Estimates num bytes to transfer for multiple send steps; in parallel to reduce latency."""
    p = job.params
    if p.no_estimate_send_size:
        return [0 for _ in steps_todo]

    def iterator_builder(executor: Executor) -> Iterable[Iterable[Future[int]]]:
        resume_token: str | None = recv_resume_token
        return [
            (
                executor.submit(
                    _estimate_send_size,
                    job,
                    r,
                    dst_dataset,
                    resume_token if i == 0 else None,
                    incr_flag,
                    from_snap,
                    POSIX_END_OF_OPTIONS,
                    to_snap,
                )
                for i, (incr_flag, from_snap, to_snap, _to_snapshots) in enumerate(steps_todo)
            )  # advancing the lazy on-demand Python Generator submits the next task and yields the corresponding Future
        ]

    max_workers: int = min(len(steps_todo), job.max_workers[r.location])
    return list(
        parallel_iterator(
            iterator_builder, max_workers=max_workers, ordered=True, is_terminated=job.termination_event.is_set
        )
    )


def _zfs_set(job: Job, properties: list[str], remote: Remote, dataset: str) -> None:
    """Applies the given property key=value pairs via 'zfs set' CLI to the given dataset on the given remote."""
    p = job.params
    if len(properties) == 0:
        return
    # set properties in batches without creating a command line that's too big for the OS to handle
    cmd: list[str] = p.split_args(f"{remote.sudo} {p.zfs_program} set")
    if p.is_program_available(ZFS_VERSION_IS_AT_LEAST_2_2_0, remote.location):
        cmd.append(POSIX_END_OF_OPTIONS)
    run_ssh_cmd_batched(
        job,
        remote,
        cmd + [dataset],
        properties,
        lambda batch: job.run_ssh_command(
            remote, LOG_DEBUG, is_dry=p.dry_run, print_stdout=True, cmd=cmd + batch + [dataset]
        ),
        max_batch_items=2**29,
    )


def _zfs_get(
    job: Job,
    remote: Remote,
    dataset: str,
    sources: str,
    output_columns: str,
    propnames: str,
    splitlines: bool,
    props_cache: dict[tuple[str, ...], dict[str, str | None]],
    refresh: bool = False,
) -> dict[str, str | None]:
    """Returns the results of 'zfs get' CLI on the given dataset on the given remote."""
    assert dataset
    assert sources
    assert output_columns
    if output_columns == "property":
        assert propnames == "all"
    if not propnames:
        return {}
    p = job.params
    cache_key: tuple[str, ...] = (remote.location, dataset, sources, output_columns, propnames)
    if refresh:
        props_cache.pop(cache_key, None)
    props: dict[str, str | None] | None = props_cache.get(cache_key)
    if props is None:
        cmd: list[str] = p.split_args(
            f"{p.zfs_program} get -Hp -o", output_columns, "-s", sources, POSIX_END_OF_OPTIONS, propnames, dataset
        )
        lines: str = job.run_ssh_command(remote, LOG_TRACE, cmd=cmd)
        is_name_value_pair: bool = "," in output_columns
        requested_propnames: set[str] = set(propnames.split(","))
        props = {}
        # if not splitlines: omit single trailing newline that was appended by 'zfs get' CLI
        assert splitlines or len(lines) == 0 or lines[-1] == "\n"
        for line in lines.splitlines() if splitlines else [lines[0:-1]]:
            if is_name_value_pair:
                propname, propvalue = line.split("\t", 1)
                assert propname in requested_propnames
            else:
                propname, propvalue = line, None
                assert propnames == "all"
            validate_property_name(propname, dataset)
            props[propname] = propvalue
        props_cache[cache_key] = props
    return props


def _incremental_send_steps_wrapper(
    p: Params, src_snapshots: list[str], src_guids: list[str], included_guids: set[str], is_resume: bool
) -> list[tuple[str, str, str, list[str]]]:
    """Returns incremental send steps, optionally converting -I to -i."""
    force_convert_I_to_i: bool = not getenv_bool("no_force_convert_I_to_i", True)  # noqa: N806
    # force_convert_I_to_i == True implies that:
    # Force convert 'zfs send -I' to a series of 'zfs send -i', for example as a workaround for
    # zfs issue https://github.com/openzfs/zfs/issues/16394
    return incremental_send_steps(src_snapshots, src_guids, included_guids, is_resume, force_convert_I_to_i)


def _add_recv_property_options(
    job: Job, full_send: bool, recv_opts: Sequence[str], dataset: str, cache: dict[tuple[str, ...], dict[str, str | None]]
) -> tuple[list[str], list[str]]:
    """Reads the ZFS properties of the given src dataset; Appends zfs recv -o and -x values to a recv_opts copy according to
    CLI params, and returns properties to explicitly set on the dst dataset after 'zfs receive' completes successfully."""
    multiline_props: set[str] = {  # native ZFS properties whose value can contain a newline
        "context",
        "defcontext",
        "fscontext",
        "keylocation",
        "mountpoint",
        "rootcontext",
        "sharenfs",
        "sharesmb",
    }
    is_volume: bool = job.src_properties[dataset].recordsize < 0
    p = job.params
    recv_opts = list(recv_opts)
    set_opts: list[str] = []
    x_names: tuple[str, ...] = p.zfs_recv_x_names
    x_names_set: set[str] = set(x_names)
    ox_names: set[str] = p.zfs_recv_ox_names.copy()
    if p.is_program_available(ZFS_VERSION_IS_AT_LEAST_2_2_0, p.dst.location):
        # workaround for https://github.com/openzfs/zfs/commit/b0269cd8ced242e66afc4fa856d62be29bb5a4ff
        # 'zfs recv -x foo' on zfs < 2.2 errors out if the 'foo' property isn't contained in the send stream
        for propname in x_names:
            recv_opts.append("-x")
            recv_opts.append(propname)
        ox_names.update(x_names)  # union
    for config in [p.zfs_recv_o_config, p.zfs_recv_x_config, p.zfs_set_config]:
        if len(config.include_regexes) == 0:
            continue  # this is the default - it's an instant noop
        if (full_send and "full" in config.targets) or (not full_send and "incremental" in config.targets):
            # 'zfs get' uses newline as record separator and tab as separator between output columns. A ZFS user property
            # (or known multiline native ZFS property) may contain newline and tab characters (indeed anything). Together,
            # this means that there is no reliable way to determine where a record ends and the next record starts when
            # listing multiple arbitrary records in a single 'zfs get' call. Therefore, here we use a separate 'zfs get'
            # call for each ZFS user property and each known multiline native property.
            # TODO: perf: on zfs >= 2.3 use json via zfs get -j to safely merge all zfs gets into one 'zfs get' call
            try:
                props_any = _zfs_get(job, p.src, dataset, config.sources, "property", "all", True, cache)
                props_filtered = filter_properties(p, props_any, config.include_regexes, config.exclude_regexes)
                if config is p.zfs_recv_x_config:
                    props: dict[str, str | None] = props_filtered
                else:
                    user_propnames: list[str] = [name for name in props_filtered if ":" in name or name in multiline_props]
                    sys_propnames = ",".join(name for name in props_filtered if not (":" in name or name in multiline_props))
                    output_columns = "property,value"
                    props = dict(_zfs_get(job, p.src, dataset, config.sources, output_columns, sys_propnames, True, cache))
                    for propnames in user_propnames:
                        props.update(_zfs_get(job, p.src, dataset, config.sources, output_columns, propnames, False, cache))
            except (subprocess.CalledProcessError, UnicodeDecodeError) as e:
                raise RetryableError(display_msg="zfs get") from e
            for propname in sorted(props.keys()):
                if config is p.zfs_recv_o_config:
                    if not (propname in ox_names or propname in x_names_set):
                        recv_opts.append("-o")
                        recv_opts.append(f"{propname}={props[propname]}")
                        ox_names.add(propname)
                elif config is p.zfs_recv_x_config:
                    if propname not in ox_names:
                        recv_opts.append("-x")
                        recv_opts.append(propname)
                        ox_names.add(propname)
                else:
                    assert config is p.zfs_set_config
                    if propname not in p.preserve_properties:
                        set_opts.append(f"{propname}={props[propname]}")
    recv_opts = _sanitize_recv_opts_for_dataset_type(recv_opts, is_volume=is_volume)
    return recv_opts, set_opts


_ZFS_RECV_PROPS_REJECTED_ON_ANY_DATASET: Final[frozenset[str]] = frozenset(
    ["casesensitivity", "normalization", "utf8only", "volblocksize", "volsize"]
)
_ZFS_RECV_PROPS_REJECTED_ON_FILESYSTEM: Final[Mapping[str, frozenset[str]]] = {
    "-x": _ZFS_RECV_PROPS_REJECTED_ON_ANY_DATASET,
    "-o": _ZFS_RECV_PROPS_REJECTED_ON_ANY_DATASET,
}
_ZFS_RECV_PROPS_REJECTED_ON_ZVOL: Final[Mapping[str, frozenset[str]]] = {
    "-x": _ZFS_RECV_PROPS_REJECTED_ON_ANY_DATASET,
    "-o": frozenset(
        {
            # see https://github.com/openzfs/zfs/blob/master/module/zcommon/zfs_prop.c
            "aclinherit",
            "aclmode",
            "acltype",
            "atime",
            "canmount",
            "devices",
            "mountpoint",
            "overlay",
            "recordsize",
            "relatime",
            "sharenfs",
            "sharesmb",
            "snapdir",
            "xattr",
        }.union(_ZFS_RECV_PROPS_REJECTED_ON_ANY_DATASET)
    ),
}


def _sanitize_recv_opts_for_dataset_type(recv_opts: list[str], *, is_volume: bool) -> list[str]:
    """Drops `zfs receive` `-o/-x` properties that `zfs receive` rejects as an error for this dataset type. Keeps properties
    for which `zfs receive` emits only (harmless) warnings.

    For example:
    drop -o canmount=<value> on zvols
    drop -o recordsize=<value> on zvols
    drop -o mountpoint=<value> on zvols
    drop -o/-x casesensitivity on zvols and filesystems
    drop -o/-x volsize on zvols and filesystems
    keep -o/-x volmode on zvols and filesystems
    """
    if is_volume:
        inapplicable_props_dict = _ZFS_RECV_PROPS_REJECTED_ON_ZVOL
    else:
        inapplicable_props_dict = _ZFS_RECV_PROPS_REJECTED_ON_FILESYSTEM

    results: list[str] = []
    i = 0
    while i < len(recv_opts):
        opt: str = recv_opts[i]
        i += 1
        inapplicable_props: frozenset[str] | None = inapplicable_props_dict.get(opt)
        if inapplicable_props is None or i >= len(recv_opts):
            results.append(opt)
            continue
        arg: str = recv_opts[i]
        i += 1
        propname: str = arg.split("=", 1)[0] if opt == "-o" else arg
        if propname not in inapplicable_props:  # retain this property on this dataset type
            results.append(opt)
            results.append(arg)
    return results


def _check_zfs_dataset_busy(job: Job, remote: Remote, dataset: str, busy_if_send: bool = True) -> bool:
    """Decline to start a state changing ZFS operation that is, although harmless, likely to collide with another currently
    running process. Instead, retry the operation later, after some delay. For example, decline to start a 'zfs receive' into
    a destination dataset if another process is already running another 'zfs receive' into the same destination dataset, as
    ZFS would reject any such attempt. However, it's actually fine to run an incremental 'zfs receive' into a dataset in
    parallel with a 'zfs send' out of the very same dataset. This also helps daisy chain use cases where A replicates to B,
    and B replicates to C.

    _check_zfs_dataset_busy() offers no guarantees, it merely proactively avoids likely collisions. In other words, even if
    the process check below passes there is no guarantee that the destination dataset won't be busy by the time we actually
    execute the 'zfs send' operation. In such an event ZFS will reject the operation, we'll detect that, and we'll simply
    auto-retry, after some delay. _check_zfs_dataset_busy() can be disabled via --ps-program=-.

    TLDR: As is common for long-running operations in distributed systems, we use coordination-free optimistic concurrency
    control where the parties simply retry on collision detection (rather than coordinate concurrency via a remote lock
    server).
    """
    p, log = job.params, job.params.log
    if not p.is_program_available("ps", remote.location):
        return True
    cmd: list[str] = p.split_args(f"{p.ps_program} -Ao args")
    procs: list[str] = (job.try_ssh_command(remote, LOG_TRACE, cmd=cmd) or "").splitlines()
    if job.inject_params.get("is_zfs_dataset_busy", False):
        procs += ["sudo -n zfs receive -u -o foo:bar=/baz " + dataset]  # for unit testing only
    if not _is_zfs_dataset_busy(procs, dataset, busy_if_send=busy_if_send, check_proctitle=p.zfs_send_has_proctitle):
        return True
    op: str = "zfs {receive" + ("|send" if busy_if_send else "") + "} operation"
    try:
        die(f"Cannot continue now: Destination is already busy with {op} from another process: {dataset}")
    except SystemExit as e:
        log.warning("%s", e)
        raise RetryableError("dst currently busy with zfs mutation op", display_msg="replication") from e


_ZFS_DATASET_BUSY_PREFIX: Final[str] = r"(([^ ]*?/)?(sudo|doas)( +-n)? +)?([^ ]*?/)?zfs (receive|recv"
_ZFS_DATASET_BUSY_IF_MODS: Final[re.Pattern[str]] = re.compile((_ZFS_DATASET_BUSY_PREFIX + ") .*").replace("(", "(?:"))
_ZFS_DATASET_BUSY_IF_SEND: Final[re.Pattern[str]] = re.compile((_ZFS_DATASET_BUSY_PREFIX + "|send) .*").replace("(", "(?:"))
_ZFS_SEND_WITH_PROCTITLE: Final[re.Pattern[str]] = re.compile(r"zfs: sending ([^@()\r\n]+)(?:@| \()")


def _is_zfs_dataset_busy(procs: list[str], dataset: str, busy_if_send: bool, check_proctitle: bool) -> bool:
    """Checks if any process list entry indicates ZFS activity on dataset."""
    check_proctitle = check_proctitle and busy_if_send
    regex: re.Pattern[str] = _ZFS_DATASET_BUSY_IF_SEND if busy_if_send else _ZFS_DATASET_BUSY_IF_MODS
    suffix: str = " " + dataset
    infix: str = " " + dataset + "@"
    for proc in procs:
        if (proc.endswith(suffix) or infix in proc) and regex.fullmatch(proc):
            return True
        if check_proctitle and (match := _ZFS_SEND_WITH_PROCTITLE.match(proc)) and match.group(1) == dataset:
            return True
    return False


#############################################################################
_TMP_BOOKMARK_PREFIX: Final[str] = ".TMPBZFS."
_TMP_BOOKMARK_HASH_PREFIX: Final[str] = "#" + _TMP_BOOKMARK_PREFIX


def is_tmp_bookmark(bookmark: str) -> bool:
    """Returns whether the given name is a temporary bookmark (from the reserved namespace)."""
    return _TMP_BOOKMARK_HASH_PREFIX in bookmark


@final
class _Continuity:
    """Guarantees that a ZFS snapshot can be safely deleted after it has been successfully replicated because we can use a ZFS
    bookmark as a common base to continue incremental ZFS replication. This continuity guarantee exists even if the bzfs
    process is killed after `zfs send/receive` succeeds but before the post-replication bookmark creation step runs.

    The mechanism works as follows: Before replication starts it creates a temporary bookmark for each snapshot that is about
    to be replicated. After replication succeeds it promotes (renames) the tmp bookmark to a finalized bookmark. Both the
    temporary bookmark as well as the finalized bookmark will be used as a source for incremental ZFS replication. The
    mechanism also garbage collects obsolete temporary bookmarks as necessary.

    There is no need to eagerly promote/gc on the "already up-to-date" branch (e.g. on retry) as promote/gc is merely
    slightly delayed until the next successful replication run.

    Name of tmp bookmark = .TMPBZFS.<snapshot_name>.<compact_snapshot_guid>.<dst_dataset_id>
    where <snapshot_name> is the part after the '@', and
    where <dst_dataset_id> is the compact ZFS GUID of the destination pool followed by a dot followed by a 11-character base64
    SHA-256 prefix of the full destination dataset name.
    The compact form of a ZFS GUID uses a base64 representation instead of a decimal representation.
    Example tmp bookmark for snapshot "bzfs_us-west_2024-11-06_08:30:05_hourly":
    ".TMPBZFS.bzfs_us-west_2024-11-06_08:30:05_hourly.ADgurPHaj8k.AAAfaLnRWNQ.mjKQwJEMnjk"

    Name of finalized bookmark = same name as its corresponding snapshot except also contains <snapshot_guid> for uniqueness;
    it appends the <snapshot_guid> to a suffixless <snapshot_name> or inserts <snapshot_guid> before the last suffix.
    Example finalized bookmark for snapshot "bzfs_us-west_2024-11-06_08:30:05_hourly":
    "bzfs_us-west_2024-11-06_08:30:05_15813919022682057_hourly"

    Note that ZFS guarantees that a ZFS snapshot and its ZFS bookmarks always have the same GUID.

    The bookmark namespace starting with ".TMPBZFS." is reserved for internal use. Tmp bookmarks are auto-hidden from other
    bzfs operations, e.g. hidden from --delete-dst-snapshots=bookmarks and --compare-snapshot-lists.
    """

    def __init__(
        self,
        p: Params,
        src_dataset: str,
        dst_dataset: str,
        raw_src_snapshots_with_guids: list[str],
        dst_snapshots_with_guids: list[str],
    ) -> None:
        assert src_dataset
        assert dst_dataset
        self._src_dataset: Final[str] = src_dataset
        dst_pool_guid: str = p.zpool_features[p.dst.location][p.dst.pool].get(POOL_GUID, "")
        if not dst_pool_guid:
            die(
                "Cannot create bookmarks to guarantee continuity because the destination zpool GUID could not be detected "
                f"for {p.dst.pool!r}. Ensure --zpool-program is enabled and 'zpool' CLI is available on the destination "
                "host. Alternatively, consider using --create-bookmarks=none."
            )
        self._dst_dataset_id: Final[str] = (
            self._compact_guid(dst_pool_guid) + "." + self._b64escape(sha256_urlsafe_base64(dst_dataset)[:11])
        )
        tmp_suffix: str = f".{self._dst_dataset_id}"
        self._dst_snapshot_guids: Final[set[str]] = {
            guid for guid, name in (line.split("\t") for line in dst_snapshots_with_guids) if "@" in name
        }
        raw_src_snapshots_components: list[tuple[str, str, bool, bool, bool]] = [
            (name, guid, "@" in name, "#" in name, is_tmp_bookmark(name))
            for guid, name in (line.split("\t") for line in raw_src_snapshots_with_guids)
        ]
        self._src_snapshots: Final[Mapping[str, str]] = {
            name: guid
            for name, guid, is_snapshot, _is_bookmark, _is_tmp_bookmark in raw_src_snapshots_components
            if is_snapshot
        }
        self._tmp_src_bookmarks: Final[dict[str, str]] = {
            name: guid
            for name, guid, _is_snapshot, is_bookmark, is_tmp_bookmark in raw_src_snapshots_components
            if is_bookmark and is_tmp_bookmark and name.endswith(tmp_suffix)
        }
        self._finalized_src_bookmarks: Final[dict[str, str]] = {
            name: guid
            for name, guid, _is_snapshot, is_bookmark, is_tmp_bookmark in raw_src_snapshots_components
            if is_bookmark and not is_tmp_bookmark
        }

    def _tmp_bookmark_name_and_guid(self, snapshot: str) -> tuple[str, str]:
        """Returns the name and GUID of the tmp bookmark for the given src snapshot."""
        dataset, snapshot_name = snapshot.split("@")
        assert dataset == self._src_dataset
        assert snapshot_name
        snapshot_guid: str = self._src_snapshots[snapshot]
        tbm = f"{dataset}#{_TMP_BOOKMARK_PREFIX}{snapshot_name}.{self._compact_guid(snapshot_guid)}.{self._dst_dataset_id}"
        return tbm, snapshot_guid

    def _finalized_bookmark_name(self, tmp_bookmark: str) -> str:
        """Returns the name of the final bookmark corresponding to the given tmp bookmark."""
        assert is_tmp_bookmark(tmp_bookmark), tmp_bookmark
        dataset, tag = tmp_bookmark.split("#")
        assert dataset == self._src_dataset
        assert tag
        prefix_and_snapshot_name, compact_snapshot_guid, _, _ = tag.rsplit(".", 3)
        assert prefix_and_snapshot_name.startswith(_TMP_BOOKMARK_PREFIX), (prefix_and_snapshot_name, tmp_bookmark)
        snapshot_name = prefix_and_snapshot_name.removeprefix(_TMP_BOOKMARK_PREFIX)  # bzfs_us-west_2024-11-06_08:30:05_daily
        snapshot_guid: str = self._decimal_guid(compact_snapshot_guid)
        if "_" in snapshot_name:  # standard name
            prefix, suffix = snapshot_name.rsplit("_", 1)
            fbm = f"{dataset}#{prefix}_{snapshot_guid}_{suffix}"  # bzfs_us-west_2024-11-06_08:30:05_15832610720350849_hourly
        else:  # non-standard name; e.g. "foo" -> "foo_15832610720350849"
            fbm = f"{dataset}#{snapshot_name}_{snapshot_guid}"
        return fbm

    def create_tmp_bookmarks(self, job: Job, src: Remote, snapshots: list[str]) -> None:
        """Adds tmp bookmarks corresponding to the given src snapshots."""
        bookmarks: dict[str, str] = dict(self._tmp_bookmark_name_and_guid(snapshot) for snapshot in snapshots)
        _create_zfs_bookmarks(job, src, snapshots, list(bookmarks.keys()), expected_guids=list(bookmarks.values()))
        for name, guid in bookmarks.items():
            self._tmp_src_bookmarks[name] = guid

    def mark_snapshots_as_replicated(self, snapshots: list[str]) -> None:
        """Records that the given src snapshots have been successfully replicated to the destination dataset."""
        for snapshot in snapshots:
            snapshot_guid: str = self._src_snapshots[snapshot]
            self._dst_snapshot_guids.add(snapshot_guid)

    def promote_and_gc_bookmarks(self, job: Job, src: Remote) -> None:
        """
        For each tmp bookmark that targets the given destination dataset:
            Promote aka copy it into a finalized bookmark if a snapshot with the tmp bookmark GUID exists in the dst dataset,
            and a corresponding finalized bookmark with the same GUID does not yet exist.
        For each tmp bookmark that targets the given destination dataset:
            Delete it if a snapshot with the tmp bookmark GUID does not exist in the destination dataset,
            or if a corresponding finalized bookmark with the same GUID already exists.
        """
        tmp_bookmarks_to_delete: list[str] = []
        promote_bookmarks: list[tuple[str, str, str]] = []
        for tmp_bookmark_name, tmp_bookmark_guid in self._tmp_src_bookmarks.items():
            assert tmp_bookmark_name
            assert tmp_bookmark_guid
            if tmp_bookmark_guid in self._dst_snapshot_guids:
                finalized_bookmark_name: str = self._finalized_bookmark_name(tmp_bookmark_name)
                finalized_guid: str | None = self._finalized_src_bookmarks.get(finalized_bookmark_name, None)
                if finalized_guid is None or tmp_bookmark_guid != finalized_guid:
                    promote_bookmarks.append((tmp_bookmark_name, tmp_bookmark_guid, finalized_bookmark_name))
                tmp_bookmarks_to_delete.append(tmp_bookmark_name)
            else:
                tmp_bookmarks_to_delete.append(tmp_bookmark_name)

        # promote in parallel
        _create_zfs_bookmarks(
            job,
            src,
            [tmp_bookmark_name for tmp_bookmark_name, _, _ in promote_bookmarks],
            [finalized_bookmark_name for _, _, finalized_bookmark_name in promote_bookmarks],
            expected_guids=[tmp_bookmark_guid for _, tmp_bookmark_guid, _ in promote_bookmarks],
        )
        for _tmp_bookmark_name, tmp_bookmark_guid, finalized_bookmark_name in promote_bookmarks:
            self._finalized_src_bookmarks[finalized_bookmark_name] = tmp_bookmark_guid

        # gc in parallel
        bookmark_tags_to_delete: list[str] = [bookmark.split("#", 1)[1] for bookmark in tmp_bookmarks_to_delete]
        delete_bookmarks(job, src, self._src_dataset, bookmark_tags_to_delete, loglevel=LOG_DEBUG)
        for bookmark in tmp_bookmarks_to_delete:
            self._tmp_src_bookmarks.pop(bookmark)

    @staticmethod
    def _compact_guid(decimal_guid: str) -> str:
        """Converts a 64-bit ZFS GUID from canonical decimal format (20 bytes) to base64 (11 bytes); to shorten it."""
        validate_zfs_guid(decimal_guid)
        guid_bytes: bytes = base64.urlsafe_b64encode(int(decimal_guid).to_bytes(8, "big"))
        return _Continuity._b64escape(guid_bytes.decode().rstrip("="))

    @staticmethod
    def _decimal_guid(compact_guid: str) -> str:
        """Converts an 11-character base64 ZFS GUID back to its canonical decimal representation such that
        _decimal_guid(_compact_guid(x)) == x"""
        guid_bytes: bytes = base64.urlsafe_b64decode(_Continuity._b64unescape(compact_guid) + "=")
        decimal_guid: str = str(int.from_bytes(guid_bytes, "big"))
        validate_zfs_guid(decimal_guid)
        return decimal_guid

    @staticmethod
    def _b64escape(name: str) -> str:
        return name.replace("_", ":")

    @staticmethod
    def _b64unescape(name: str) -> str:
        return name.replace(":", "_")
