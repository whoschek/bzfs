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
"""Microbenchmarks for call_with_retries()."""

from __future__ import (
    annotations,
)
import importlib.util
import logging
import os
import time
import unittest
from typing import (
    Any,
    Final,
)

from bzfs_main.util.retry import (
    Attempt,
    RetryableError,
    RetryExhaustedError,
    RetryPolicy,
    RetryTiming,
    call_with_retries,
)

_DEFAULT_SKIP_ZERO_SLEEP: Final[bool] = (
    os.getenv("bzfs_test_retry_benchmark_skip_zero_sleep", "true").strip().lower() == "true"
)


#############################################################################
def suite() -> unittest.TestSuite:
    test_cases = [
        TestCallWithRetriesBenchmark,
        TestTenacityBenchmark,
    ]
    return unittest.TestSuite(unittest.TestLoader().loadTestsFromTestCase(test_case) for test_case in test_cases)


def no_sleep(delay: float, _attempt: Attempt | None = None) -> None:
    assert delay == 0, delay  # time.sleep(0) is slow on some cpython/OS combos


#############################################################################
class TestCallWithRetriesBenchmark(unittest.TestCase):
    def test_benchmark_r1k_n1_s1(self) -> None:
        self.benchmark(runs=1000, max_attempts=1, success_on=1)

    def test_benchmark_r1k_n2_s2(self) -> None:
        self.benchmark(runs=1000, max_attempts=2, success_on=2)

    def test_benchmark_r1k_n3_s3(self) -> None:
        self.benchmark(runs=1000, max_attempts=3, success_on=3)

    def test_benchmark_r1k_n1_sinf(self) -> None:
        self.benchmark(runs=1000, max_attempts=1)

    def test_benchmark_r1k_n2_sinf(self) -> None:
        self.benchmark(runs=1000, max_attempts=2)

    def test_benchmark_r1k_n3_sinf(self) -> None:
        self.benchmark(runs=1000, max_attempts=3)

    def test_benchmark_r1k_n6_sinf(self) -> None:
        self.benchmark(runs=1000, max_attempts=6)

    @unittest.skip("benchmark; enable for performance comparison")
    def test_xbenchmark_r100k_n2_sinf(self) -> None:
        self.benchmark(runs=100_000, max_attempts=2)

    def benchmark(
        self,
        runs: int,
        max_attempts: int,
        success_on: int = 1_000_000_000,
        skip_zero_sleep: bool = _DEFAULT_SKIP_ZERO_SLEEP,
    ) -> None:

        timing: RetryTiming = RetryTiming(on_before_attempt=lambda attempt: None)
        if skip_zero_sleep:
            timing = timing.copy(sleep=no_sleep)

        retry_policy = RetryPolicy(
            max_attempts=max_attempts,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1000,
            reraise=False,
            timing=timing,
        )
        iters = 0

        def fn(attempt: Attempt) -> Any:
            nonlocal iters
            iters += 1
            if attempt.number >= success_on:
                return None
            raise RetryableError("fail")

        try:  # warmup
            call_with_retries(fn, policy=retry_policy.copy(max_attempts=101), log=None)
        except RetryExhaustedError:
            pass

        log = logging.getLogger("TestCallWithRetriesBenchmark")
        log.setLevel(logging.INFO)
        if not log.handlers:
            log.addHandler(logging.StreamHandler())

        import gc

        gc.collect()

        iters = 0
        start = time.perf_counter()
        for _ in range(runs):
            try:
                call_with_retries(fn, policy=retry_policy, log=None)
            except RetryExhaustedError:
                pass

        elapsed_secs = time.perf_counter() - start
        self.assertEqual(runs * min(success_on, max_attempts), iters)
        iters_per_sec = float("inf") if elapsed_secs <= 0 else iters / elapsed_secs
        runs_per_sec = float("inf") if elapsed_secs <= 0 else runs / elapsed_secs
        log.info(
            f"call_with_retries benchmark: "
            f"runs={runs}, "
            f"max_attempts={max_attempts}, "
            f"success_on={success_on}, "
            f"runs/sec={runs_per_sec:.0f}, "
            f"iters/sec={iters_per_sec:.0f}, "
            f"elapsed={elapsed_secs:.3f}s, "
            f"skip_zero_sleep={skip_zero_sleep}"
        )


#############################################################################
@unittest.skipIf(importlib.util.find_spec("tenacity") is None, "tenacity not installed")
class TestTenacityBenchmark(unittest.TestCase):
    """Compare `call_with_retries()` with a tenacity-based version.

    Purpose: Provide a baseline for microbenchmarking.
    Assumptions: tenacity is installed; otherwise the tests are skipped.
    Design: Mirror `TestCallWithRetriesBenchmark` scenarios for comparability.
    """

    def test_benchmark_r1k_n1_s1(self) -> None:
        self.benchmark(runs=1000, max_attempts=1, success_on=1)

    def test_benchmark_r1k_n2_s2(self) -> None:
        self.benchmark(runs=1000, max_attempts=2, success_on=2)

    def test_benchmark_r1k_n3_s3(self) -> None:
        self.benchmark(runs=1000, max_attempts=3, success_on=3)

    def test_benchmark_r1k_n1_sinf(self) -> None:
        self.benchmark(runs=1000, max_attempts=1)

    def test_benchmark_r1k_n2_sinf(self) -> None:
        self.benchmark(runs=1000, max_attempts=2)

    def test_benchmark_r1k_n3_sinf(self) -> None:
        self.benchmark(runs=1000, max_attempts=3)

    def test_benchmark_r1k_n6_sinf(self) -> None:
        self.benchmark(runs=1000, max_attempts=6)

    @unittest.skip("benchmark; enable for performance comparison")
    def test_xbenchmark_r100k_n2_sinf(self) -> None:
        self.benchmark(runs=100_000, max_attempts=2)

    def benchmark(
        self,
        runs: int,
        max_attempts: int,
        success_on: int = 1_000_000_000,
        skip_zero_sleep: bool = _DEFAULT_SKIP_ZERO_SLEEP,
    ) -> None:
        import tenacity  # type: ignore[import-not-found, unused-ignore]  # Optional benchmark dependency

        sleep = no_sleep if skip_zero_sleep else tenacity.sleep
        retrying = tenacity.Retrying(
            retry=tenacity.retry_if_exception_type(RetryableError),
            stop=tenacity.stop_after_attempt(101),
            wait=tenacity.wait_none(),
            reraise=False,
            sleep=sleep,
        )
        iters = 0

        def fn() -> None:
            nonlocal iters
            iters += 1
            if retrying.statistics["attempt_number"] >= success_on:
                return
            raise RetryableError("fail")

        try:  # warmup
            retrying(fn)
        except tenacity.RetryError:
            pass

        retrying = tenacity.Retrying(
            retry=tenacity.retry_if_exception_type(RetryableError),
            stop=tenacity.stop_after_attempt(max_attempts),
            wait=tenacity.wait_none(),
            reraise=False,
            sleep=sleep,
        )

        log = logging.getLogger("TestTenacityBenchmark")
        log.setLevel(logging.INFO)
        if not log.handlers:
            log.addHandler(logging.StreamHandler())

        import gc

        gc.collect()

        iters = 0
        start = time.perf_counter()
        for _ in range(runs):
            try:
                retrying(fn)
            except tenacity.RetryError:
                pass

        elapsed_secs = time.perf_counter() - start
        self.assertEqual(runs * min(success_on, max_attempts), iters)
        iters_per_sec = float("inf") if elapsed_secs <= 0 else iters / elapsed_secs
        runs_per_sec = float("inf") if elapsed_secs <= 0 else runs / elapsed_secs
        log.info(
            f"tenacity benchmark: "
            f"runs={runs}, "
            f"max_attempts={max_attempts}, "
            f"success_on={success_on}, "
            f"runs/sec={runs_per_sec:.0f}, "
            f"iters/sec={iters_per_sec:.0f}, "
            f"elapsed={elapsed_secs:.3f}s, "
            f"skip_zero_sleep={skip_zero_sleep}"
        )
