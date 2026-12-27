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
"""Customizable generic retry framework; defaults to jittered exponential backoff with cap unless specified otherwise.

Purpose:
--------
- Provide a reusable retry helper for transient failures using customizable policy and callbacks.
- Centralize backoff, jitter, logging and metrics behavior while keeping call sites compact.
- Prevent accidental retries: the loop retries only when the developer explicitly raises a ``RetryableError``, which reduces
  the risk of retrying non-idempotent operations.
- Provide a thread-safe, fast implementation; avoid shared RNG contention.
- Provide both sync and async API, both with the same semantics, except the async API awaits ``fn``, awaitable
  ``before_attempt`` / ``after_attempt`` / ``on_fn_exit.callback`` / ``on_exhaustion`` / ``giveup`` results, and non-blocking
  sleep.
- Avoid unnecessary complexity and add zero dependencies beyond the Python standard library. Everything you need is in this
  single Python file.

Usage:
------
- Wrap work in a callable ``fn(attempt: Attempt)`` and therein raise ``RetryableError`` for failures that should be retried.
- Construct a policy via ``RetryPolicy(...)`` that specifies how ``RetryableError`` shall be retried.
- Invoke ``call_with_retries(fn=fn, policy=policy, log=logger)`` or call_with_retries_async with a standard logging.Logger.
- On success, the result of calling ``fn`` is returned.
- By default on exhaustion, call_with_retries* either re-raises the last underlying ``RetryableError.__cause__``, or raises
  ``RetryExhaustedError`` (wrapping the last ``RetryableError``), like so:
  - if ``RetryPolicy.reraise`` is True and the last ``RetryableError.__cause__`` is not None, re-raise the last
    ``RetryableError.__cause__`` with its original context and traceback. If the cause has no traceback, use the
    traceback of the last ``RetryableError``.
  - Otherwise, raise ``RetryExhaustedError`` (wrapping the last ``RetryableError``, preserving its ``__cause__`` chain).
  - The default is ``RetryPolicy.reraise=True``.

Advanced Configuration:
-----------------------
- Tune ``RetryPolicy`` parameters to control maximum number of attempts, sleep bounds, elapsed-time budget, logging, etc.
- Use ``RetryPolicy.logconfig: RetryLogConfig`` to control logging settings.
- Set ``RetryLogConfig.format_duration`` to customize how nanoseconds appear in log messages.
- Set ``log=None`` to disable logging, or customize ``info_loglevel`` / ``warning_loglevel`` for structured logs.
- Supply a ``giveup(AttemptOutcome)`` callback to stop retrying based on domain-specific logic (for example, decisions based
  on time budget/quota).
- Use the ``any_giveup[_async]()`` / ``all_giveup[_async]()`` helper to consult more than one callback handler in
  ``giveup(AttemptOutcome)``.
- Supply an ``on_exhaustion(AttemptOutcome)`` callback to customize behavior when giving up; it may raise an error or return
  a fallback value.

Observability:
--------------
- Supply an ``after_attempt(AttemptOutcome)`` callback to collect per-attempt metrics such as success flag,
  exhausted/terminated state, attempt number, total elapsed duration (in nanoseconds), sleep duration (in nanoseconds), etc.
- ``after_attempt`` observes normal returns and any ``Exception`` raised during attempt preparation or by ``fn``. It runs
  after any retry decision and before sleeping and before propagating an exception.
- ``AttemptOutcome.result`` holds the returned value or original exception, enabling integration with metrics and tracing
  systems without coupling the retry loop to any specific backend.
- Supply an ``after_attempt(AttemptOutcome)`` callback to customize logging 100%, if necessary.
- Use the ``multi_after_attempt()`` helper to invoke more than one callback handler in ``after_attempt(AttemptOutcome)``.

Expert Configuration:
---------------------
- Supply a ``backoff(BackoffContext)`` callback to plug in a custom backoff algorithm (e.g., decorrelated-jitter or
  retry-after HTTP 429). The default is full-jitter exponential backoff with cap (aka industry standard).
- Supply a ``before_attempt(Attempt)`` callback for optional rate limiting or other forms of internal backpressure.
- Use a fresh Python closure per call_with_retries() invocation to carry domain-specific state between attempts, e.g., when
  switching endpoints or resuming from an offset.
- Use ``[Async]RetryTemplate`` as a bag-of-knobs configuration template for functions that shall be retried in similar ways.
- Or package up all knobs plus a ``fn(attempt: Attempt)`` function into a self-contained auto-retrying higher-level function
  by constructing a ``[Async]RetryTemplate`` object (which is a ``Callable`` function itself).
- To keep calling code retry-transparent, set ``RetryPolicy.reraise=True`` (the default) *and* raise retryable failures as
  ``raise RetryableError(...) from exc``. Client code now won't notice whether call_with_retries* is used or not.
- To make exhaustion observable to calling code, set ``RetryPolicy.reraise=False``: by default call_with_retries* now always
  raises ``RetryExhaustedError`` (wrapping the last ``RetryableError``) on exhaustion, so callers now catch
  ``RetryExhaustedError`` and can inspect the last underlying exception via ``err.outcome``, ``err.__cause__``, and even
  ``err.__cause__.__cause__`` when present.
- Set ``RetryPolicy.timing`` to customize reading the current monotonic time, sleeping, RNGs, and optional async termination.
- Supply ``on_fn_exit=FnExitObserver(callback, exceptions)`` to observe ``fn`` function exits, e.g. to count retryable
  failures before retry decisions or to count permanent or unexpected exceptions before they propagate.
- The callback API is powerful enough to easily plug in advanced retry algorithms such as:
    - Google SRE Client-Side Adaptive Throttling - https://sre.google/sre-book/handling-overload/
    - gRPC retry throttling - https://grpc.io/docs/guides/retry/
    - AWS SDK adaptive retry mode - https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html
    - Circuit breakers - https://martinfowler.com/bliki/CircuitBreaker.html (e.g. via `pybreaker` third-party library)
    - Rate limiting with Fixed Window, Moving Window, and Sliding Windows (e.g. via `limits` third-party library)
- See ``bzfs_tests/test_retry*.py`` for examples and benchmarks.
    - ``test_retry_examples.py``:
      - Shows various example backoff strategies such as decorrelated-jitter or retry-after HTTP 429 "Too Many Requests".
      - Demonstrates how to classify exceptions and how to select a delay based on error category.
      - See ``TestWrap`` for conditional callbacks and failure isolation with ``Wrap`` and ``AsyncWrap`` for callbacks like
        ``giveup`` and ``after_attempt``.
      - See ``RetryIntegrationExamples`` for circuit breakers, rate limiting and Prometheus metrics.
    - ``test_retry_examples_google_adaptive.py``: implements Google SRE Client-Side Adaptive Throttling.
    - ``test_retry_examples_grpc.py``: implements gRPC retry throttling.
    - ``test_retry_examples_aws_adaptive.py``: implements AWS adaptive retry mode.
    - ``test_retry_benchmark.py``: measures the cost of first-attempt success, retries and exhaustion without sleeping.

Example Usage:
--------------
    import logging
    from bzfs_main.util.retry import Attempt, RetryPolicy, RetryableError, call_with_retries

    def unreliable_operation(attempt: Attempt) -> str:
        try:
            if attempt.number <= 3:
                raise ValueError("temporary failure connecting to foo.example.com")
            return "ok"
        except ValueError as exc:
            # Preserve the underlying cause for correct error propagation and logging
            raise RetryableError(display_msg="connect") from exc

    retry_policy = RetryPolicy(
        max_attempts=11,
        min_delay_secs=0,
        initial_max_delay_secs=0.125,
        max_delay_secs=10,
        timeout_secs=60,
    )
    log = logging.getLogger(__name__)
    result: str = call_with_retries(fn=unreliable_operation, policy=retry_policy, log=log)
    print(result)

    # Sample log output:
    # INFO:Retrying connect [1/10] in 8.8ms ...
    # INFO:Retrying connect [2/10] in 90ms ...
    # INFO:Retrying connect [3/10] in 372ms ...
    # ok

Background:
-----------
For background on exponential backoff and jitter, see for example
https://aws.amazon.com/blogs/architecture/exponential-backoff-and-jitter
"""

from __future__ import (
    annotations,
)
import argparse
import dataclasses
import functools
import inspect
import logging
import random
import sys
import threading
import time
from collections.abc import (
    Awaitable,
    Callable,
    Coroutine,
    Iterable,
    Mapping,
)
from dataclasses import (
    dataclass,
)
from typing import (
    TYPE_CHECKING,
    Any,
    Final,
    Generic,
    NamedTuple,
    NoReturn,
    TypeVar,
    Union,
    cast,
    final,
)

if TYPE_CHECKING:
    import asyncio

if sys.version_info >= (3, 10):
    from typing import (
        ParamSpec,
    )
else:
    ParamSpec = TypeVar

# constants:
INFINITY_MAX_ATTEMPTS: Final[int] = 2**90  # a number that's essentially infinity for all practical retry purposes

# keyword-only flag in dataclass definitions keeps constructor calls readable and independent of parameter order
_KW_ONLY: Final[Mapping[str, bool]] = {"kw_only": True} if sys.version_info >= (3, 10) else {}


#############################################################################
def full_jitter_backoff_strategy(context: BackoffContext) -> tuple[int, int]:
    """Default implementation of ``backoff`` callback for call_with_retries(); computes delay time before next retry attempt,
    after failure.

    Full-jitter picks a random sleep_nanos duration from the range [min_delay_nanos, curr_max_delay_nanos] and applies
    exponential backoff with cap to the next attempt; thread-safe. Typically, min_delay_nanos is 0 and exponential_base is 2.
    Example curr_max_delay_nanos sequence: 125ms --> 250ms --> 500ms --> 1s --> 2s --> 4s --> 8s --> 10s --> 10s...
    Full-jitter provides optimal balance between reducing server load and minimizing retry latency.
    """
    policy: RetryPolicy = context.attempt.policy
    curr_max_delay_nanos: int = context.curr_max_delay_nanos
    if policy.min_delay_nanos == curr_max_delay_nanos:
        sleep_nanos = curr_max_delay_nanos  # perf
    else:
        sleep_nanos = context.rng.randint(policy.min_delay_nanos, curr_max_delay_nanos)  # nanos to delay until next attempt
    curr_max_delay_nanos = round(curr_max_delay_nanos * policy.exponential_base)  # exponential backoff
    curr_max_delay_nanos = min(curr_max_delay_nanos, policy.max_delay_nanos)  # ... with cap for next attempt
    return sleep_nanos, curr_max_delay_nanos


def no_giveup(outcome: AttemptOutcome) -> object | None:
    """Default implementation of ``giveup`` callback for call_with_retries(); never gives up; returning anything other than
    ``None`` indicates to give up retrying; thread-safe."""
    return None  # don't give up retrying


def giveup_if_backoff_exceeds_deadline(outcome: AttemptOutcome) -> object | None:
    """Implementation of ``giveup`` callback for call_with_retries() that gives up if the computed backoff sleep currently
    exceeds the ``RetryPolicy.timeout_secs`` deadline; thread-safe."""
    policy: RetryPolicy = outcome.attempt.policy
    if policy.timing.monotonic_ns() + outcome.sleep_nanos < outcome.attempt.call_start_time_nanos + policy.timeout_nanos:
        return None
    return "backoff exceeds deadline"


def before_attempt_noop(attempt: Attempt) -> int:
    """Default implementation of ``before_attempt`` callback for call_with_retries(); does nothing; thread-safe."""
    return 0


def after_attempt_log_failure(outcome: AttemptOutcome) -> None:
    """Default implementation of ``after_attempt`` callback for call_with_retries(); performs simple logging of retryable
    attempt failures; thread-safe."""
    attempt: Attempt = outcome.attempt
    policy: RetryPolicy = attempt.policy
    logconfig: RetryLogConfig = policy.logconfig
    if outcome.is_success or attempt.log is None or not logconfig.enable_logging:
        return
    if not isinstance(outcome.result, RetryableError):
        return
    log: logging.Logger = attempt.log
    if not outcome.is_exhausted:
        if log.isEnabledFor(logconfig.info_loglevel):  # Retrying X in Y ms ...
            m1: str = logconfig.format_msg(outcome)
            m2: str = logconfig.format_pair(attempt.number, policy.max_attempts - 1)
            m3: str = logconfig.format_duration(outcome.sleep_nanos)
            log.log(logconfig.info_loglevel, "%s", f"{m1}{m2} in {m3}{logconfig.dots}", extra=logconfig.extra)
    else:
        if policy.max_attempts > 1 and log.isEnabledFor(logconfig.warning_loglevel) and not outcome.is_terminated:
            reason: str = "" if outcome.giveup_reason is None else f"{outcome.giveup_reason}; "
            format_duration: Callable[[int], str] = logconfig.format_duration  # lambda: nanos
            log.log(
                logconfig.warning_loglevel,
                "%s",
                f"{logconfig.format_msg(outcome)}"
                f"exhausted; giving up because {reason}the last "
                f"{logconfig.format_pair(attempt.number - 1, policy.max_attempts - 1)} retries across "
                f"{logconfig.format_pair(format_duration(outcome.elapsed_nanos), format_duration(policy.timeout_nanos))}"
                " failed",
                exc_info=outcome.result if logconfig.exc_info else None,
                stack_info=logconfig.stack_info,
                extra=logconfig.extra,
            )


def on_exhaustion_raise(outcome: AttemptOutcome) -> NoReturn:
    """Default implementation of ``on_exhaustion`` callback for call_with_retries(); always raises; thread-safe."""
    assert outcome.is_exhausted
    assert isinstance(outcome.result, RetryableError)
    retryable_error: RetryableError = outcome.result
    policy: RetryPolicy = outcome.attempt.policy
    cause: BaseException | None = retryable_error.__cause__
    if policy.reraise and cause is not None:
        if cause.__traceback__ is None:
            # If the cause has no traceback, improve human readable diagnostics by including the traceback of the last
            # ``RetryableError``. This helps operators see the function that failed in cases like
            # ``raise RetryableError() from RuntimeError(msg)`` as there the ``RuntimeError`` hasn't been raised yet
            # and therefore has no traceback.
            cause.with_traceback(retryable_error.__traceback__)  # approx cause.__traceback__ = retryable_error.__traceback__

        # A simple ``raise cause`` here would overwrite ``cause.__context__`` with the active ``RetryableError``, thus
        # inserting ``RetryableError`` into the exception chain and potentially hiding earlier failures in the traceback.
        # Instead, the caller should see the original value of ``cause.__context__``.
        # Our solution here retains the ``cause.__context__`` as-is.
        # The trick is to restore the original ``cause.__context__`` in ``finally``, after ``raise`` overwrites it but before
        # the caller sees it.
        original_context: BaseException | None = cause.__context__
        try:
            raise cause  # also prepends the current frame to the existing ``cause.__traceback__``
        finally:
            object.__setattr__(cause, "__context__", original_context)  # also works for frozen dataclass exceptions
            del cause, retryable_error, outcome, policy, original_context  # help gc
    else:
        raise RetryExhaustedError(outcome=outcome) from retryable_error


#############################################################################
_R_co = TypeVar("_R_co", covariant=True)


@dataclass(frozen=True, **_KW_ONLY)
@final
class FnExitObserver(Generic[_R_co]):
    """Expert use: Directs call_with_retries() to immediately call ``self.callback(outcome)`` whenever ``fn`` returns
    normally, raises ``RetryableError``, or raises an exception matching ``exceptions``. For example, use this to count
    retryable failures or to count permanent or unexpected exceptions raised by ``fn`` before they propagate.
    Note: Only raising ``RetryableError`` can trigger a retry, regardless of the ``FnExitObserver``.
    """

    callback: Callable[[AttemptOutcome], _R_co]
    """This callback runs before any retry decision and before calls to ``after_attempt()`` or ``on_exhaustion()``.
    The outcome has ``sleep_nanos=0``, ``is_exhausted=False``, ``is_terminated=False``, and ``giveup_reason=None``.
    Any exception raised by ``callback`` propagates immediately without any retry and can mask the original exception."""

    exceptions: tuple[type[BaseException], ...] = (Exception,)
    """Additional exceptions to observe, e.g. permanent or unexpected exceptions.
    Use ``exceptions=()`` to make ``callback`` observe only normal returns and ``RetryableError``."""

    exceptions_to_catch: tuple[type[BaseException], ...] = dataclasses.field(init=False, repr=False, compare=False)
    """Exceptions the retry loop must catch for ``on_fn_exit`` or ``after_attempt``."""

    def __post_init__(self) -> None:
        object.__setattr__(self, "exceptions_to_catch", (Exception,) + self.exceptions)  # derived field


def _noop(outcome: AttemptOutcome) -> None:
    """Default implementation of ``on_fn_exit.callback`` for call_with_retries(); does nothing; thread-safe."""


_NO_FN_EXITOBSERVER: Final[FnExitObserver[None]] = FnExitObserver(callback=_noop, exceptions=())  # does nothing


#############################################################################
_T = TypeVar("_T")


def call_with_retries(
    fn: Callable[[Attempt], _T],  # typically a lambda; wraps work and raises RetryableError for fails that shall be retried
    policy: RetryPolicy,  # specifies how ``RetryableError`` shall be retried
    *,
    before_attempt: Callable[[Attempt], int] = before_attempt_noop,  # e.g. wait from rate limiting or internal backpressure
    on_fn_exit: FnExitObserver[None] = _NO_FN_EXITOBSERVER,  # observe actual fn exit (return or exception)
    backoff: BackoffStrategy = full_jitter_backoff_strategy,  # computes delay time before next retry attempt, after failure
    giveup: Callable[[AttemptOutcome], object | None] = no_giveup,  # stop retrying based on domain-specific logic, e.g. time
    after_attempt: Callable[[AttemptOutcome], None] = after_attempt_log_failure,  # e.g. record metrics and/or custom logging
    on_exhaustion: Callable[[AttemptOutcome], _T] = on_exhaustion_raise,  # raise error or return fallback value
    log: logging.Logger | None = None,  # set this to ``None`` to disable logging
    call_context: object = None,  # optional info passed into Attempt object and thus to all callbacks; e.g. a operation name
) -> _T:
    """Runs the function ``fn`` and returns its result; retries on failure as indicated by policy; thread-safe.

    By default on exhaustion, call_with_retries() either re-raises the last underlying ``RetryableError.__cause__``,
    or raises ``RetryExhaustedError`` (wrapping the last ``RetryableError``), like so:
    - if ``RetryPolicy.reraise`` is True and the last ``RetryableError.__cause__`` is not None, re-raise the last
      ``RetryableError.__cause__`` with its original context and traceback. If the cause has no traceback, use the
      traceback of the last ``RetryableError``.
    - Otherwise, raise ``RetryExhaustedError`` (wrapping the last ``RetryableError``, preserving its ``__cause__`` chain).
    - The default is ``RetryPolicy.reraise=True``.

    On the exhaustion path, ``on_exhaustion`` will be called exactly once (after the final after_attempt). The default
    implementation raises as described above; custom ``on_exhaustion`` impls may return a fallback value instead of an error.
    """
    rng: random.Random | None = None
    attempt_number: int = 1
    idle_nanos: int = 0
    curr_max_delay_nanos: int = policy.initial_max_delay_nanos
    ctx = call_context
    timing: RetryTiming = policy.timing
    sleep: Callable[[int, Attempt], None] = timing.sleep
    monotonic_ns: Callable[[], int] = timing.monotonic_ns
    call_start_nanos: Final[int] = monotonic_ns()
    while True:
        before_attempt_nanos: int = call_start_nanos if attempt_number == 1 else monotonic_ns()
        attempt: Attempt = Attempt(
            attempt_number, call_start_nanos, before_attempt_nanos, before_attempt_nanos, idle_nanos, policy, log, ctx
        )
        fn_exit: Callable[[AttemptOutcome], None] = _noop  # don't report an fn exit if fn() didn't run
        outcome = None
        giveup_reason = None
        try:
            if before_attempt is not before_attempt_noop:
                before_attempt_sleep_nanos: int = before_attempt(attempt)
                assert before_attempt_sleep_nanos >= 0, before_attempt_sleep_nanos
                if before_attempt_sleep_nanos > 0:
                    sleep(before_attempt_sleep_nanos, attempt)  # e.g. wait due to rate limiting or internal backpressure
                attempt_start_nanos: int = monotonic_ns()
                idle_nanos += attempt_start_nanos - before_attempt_nanos
                attempt = Attempt(
                    attempt_number, call_start_nanos, before_attempt_nanos, attempt_start_nanos, idle_nanos, policy, log, ctx
                )
            timing.on_before_attempt(attempt)
            fn_exit = on_fn_exit.callback
            result: _T = fn(attempt)  # Call the target function and supply retry attempt number and other metadata
        except RetryableError as retryable_error:
            elapsed_nanos: int = monotonic_ns() - call_start_nanos
            is_terminated: Callable[[Attempt], bool] = timing.is_terminated
            sleep_nanos: int = 0
            outcome = AttemptOutcome(attempt, False, False, False, None, elapsed_nanos, sleep_nanos, retryable_error)
            fn_exit(outcome)  # e.g. count retryable failures of fn
            if attempt_number < policy.max_attempts and elapsed_nanos < policy.timeout_nanos:
                if policy.max_delay_nanos == 0 and backoff is full_jitter_backoff_strategy:
                    pass  # perf: e.g. spin-before-block
                elif attempt_number == 1 and retryable_error.retry_immediately_once:
                    pass  # retry once immediately without backoff, e.g. because the cause of failure has already been fixed
                else:  # jitter: default backoff strategy picks random sleep_nanos in [min_delay_nanos, curr_max_delay_nanos]
                    rng = timing.rng() if rng is None else rng
                    sleep_nanos, curr_max_delay_nanos = backoff(  # compute delay before next retry attempt
                        BackoffContext(attempt, curr_max_delay_nanos, rng, elapsed_nanos, retryable_error)
                    )
                    assert sleep_nanos >= 0 and curr_max_delay_nanos >= 0, (sleep_nanos, curr_max_delay_nanos)

                if sleep_nanos > 0:
                    outcome = AttemptOutcome(attempt, False, False, False, None, elapsed_nanos, sleep_nanos, retryable_error)
                if (not is_terminated(attempt)) and (giveup_reason := giveup(outcome)) is None:
                    after_attempt(outcome)
                    sleep(sleep_nanos, attempt)
                    idle_nanos += sleep_nanos
                    if not is_terminated(attempt):
                        attempt_number += 1
                        continue  # continue retry loop with next attempt
                else:
                    sleep_nanos = 0
            outcome = AttemptOutcome(
                attempt, False, True, is_terminated(attempt), giveup_reason, elapsed_nanos, sleep_nanos, retryable_error
            )
            after_attempt(outcome)
            return on_exhaustion(outcome)  # raise error or return fallback value
        except on_fn_exit.exceptions_to_catch as exception:
            if fn_exit is not _noop or after_attempt is not after_attempt_log_failure:
                elapsed_nanos = monotonic_ns() - call_start_nanos
                outcome = AttemptOutcome(attempt, False, False, False, None, elapsed_nanos, 0, exception)
                if isinstance(exception, on_fn_exit.exceptions):
                    fn_exit(outcome)  # e.g. count permanent or unexpected exceptions raised by fn before they propagate
                if isinstance(exception, Exception):
                    after_attempt(outcome)  # e.g. count permanent or unexpected exceptions raised before or by fn
            raise
        else:  # success
            if fn_exit is not _noop or after_attempt is not after_attempt_log_failure:
                elapsed_nanos = monotonic_ns() - call_start_nanos
                outcome = AttemptOutcome(attempt, True, False, False, None, elapsed_nanos, 0, result)
                fn_exit(outcome)
                after_attempt(outcome)
            return result
        finally:
            del outcome, giveup_reason  # help gc


async def call_with_retries_async(
    fn: Callable[[Attempt], Awaitable[_T]],  # wraps work and raises RetryableError for failures that shall be retried
    policy: RetryPolicy,  # specifies how ``RetryableError`` shall be retried
    *,
    before_attempt: Callable[[Attempt], int | Awaitable[int]] = before_attempt_noop,  # e.g. rate limiting/backpressure
    on_fn_exit: FnExitObserver[Awaitable[None] | None] = _NO_FN_EXITOBSERVER,  # observe actual fn exit (return or exception)
    backoff: BackoffStrategy = full_jitter_backoff_strategy,  # computes delay time before next retry attempt, after failure
    giveup: Callable[[AttemptOutcome], object | Awaitable[object]] = no_giveup,  # custom stop condition, e.g. a time limit
    after_attempt: Callable[[AttemptOutcome], Awaitable[None] | None] = after_attempt_log_failure,  # e.g. metrics/logging
    on_exhaustion: Callable[[AttemptOutcome], _T | Awaitable[_T]] = on_exhaustion_raise,  # raise error or return fallback
    log: logging.Logger | None = None,  # set this to ``None`` to disable logging
    call_context: object = None,  # optional info passed into Attempt object and thus to all callbacks; e.g. a operation name
) -> _T:
    """Async version of call_with_retries() with the same semantics except it awaits ``fn``, awaitable ``before_attempt`` /
    ``after_attempt`` / ``on_fn_exit.callback`` / ``on_exhaustion`` / ``giveup`` results and non-blocking sleep. Note that
    ``backoff`` and ``RetryTiming.is_terminated`` are not async as they are intentionally fast **synchronous** decisions;
    they must not block."""
    rng: random.Random | None = None
    attempt_number: int = 1
    idle_nanos: int = 0
    curr_max_delay_nanos: int = policy.initial_max_delay_nanos
    ctx = call_context
    timing: RetryTiming = policy.timing
    sleep: Callable[[int, Attempt], Awaitable[None]] = timing.sleep_async
    monotonic_ns: Callable[[], int] = timing.monotonic_ns
    call_start_nanos: Final[int] = monotonic_ns()
    while True:
        before_attempt_nanos: int = call_start_nanos if attempt_number == 1 else monotonic_ns()
        attempt: Attempt = Attempt(
            attempt_number, call_start_nanos, before_attempt_nanos, before_attempt_nanos, idle_nanos, policy, log, ctx
        )
        fn_exit: Callable[[AttemptOutcome], Awaitable[None] | None] = _noop  # don't report an fn exit if fn() didn't run
        outcome = None
        giveup_reason = None
        try:
            if before_attempt is not before_attempt_noop:
                before_attempt_sleep_nanos: int = await _await_result(before_attempt(attempt))
                assert before_attempt_sleep_nanos >= 0, before_attempt_sleep_nanos
                if before_attempt_sleep_nanos > 0:
                    await sleep(before_attempt_sleep_nanos, attempt)  # e.g. wait from rate limiting or internal backpressure
                attempt_start_nanos: int = monotonic_ns()
                idle_nanos += attempt_start_nanos - before_attempt_nanos
                attempt = Attempt(
                    attempt_number, call_start_nanos, before_attempt_nanos, attempt_start_nanos, idle_nanos, policy, log, ctx
                )
            timing.on_before_attempt(attempt)
            fn_exit = on_fn_exit.callback
            result: _T = await fn(attempt)  # Call the target function and supply retry attempt number and other metadata
        except RetryableError as retryable_error:
            elapsed_nanos: int = monotonic_ns() - call_start_nanos
            is_terminated: Callable[[Attempt], bool] = timing.is_terminated
            sleep_nanos: int = 0
            outcome = AttemptOutcome(attempt, False, False, False, None, elapsed_nanos, sleep_nanos, retryable_error)
            await _await_result(fn_exit(outcome))  # e.g. count retryable failures of fn
            if attempt_number < policy.max_attempts and elapsed_nanos < policy.timeout_nanos:
                if policy.max_delay_nanos == 0 and backoff is full_jitter_backoff_strategy:
                    pass  # perf: e.g. spin-before-block
                elif attempt_number == 1 and retryable_error.retry_immediately_once:
                    pass  # retry once immediately without backoff, e.g. because the cause of failure has already been fixed
                else:  # jitter: default backoff strategy picks random sleep_nanos in [min_delay_nanos, curr_max_delay_nanos]
                    rng = timing.rng() if rng is None else rng
                    sleep_nanos, curr_max_delay_nanos = backoff(  # compute delay before next retry attempt
                        BackoffContext(attempt, curr_max_delay_nanos, rng, elapsed_nanos, retryable_error)
                    )
                    assert sleep_nanos >= 0 and curr_max_delay_nanos >= 0, (sleep_nanos, curr_max_delay_nanos)

                if sleep_nanos > 0:
                    outcome = AttemptOutcome(attempt, False, False, False, None, elapsed_nanos, sleep_nanos, retryable_error)
                if (not is_terminated(attempt)) and (giveup_reason := await _await_result(giveup(outcome))) is None:
                    await _await_result(after_attempt(outcome))
                    await sleep(sleep_nanos, attempt)
                    idle_nanos += sleep_nanos
                    if not is_terminated(attempt):
                        attempt_number += 1
                        continue  # continue retry loop with next attempt
                else:
                    sleep_nanos = 0
            outcome = AttemptOutcome(
                attempt, False, True, is_terminated(attempt), giveup_reason, elapsed_nanos, sleep_nanos, retryable_error
            )
            await _await_result(after_attempt(outcome))
            return await _await_result(on_exhaustion(outcome))  # raise error or return fallback value
        except on_fn_exit.exceptions_to_catch as exception:
            if fn_exit is not _noop or after_attempt is not after_attempt_log_failure:
                elapsed_nanos = monotonic_ns() - call_start_nanos
                outcome = AttemptOutcome(attempt, False, False, False, None, elapsed_nanos, 0, exception)
                if isinstance(exception, on_fn_exit.exceptions):
                    await _await_result(fn_exit(outcome))  # e.g. count permanent or unexpected exceptions raised by fn
                if isinstance(exception, Exception):
                    await _await_result(after_attempt(outcome))  # e.g. count permanent/unexpected exc raised before or by fn
            raise
        else:  # success
            if fn_exit is not _noop or after_attempt is not after_attempt_log_failure:
                elapsed_nanos = monotonic_ns() - call_start_nanos
                outcome = AttemptOutcome(attempt, True, False, False, None, elapsed_nanos, 0, result)
                await _await_result(fn_exit(outcome))
                await _await_result(after_attempt(outcome))
            return result
        finally:
            del outcome, giveup_reason  # help gc


async def _await_result(result: _T | Awaitable[_T]) -> _T:
    """Returns a callback result, awaiting it first when it is awaitable."""
    if inspect.isawaitable(result):
        awaitable_result: Awaitable[_T] = result
        return await awaitable_result
    else:
        return result


def multi_after_attempt(handlers: Iterable[Callable[[AttemptOutcome], None]]) -> Callable[[AttemptOutcome], None]:
    """Composes independent ``after_attempt`` handlers into one ``call_with_retries(after_attempt=...)`` callback that
    invokes each handler in order; thread-safe.

    An exception causes the remaining handlers to be skipped. See
    ``TestWrap`` in ``test_retry_examples.py`` for an example of isolating failures in individual handlers.
    """
    handlers = tuple(handlers)
    if len(handlers) == 1:
        return handlers[0]  # perf

    def _after_attempt(outcome: AttemptOutcome) -> None:
        for handler in handlers:
            handler(outcome)

    return _after_attempt


def multi_after_attempt_async(
    handlers: Iterable[Callable[[AttemptOutcome], Awaitable[None] | None]],
) -> Callable[[AttemptOutcome], Awaitable[None]]:
    """Async version of ``multi_after_attempt()``."""
    handlers = tuple(handlers)

    async def _after_attempt_async(outcome: AttemptOutcome) -> None:
        for handler in handlers:
            await _await_result(handler(outcome))

    return _after_attempt_async


def any_giveup(handlers: Iterable[Callable[[AttemptOutcome], object | None]]) -> Callable[[AttemptOutcome], object | None]:
    """Composes independent ``giveup`` handlers into one ``call_with_retries(giveup=...)`` callback that gives up retrying if
    *any* handler gives up; that is if any handler returns a non-``None`` reason; thread-safe.

    Handlers are evaluated in order and short-circuit: On giving up returns the first handler's reason for giving up.
    """
    handlers = tuple(handlers)
    if len(handlers) == 1:
        return handlers[0]  # perf

    def _giveup(outcome: AttemptOutcome) -> object | None:
        for handler in handlers:
            giveup_reason: object | None = handler(outcome)
            if giveup_reason is not None:
                return giveup_reason
        return None  # don't give up retrying

    return _giveup


def any_giveup_async(
    handlers: Iterable[Callable[[AttemptOutcome], object | Awaitable[object]]],
) -> Callable[[AttemptOutcome], Awaitable[object]]:
    """Async version of any_giveup()."""
    handlers = tuple(handlers)

    async def _giveup_async(outcome: AttemptOutcome) -> object | None:
        for handler in handlers:
            giveup_reason = await _await_result(handler(outcome))
            if giveup_reason is not None:
                return giveup_reason
        return None

    return _giveup_async


def all_giveup(handlers: Iterable[Callable[[AttemptOutcome], object | None]]) -> Callable[[AttemptOutcome], object | None]:
    """Composes independent ``giveup`` handlers into one ``call_with_retries(giveup=...)`` callback that gives up retrying if
    *all* handlers give up; that is if all handlers return a non-``None`` reason; thread-safe.

    Handlers are evaluated in order and short-circuit: stops at first ``None``; else returns the last non-``None`` reason.
    """
    handlers = tuple(handlers)
    if len(handlers) == 1:
        return handlers[0]  # perf

    def _giveup(outcome: AttemptOutcome) -> object | None:
        giveup_reason: object | None = None
        for handler in handlers:
            giveup_reason = handler(outcome)
            if giveup_reason is None:
                return None  # don't give up retrying
        return giveup_reason

    return _giveup


def all_giveup_async(
    handlers: Iterable[Callable[[AttemptOutcome], object | Awaitable[object]]],
) -> Callable[[AttemptOutcome], Awaitable[object]]:
    """Async version of all_giveup()."""
    handlers = tuple(handlers)

    async def _giveup_async(outcome: AttemptOutcome) -> object | None:
        giveup_reason: object | None = None
        for handler in handlers:
            giveup_reason = await _await_result(handler(outcome))
            if giveup_reason is None:
                return None
        return giveup_reason

    return _giveup_async


#############################################################################
class RetryableError(Exception):
    """Indicates that the task that caused the underlying exception can be retried and might eventually succeed;
    ``call_with_retries()`` will pass this exception to callbacks via ``AttemptOutcome.result``; can be subclassed."""

    def __init__(
        self,
        *exc_args: object,  # optional args passed into super().__init__()
        display_msg: object = None,  # for logging
        retry_immediately_once: bool = False,  # retry once immediately without backoff, e.g. cause of failure has been fixed
        category: object = None,  # optional classification e.g. "CONCURRENCY", "SERVER_ISSUE", "THROTTLING", "TRANSIENT" ...
        attachment: object = None,  # optional domain specific info
    ) -> None:
        super().__init__(*exc_args)
        self.display_msg: object = display_msg
        self.retry_immediately_once: bool = retry_immediately_once
        self.category: object = category
        self.attachment: object = attachment

    def display_msg_str(self) -> str:
        """Returns the display_msg as a str; for logging."""
        return "" if self.display_msg is None else str(self.display_msg)


#############################################################################
@final
class RetryExhaustedError(Exception):
    """Indicates that retries have been exhausted; the last RetryableError is in RetryExhaustedError.__cause__."""

    outcome: Final[AttemptOutcome]
    """Metadata that describes why and how call_with_retries() gave up."""

    def __init__(self, outcome: AttemptOutcome) -> None:
        super().__init__(outcome)
        self.outcome = outcome


#############################################################################
@final
class Attempt(NamedTuple):
    """Attempt metadata provided to callback functions; includes the current retry attempt number; immutable."""

    number: int
    """Attempt number; number=1 is the first attempt, number=2 is the second attempt aka first retry."""

    call_start_time_nanos: int
    """Value of time.monotonic_ns() at start of call_with_retries() invocation."""

    before_attempt_start_time_nanos: int
    """Value of time.monotonic_ns() at start of before_attempt() invocation."""

    attempt_start_time_nanos: int
    """Value of time.monotonic_ns() at start of fn() invocation."""

    idle_nanos: int
    """Sum of all before_attempt_sleep_nanos() plus AttemptOutcome.sleep_nanos across this call_with_retries() invocation, at
    the start of fn() invocation."""

    policy: RetryPolicy
    """Policy that was passed into call_with_retries()."""

    log: logging.Logger | None
    """Logger that was passed into call_with_retries()."""

    call_context: object
    """Context that was passed into call_with_retries(); passed by reference."""

    def copy(self, **override_kwargs: Any) -> Attempt:
        """Creates a new object copying an existing one with the specified fields overridden for customization."""
        return self._replace(**override_kwargs)

    def before_attempt_sleep_nanos(self) -> int:
        """Returns duration between the start of before_attempt() and the start of fn() attempt."""
        return self.attempt_start_time_nanos - self.before_attempt_start_time_nanos

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}(number={self.number!r}, call_start_time_nanos={self.call_start_time_nanos!r}, "
            f"before_attempt_start_time_nanos={self.before_attempt_start_time_nanos!r}, "
            f"attempt_start_time_nanos={self.attempt_start_time_nanos!r}, idle_nanos={self.idle_nanos!r})"
        )

    def __eq__(self, other: object) -> bool:
        return self is other

    def __ne__(self, other: object) -> bool:
        return self is not other

    def __hash__(self) -> int:
        return object.__hash__(self)


#############################################################################
@final
class AttemptOutcome(NamedTuple):
    """Captures per-attempt state for callbacks like ``after_attempt``, ``giveup`` and ``on_exhaustion``; immutable."""

    attempt: Attempt
    """Attempt metadata passed into fn(attempt)."""

    is_success: bool
    """True if fn(attempt) returned normally. False otherwise."""

    is_exhausted: bool
    """True for a RetryableError that ends the retry loop via on_exhaustion(), including on termination."""

    is_terminated: bool
    """True if the termination predicate has become true; False otherwise."""

    giveup_reason: object | None
    """Reason returned by giveup(); None means giveup() was not called or decided to not give up."""

    elapsed_nanos: int
    """Total duration between the start of call_with_retries() invocation and the end of this fn() attempt."""

    sleep_nanos: int
    """Duration of current sleep period."""

    result: RetryableError | object
    """Result of fn(attempt); its normal return value, a raised RetryableError, or another raised exception."""

    @property
    def is_final(self) -> bool:
        """True when this notification establishes that the loop is done, due to success, exhaustion or non-retryable
        failure. False means the retry decision is pending in ``on_fn_exit`` and ``giveup``, or a retry is planned in
        ``after_attempt``."""
        return self.is_success or self.is_exhausted or not isinstance(self.result, RetryableError)

    def attempt_elapsed_nanos(self) -> int:
        """Returns duration between the start of this fn() attempt and the end of this fn() attempt."""
        return self.elapsed_nanos + self.attempt.call_start_time_nanos - self.attempt.attempt_start_time_nanos

    def copy(self, **override_kwargs: Any) -> AttemptOutcome:
        """Creates a new outcome copying an existing one with the specified fields overridden for customization."""
        return self._replace(**override_kwargs)

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}("
            f"attempt={self.attempt!r}, "
            f"is_success={self.is_success!r}, "
            f"is_retryableerror={isinstance(self.result, RetryableError)!r}, "
            f"is_exhausted={self.is_exhausted!r}, "
            f"is_terminated={self.is_terminated!r}, "
            f"giveup_reason={self.giveup_reason!r}, "
            f"elapsed_nanos={self.elapsed_nanos!r}, "
            f"sleep_nanos={self.sleep_nanos!r})"
        )

    def __eq__(self, other: object) -> bool:
        return self is other

    def __ne__(self, other: object) -> bool:
        return self is not other

    def __hash__(self) -> int:
        return object.__hash__(self)


#############################################################################
@final
class BackoffContext(NamedTuple):
    """Captures per-backoff state for ``backoff`` callbacks."""

    attempt: Attempt
    """Attempt metadata passed into fn(attempt)."""

    curr_max_delay_nanos: int
    """Current maximum duration (in nanoseconds) to sleep before the next retry attempt;
    Typically: ``RetryPolicy.initial_max_delay_nanos <= curr_max_delay_nanos <= RetryPolicy.max_delay_nanos``."""

    rng: random.Random
    """Thread-local random number generator instance."""

    elapsed_nanos: int
    """Total duration between the start of call_with_retries() invocation and the end of this fn() attempt."""

    retryable_error: RetryableError
    """Result of failed fn(attempt) attempt."""

    def copy(self, **override_kwargs: Any) -> BackoffContext:
        """Creates a new object copying an existing one with the specified fields overridden for customization."""
        return self._replace(**override_kwargs)

    def __repr__(self) -> str:
        return (
            f"{type(self).__name__}("
            f"attempt={self.attempt!r}, "
            f"curr_max_delay_nanos={self.curr_max_delay_nanos!r}, "
            f"elapsed_nanos={self.elapsed_nanos!r})"
        )

    def __eq__(self, other: object) -> bool:
        return self is other

    def __ne__(self, other: object) -> bool:
        return self is not other

    def __hash__(self) -> int:
        return object.__hash__(self)


BackoffStrategy = Callable[[BackoffContext], tuple[int, int]]  # typealias; returns sleep_nanos:int, curr_max_delay_nanos:int
"""A backoff strategy reduces server load while minimizing retry latency. The default uses full jitter.
``test_retry_examples.py`` shows various example backoff strategies such as decorrelated-jitter or retry-after HTTP 429
"Too Many Requests", and demonstrates how to classify exceptions and how to select a delay based on error category."""


#############################################################################
@final
class _ThreadLocalRNG(threading.local):
    """Caches a per-thread random number generator."""

    def __init__(self) -> None:
        self.rng: random.Random | None = None


_THREAD_LOCAL_RNG: Final[_ThreadLocalRNG] = _ThreadLocalRNG()


def _thread_local_rng() -> random.Random:
    """Returns a per-thread RNG for backoff jitter; for perf avoids locking and initializing a new random.Random() at high
    frequency."""
    threadlocal: _ThreadLocalRNG = _THREAD_LOCAL_RNG
    rng: random.Random | None = threadlocal.rng
    if rng is None:
        rng = random.Random()  # noqa: S311 jitter isn't security sensitive, and random.SystemRandom.randint() is slow
        threadlocal.rng = rng
    return rng


#############################################################################
def _default_timing_is_terminated(attempt: Attempt) -> bool:
    return False


def _default_timing_sleep(sleep_nanos: int, attempt: Attempt) -> None:
    time.sleep(sleep_nanos / 1_000_000_000)


async def _default_timing_sleep_asyncio(sleep_nanos: int, attempt: Attempt) -> None:
    import asyncio

    await asyncio.sleep(sleep_nanos / 1_000_000_000)


def _default_timing_on_before_attempt(attempt: Attempt) -> None:
    if attempt.policy.timing.is_terminated(attempt):
        raise RetryableError(display_msg="terminated before attempt") from RetryTerminationError()


@final
class RetryTerminationError(InterruptedError):
    """Termination signal raised when retry loop exits before starting the next attempt."""


@dataclass(frozen=True, **_KW_ONLY)
@final
class RetryTiming:
    """Customizable callbacks for reading the current monotonic time, sleeping, optional async termination, and random number
    generation; immutable."""

    monotonic_ns: Callable[[], int] = time.monotonic_ns
    """Returns the system's current monotonic time in nanoseconds."""

    is_terminated: Callable[[Attempt], bool] = _default_timing_is_terminated
    """Returns whether a predicate has become true; if so causes the retry loop to exit early between attempts; can be used
    to indicate system shutdown or similar cancellation conditions; default is to always return ``False``; this function
    should complete quickly without any blocking or sleeping."""

    sleep: Callable[[int, Attempt], None] = _default_timing_sleep
    """Sleeps N nanoseconds between attempts; override to inject custom sleeping/termination signal wake-ups; thread-safe."""

    sleep_async: Callable[[int, Attempt], Awaitable[None]] = _default_timing_sleep_asyncio
    """Sleeps N nanoseconds between attempts; override to inject custom sleeping/termination signal wake-ups; thread-safe."""

    on_before_attempt: Callable[[Attempt], None] = _default_timing_on_before_attempt
    """Typically (but not necessarily) raises an error if ``is_terminated()`` is True; otherwise fn() will still run; this
    function should complete quickly without any blocking or sleeping.

    To disable this behavior: RetryTiming.make_from(...).copy(on_before_attempt=lambda attempt: None).
    """

    rng: Callable[[], random.Random] = _thread_local_rng
    """Returns a per-thread RNG for backoff jitter."""

    def copy(self, **override_kwargs: Any) -> RetryTiming:
        """Creates a new object copying an existing one with the specified fields overridden for customization; thread-
        safe."""
        return dataclasses.replace(self, **override_kwargs)

    @staticmethod
    def make_from(termination_event: threading.Event | None) -> RetryTiming:
        """Convenience factory that creates a RetryTiming that performs async termination when termination_event is set."""
        if termination_event is None:
            return RetryTiming()

        def _is_terminated(attempt: Attempt) -> bool:
            return termination_event.is_set()

        def _sleep(sleep_nanos: int, attempt: Attempt) -> None:
            termination_event.wait(sleep_nanos / 1_000_000_000)  # allow early wakeup on async termination

        return RetryTiming(is_terminated=_is_terminated, sleep=_sleep)

    @staticmethod
    def make_from_asyncio(termination_event: asyncio.Event | None) -> RetryTiming:
        """Convenience factory that creates a RetryTiming that performs async termination when termination_event is set;
        Write an analogous version of this function if you wish to replace asyncio with Trio or AnyIO or similar."""
        if termination_event is None:
            return RetryTiming()

        def _is_terminated(attempt: Attempt) -> bool:
            return termination_event.is_set()

        async def _sleep_async(sleep_nanos: int, attempt: Attempt) -> None:
            import asyncio

            if sleep_nanos <= 0:
                await asyncio.sleep(0)  # perf: cooperative yield with less overhead than asyncio.wait_for(..., 0)
                return
            try:
                await asyncio.wait_for(termination_event.wait(), timeout=sleep_nanos / 1_000_000_000)
            except asyncio.TimeoutError:
                pass  # expected

        return RetryTiming(is_terminated=_is_terminated, sleep_async=_sleep_async)


#############################################################################
def _format_msg(outcome: AttemptOutcome) -> str:
    """Default implementation of ``format_msg`` callback for RetryLogConfig; creates simple log message; thread-safe."""
    display_msg: str = outcome.attempt.policy.logconfig.display_msg
    msg: str = f"{display_msg} " if display_msg else ""
    if isinstance(outcome.result, RetryableError):
        errmsg: str = outcome.result.display_msg_str()
        if errmsg:
            msg = f"{msg}{errmsg} "
    if msg:
        return msg
    return "Retrying "


def _format_pair(first: object, second: object) -> str:
    """Default implementation of ``format_pair`` callback for RetryLogConfig; creates simple log message part; thread-safe"""
    if second == INFINITY_MAX_ATTEMPTS - 1:
        second = "∞"
    return f"[{first}/{second}]"


def _format_duration(nanos: int, *, separator: str = "") -> str:
    """Default implementation of ``format_duration`` callback for RetryLogConfig; thread-safe.
    Formats nanoseconds as ns, μs, ms, s, m, h, d, rounding to at most one decimal place for scaled magnitudes below 10."""
    abs_nanos: int = abs(nanos)
    for scale, unit in (
        (24 * 60 * 60 * 1_000_000_000, "d"),
        (60 * 60 * 1_000_000_000, "h"),
        (60 * 1_000_000_000, "m"),
        (1_000_000_000, "s"),
        (1_000_000, "ms"),
        (1_000, "μs"),
    ):
        if abs_nanos >= scale:
            num: float = nanos / scale
            formatted_num: str = f"{num:.1f}".rstrip("0").rstrip(".") if abs(num) < 10 else str(round(num))
            return f"{formatted_num}{separator}{unit}"
    return f"{nanos}{separator}ns"


@dataclass(frozen=True, **_KW_ONLY)
@final
class RetryLogConfig:
    """Configures logging for call_with_retries(); all defaults work out of the box; immutable."""

    display_msg: str = "Retrying"  # message prefix for retry log messages
    dots: str = " ..."  # suffix appended to retry log messages
    format_msg: Callable[[AttemptOutcome], str] = _format_msg  # lambda: outcome
    format_pair: Callable[[object, object], str] = _format_pair  # lambda: first, second
    format_duration: Callable[[int], str] = _format_duration  # lambda: nanos (also consider utils.human_readable_duration)
    info_loglevel: int = logging.INFO  # loglevel used when not giving up
    warning_loglevel: int = logging.WARNING  # loglevel used when giving up
    enable_logging: bool = True  # set to False to disable logging
    exc_info: bool = False  # passed into Logger.log()
    stack_info: bool = False  # passed into Logger.log()
    extra: Mapping[str, object] | None = dataclasses.field(default=None, repr=False, compare=False)  # passed to Logger.log()
    context: object = dataclasses.field(default=None, repr=False, compare=False)  # optional domain specific info

    def copy(self, **override_kwargs: Any) -> RetryLogConfig:
        """Creates a new config copying an existing one with the specified fields overridden for customization."""
        return dataclasses.replace(self, **override_kwargs)


#############################################################################
@dataclass(frozen=True, **_KW_ONLY)
@final
class RetryPolicy:
    """Configuration of total attempts, sleep bounds, elapsed-time budget, logging, etc for call_with_retries(); immutable.

    By default uses full jitter which works as follows: The maximum duration to sleep between attempts initially starts with
    ``initial_max_delay_secs`` and doubles on each retry, up to the final maximum of ``max_delay_secs``.
    Example: 125ms --> 250ms --> 500ms --> 1s --> 2s --> 4s --> 8s --> 10s --> 10s...
    On each retry a random sleep duration in the range ``[min_delay_secs, current max]`` is picked.
    In a nutshell: ``0 <= min_delay_secs <= initial_max_delay_secs <= max_delay_secs``. Typically, min_delay_secs=0.
    """

    max_attempts: int = INFINITY_MAX_ATTEMPTS
    """The maximum number of times ``fn`` will be invoked; must be >= 1. Set to 1 to disable retries."""

    min_delay_secs: float = 0
    """The minimum duration to sleep between any two attempts."""

    initial_max_delay_secs: float = 0.125
    """The initial maximum duration to sleep between any two attempts."""

    max_delay_secs: float = 10
    """The final max duration to sleep between any two attempts; 0 <= min_delay_secs <= initial_max_delay_secs <=
    max_delay_secs."""

    timeout_secs: float = 47
    """When the retry loop catches ``RetryableError``, it stops retrying if at least this many seconds have elapsed since
    the start of call_with_retries(). Set this to 365 * 86400 seconds or similar to effectively disable the time limit."""

    exponential_base: float = 2
    """Growth factor (aka multiplier) for backoff algorithm to calculate sleep duration; must be >= 1."""

    timeout_nanos: int = dataclasses.field(init=False, repr=False)  # derived value
    min_delay_nanos: int = dataclasses.field(init=False, repr=False)  # derived value
    initial_max_delay_nanos: int = dataclasses.field(init=False, repr=False)  # derived value
    max_delay_nanos: int = dataclasses.field(init=False, repr=False)  # derived value

    reraise: bool = True
    """On exhaustion, the default (``True``) is to re-raise the underlying exception when present."""

    logconfig: RetryLogConfig = dataclasses.field(default=RetryLogConfig(), repr=False, compare=False)
    """Configures logging behavior."""

    timing: RetryTiming = dataclasses.field(default=RetryTiming(), repr=False)
    """Customizable callbacks for reading the current monotonic time, sleeping and optional async termination."""

    context: object = dataclasses.field(default=None, repr=False, compare=False)
    """Optional domain specific info."""

    @classmethod
    def from_namespace(cls, args: argparse.Namespace) -> RetryPolicy:
        """Factory that reads the policy from argparse.ArgumentParser via args."""
        return cls(
            max_attempts=getattr(args, "retry_max_attempts", cls.max_attempts),
            min_delay_secs=getattr(args, "retry_min_delay_secs", cls.min_delay_secs),
            initial_max_delay_secs=getattr(args, "retry_initial_max_delay_secs", cls.initial_max_delay_secs),
            max_delay_secs=getattr(args, "retry_max_delay_secs", cls.max_delay_secs),
            timeout_secs=getattr(args, "retry_timeout_secs", cls.timeout_secs),
            exponential_base=getattr(args, "retry_exponential_base", cls.exponential_base),
            reraise=getattr(args, "retry_reraise", cls.reraise),
            logconfig=getattr(args, "retry_logconfig", cls.logconfig),
            timing=getattr(args, "retry_timing", cls.timing),
            context=getattr(args, "retry_context", cls.context),
        )

    @classmethod
    def no_retries(cls) -> RetryPolicy:
        """Returns a policy that never retries."""
        return cls(
            max_attempts=1,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=0,
        )

    def __post_init__(self) -> None:  # validate and compute derived values
        self._validate_min("max_attempts", self.max_attempts, 1)
        self._validate_min("exponential_base", self.exponential_base, 1)
        self._validate_min("min_delay_secs", self.min_delay_secs, 0)
        self._validate_min("initial_max_delay_secs", self.initial_max_delay_secs, 0)
        self._validate_min("max_delay_secs", self.max_delay_secs, 0)
        self._validate_min("timeout_secs", self.timeout_secs, 0)
        object.__setattr__(self, "timeout_nanos", int(self.timeout_secs * 1_000_000_000))  # derived value
        min_delay_nanos: int = int(self.min_delay_secs * 1_000_000_000)
        initial_max_delay_nanos: int = int(self.initial_max_delay_secs * 1_000_000_000)
        max_delay_nanos: int = int(self.max_delay_secs * 1_000_000_000)
        max_delay_nanos = max(min_delay_nanos, max_delay_nanos)
        initial_max_delay_nanos = min(max_delay_nanos, max(min_delay_nanos, initial_max_delay_nanos))
        object.__setattr__(self, "min_delay_nanos", min_delay_nanos)  # derived value
        object.__setattr__(self, "initial_max_delay_nanos", initial_max_delay_nanos)  # derived value
        object.__setattr__(self, "max_delay_nanos", max_delay_nanos)  # derived value
        assert 0 <= self.min_delay_nanos <= self.initial_max_delay_nanos <= self.max_delay_nanos
        if type(self.reraise) is not bool:
            raise TypeError(f"{type(self).__name__}.reraise must be bool")

    def _validate_min(self, attr_name: str, value: float, minimum: float) -> None:
        if value < minimum:
            raise ValueError(f"Invalid {type(self).__name__}.{attr_name}: must be >= {minimum} but got {value}")

    def copy(self, **override_kwargs: Any) -> RetryPolicy:
        """Creates a new policy copying an existing one with the specified fields overridden for customization; thread-safe.

        Example usage: policy = retry_policy.copy(max_delay_secs=2, timeout_secs=10)
        """
        return dataclasses.replace(self, **override_kwargs)


#############################################################################
def _fn_not_implemented(_attempt: Attempt) -> NoReturn:
    """Default implementation of ``fn`` callback for RetryTemplate; always raises."""
    raise NotImplementedError("Provide fn when calling RetryTemplate")


NO_LOGGER: Final[logging.Logger] = logging.Logger("NULL")  # noqa: LOG001 do not register dummy logger with Logger.manager
NO_LOGGER.addHandler(logging.NullHandler())  # prevents lastResort fallback
NO_LOGGER.disabled = True
NO_LOGGER.propagate = False

NO_CALL_CONTEXT: Final[object] = object()

_P = ParamSpec("_P")
_R = TypeVar("_R")


@dataclass(frozen=True, **_KW_ONLY)
@final
class RetryTemplate(Generic[_T]):
    """Convenience class that aggregates all knobs for call_with_retries(); and is itself callable too; immutable."""

    fn: Callable[[Attempt], _T] = _fn_not_implemented  # set this to make the RetryTemplate object itself callable
    policy: RetryPolicy = RetryPolicy()  # specifies how ``RetryableError`` shall be retried
    before_attempt: Callable[[Attempt], int] = before_attempt_noop  # e.g. wait due to rate limiting or internal backpressure
    on_fn_exit: FnExitObserver[None] = _NO_FN_EXITOBSERVER  # observe actual fn exit (return or exception)
    backoff: BackoffStrategy = full_jitter_backoff_strategy  # computes delay time before next retry attempt, after failure
    giveup: Callable[[AttemptOutcome], object | None] = no_giveup  # stop retrying based on domain-specific logic, e.g. time
    after_attempt: Callable[[AttemptOutcome], None] = after_attempt_log_failure  # e.g. record metrics and/or custom logging
    on_exhaustion: Callable[[AttemptOutcome], _T] = on_exhaustion_raise  # raise error or return fallback value
    log: logging.Logger | None = None  # set this to ``None`` to disable logging
    call_context: object = dataclasses.field(default=None, repr=False, compare=False)  # passed to all callbacks via Attempt

    def copy(self, **override_kwargs: Any) -> RetryTemplate[_T]:
        """Creates a new object copying an existing one with the specified fields overridden for customization; thread-safe.

        Example usage: retry_template.copy(policy=policy.copy(max_delay_secs=2, timeout_secs=10), log=None)
        """
        return dataclasses.replace(self, **override_kwargs)

    def __call__(self) -> _T:
        """Invokes ``self.fn`` via the call_with_retries() retry loop using the stored parameters; thread-safe.

        Example Usage: result: str = retry_template.copy(fn=...)()
        """
        return call_with_retries(
            fn=self.fn,
            policy=self.policy,
            before_attempt=self.before_attempt,
            on_fn_exit=self.on_fn_exit,
            backoff=self.backoff,
            giveup=self.giveup,
            after_attempt=self.after_attempt,
            on_exhaustion=self.on_exhaustion,
            log=self.log,
            call_context=self.call_context,
        )

    def call_with_retries(
        self,
        fn: Callable[[Attempt], _R],
        policy: RetryPolicy | None = None,
        *,
        before_attempt: Callable[[Attempt], int] | None = None,
        on_fn_exit: FnExitObserver[None] | None = None,
        backoff: BackoffStrategy | None = None,
        giveup: Callable[[AttemptOutcome], object | None] | None = None,
        after_attempt: Callable[[AttemptOutcome], None] | None = None,
        on_exhaustion: Callable[[AttemptOutcome], _R] | None = None,
        log: logging.Logger | None = None,  # pass NO_LOGGER to override template logger and disable logging for this call
        call_context: object = None,  # pass NO_CALL_CONTEXT to override template context and disable context for this call
    ) -> _R:
        """Invokes ``fn`` via the call_with_retries() retry loop using the stored or overridden params; thread-safe.

        Example Usage: result: str = retry_template.call_with_retries(fn=...)
        """
        ctx = call_context
        return call_with_retries(
            fn=fn,
            policy=self.policy if policy is None else policy,
            before_attempt=self.before_attempt if before_attempt is None else before_attempt,
            on_fn_exit=self.on_fn_exit if on_fn_exit is None else on_fn_exit,
            backoff=self.backoff if backoff is None else backoff,
            giveup=self.giveup if giveup is None else giveup,
            after_attempt=self.after_attempt if after_attempt is None else after_attempt,
            on_exhaustion=(
                cast(Callable[[AttemptOutcome], _R], self.on_exhaustion) if on_exhaustion is None else on_exhaustion
            ),
            log=None if log is NO_LOGGER else self.log if log is None else log,
            call_context=None if ctx is NO_CALL_CONTEXT else self.call_context if ctx is None else ctx,
        )

    def wraps(self, fn: Callable[_P, _R]) -> Callable[_P, _R]:
        """Returns a wrapper function that forwards all arguments to ``fn`` and retries it using this template; thread-safe.

        Example Usage:
            def fn(x: int) -> int:
                return x * 2
            func: Callable[[int], int] = retry_template.wraps(fn)
            y: int = func(5)  # returns 10
        """

        @functools.wraps(fn)
        def wrapped(*args: _P.args, **kwargs: _P.kwargs) -> _R:
            return self.call_with_retries(fn=lambda _attempt: fn(*args, **kwargs))

        return wrapped


#############################################################################
@dataclass(frozen=True, **_KW_ONLY)
@final
class AsyncRetryTemplate(Generic[_T]):
    """Async version of ``RetryTemplate`` with the same semantics except it awaits ``fn``, awaitable ``before_attempt`` /
    ``after_attempt`` / ``on_fn_exit.callback`` / ``on_exhaustion`` / ``giveup`` results and non-blocking sleep. Note that
    ``backoff`` and ``RetryTiming.is_terminated`` are not async as they are intentionally fast **synchronous** decisions;
    they must not block."""

    fn: Callable[[Attempt], Awaitable[_T]] = _fn_not_implemented  # set this to make the RetryTemplate object itself callable
    policy: RetryPolicy = RetryPolicy()  # specifies how ``RetryableError`` shall be retried
    before_attempt: Callable[[Attempt], int | Awaitable[int]] = before_attempt_noop  # e.g. rate limiting/backpressure
    on_fn_exit: FnExitObserver[Awaitable[None] | None] = _NO_FN_EXITOBSERVER  # observe actual fn exit (return or exception)
    backoff: BackoffStrategy = full_jitter_backoff_strategy  # computes delay time before next retry attempt, after failure
    giveup: Callable[[AttemptOutcome], object | Awaitable[object]] = no_giveup  # custom stop condition, e.g. a time limit
    after_attempt: Callable[[AttemptOutcome], Awaitable[None] | None] = after_attempt_log_failure  # e.g. metrics/logging
    on_exhaustion: Callable[[AttemptOutcome], _T | Awaitable[_T]] = on_exhaustion_raise  # raise or return fallback value
    log: logging.Logger | None = None  # set this to ``None`` to disable logging
    call_context: object = dataclasses.field(default=None, repr=False, compare=False)  # passed to all callbacks via Attempt

    def copy(self, **override_kwargs: Any) -> AsyncRetryTemplate[_T]:
        """Creates a new object copying an existing one with the specified fields overridden for customization; thread-safe.

        Example usage: retry_template.copy(policy=policy.copy(max_delay_secs=2, timeout_secs=10), log=None)
        """
        return dataclasses.replace(self, **override_kwargs)

    async def __call__(self) -> _T:
        """Invokes ``self.fn`` via the call_with_retries_async() retry loop using the stored parameters; thread-safe.

        Example Usage: result: str = await retry_template.copy(fn=...)()
        """
        return await call_with_retries_async(
            fn=self.fn,
            policy=self.policy,
            before_attempt=self.before_attempt,
            on_fn_exit=self.on_fn_exit,
            backoff=self.backoff,
            giveup=self.giveup,
            after_attempt=self.after_attempt,
            on_exhaustion=self.on_exhaustion,
            log=self.log,
            call_context=self.call_context,
        )

    async def call_with_retries(
        self,
        fn: Callable[[Attempt], Awaitable[_R]],
        policy: RetryPolicy | None = None,
        *,
        before_attempt: Callable[[Attempt], int | Awaitable[int]] | None = None,
        on_fn_exit: FnExitObserver[Awaitable[None] | None] | None = None,
        backoff: BackoffStrategy | None = None,
        giveup: Callable[[AttemptOutcome], object | Awaitable[object]] | None = None,
        after_attempt: Callable[[AttemptOutcome], Awaitable[None] | None] | None = None,
        on_exhaustion: Callable[[AttemptOutcome], _R | Awaitable[_R]] | None = None,
        log: logging.Logger | None = None,  # pass NO_LOGGER to override template logger and disable logging for this call
        call_context: object = None,  # pass NO_CALL_CONTEXT to override template context and disable context for this call
    ) -> _R:
        """Invokes ``fn`` via the call_with_retries_async() retry loop using the stored or overridden params; thread-safe.

        Example Usage: result: str = await retry_template.call_with_retries(fn=...)
        """
        ctx = call_context
        return await call_with_retries_async(
            fn=fn,
            policy=self.policy if policy is None else policy,
            before_attempt=self.before_attempt if before_attempt is None else before_attempt,
            on_fn_exit=self.on_fn_exit if on_fn_exit is None else on_fn_exit,
            backoff=self.backoff if backoff is None else backoff,
            giveup=self.giveup if giveup is None else giveup,
            after_attempt=self.after_attempt if after_attempt is None else after_attempt,
            on_exhaustion=(
                cast(Callable[[AttemptOutcome], Union[_R, Awaitable[_R]]], self.on_exhaustion)
                if on_exhaustion is None
                else on_exhaustion
            ),
            log=None if log is NO_LOGGER else self.log if log is None else log,
            call_context=None if ctx is NO_CALL_CONTEXT else self.call_context if ctx is None else ctx,
        )

    def wraps(self, fn: Callable[_P, Awaitable[_R]]) -> Callable[_P, Coroutine[Any, Any, _R]]:
        """Returns a wrapper function that forwards all arguments to ``fn`` and retries it using this template; thread-safe.

        Example Usage:
            async def fn(x: int) -> int:
                return x * 2
            func: Callable[[int], Awaitable[int]] = retry_template.wraps(fn)
            y: int = await func(5)  # returns 10
        """

        @functools.wraps(fn)
        async def wrapped_async(*args: _P.args, **kwargs: _P.kwargs) -> _R:
            return await self.call_with_retries(fn=lambda _attempt: fn(*args, **kwargs))

        return wrapped_async


#############################################################################
def raise_retryable_error_from(
    exc: BaseException,
    *,
    display_msg: object = None,
    retry_immediately_once: bool = False,
    category: object = None,
    attachment: object = None,
) -> NoReturn:
    """Convenience function that raises a generic RetryableError that wraps the given underlying exception."""
    raise RetryableError(
        display_msg=type(exc).__name__ if display_msg is None else display_msg,
        retry_immediately_once=retry_immediately_once,
        category=category,
        attachment=attachment,
    ) from exc
