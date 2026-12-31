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
"""Examples demonstrating use of call_with_retries(), backoff strategies, integration with circuit breakers, rate limiting
and retry-after, backoff based on error classification, Prometheus metrics, etc."""

from __future__ import (
    annotations,
)
import asyncio
import logging
import random
import time
import unittest
from collections import (
    defaultdict,
)
from collections.abc import (
    Awaitable,
    Callable,
    Iterable,
    Mapping,
    Sequence,
)
from enum import (
    Enum,
    auto,
)
from typing import (
    Any,
    Final,
    Generic,
    TypeVar,
    Union,
    final,
    overload,
)
from unittest.mock import (
    AsyncMock,
    MagicMock,
    call,
)

from bzfs_main.util.retry import (
    _P,
    AsyncRetryTemplate,
    Attempt,
    AttemptOutcome,
    BackoffContext,
    BackoffStrategy,
    RetryableError,
    RetryExhaustedError,
    RetryPolicy,
    RetryTemplate,
    RetryTerminationError,
    RetryTiming,
    _await_result,
    after_attempt_log_failure,
    any_giveup,
    any_giveup_async,
    call_with_retries,
    call_with_retries_async,
    full_jitter_backoff_strategy,
    giveup_if_backoff_exceeds_deadline,
    multi_after_attempt,
    multi_after_attempt_async,
    raise_retryable_error_from,
)


#############################################################################
def suite() -> unittest.TestSuite:
    test_cases = [
        TestGiveupExamples,
        TestMiscBackoffStrategies,
        TestWrap,
        TestCallWithExceptionHandlers,
    ]
    return unittest.TestSuite(unittest.TestLoader().loadTestsFromTestCase(test_case) for test_case in test_cases)


#############################################################################
_R = TypeVar("_R")
_E = TypeVar("_E", bound=Exception)


def _always_true(*args: object, **kwargs: object) -> bool:
    return True


@final
class Wrap(Generic[_P, _R]):
    """Convenience utilities that wrap a function while preserving its static return type. Each method returns
    a callable that can itself be wrapped further as needed. Function arguments are forwarded unchanged."""

    def __init__(self, fn: Callable[_P, _R]) -> None:
        self._fn: Final[Callable[_P, _R]] = fn

    def when(
        self,
        predicate: Callable[_P, bool],
        *,
        fallback: _R,
    ) -> Callable[_P, _R]:
        """Returns a wrapper function that, if ``predicate`` returns True, calls ``self.fn`` and returns its corresponding
        result, or else the given fallback value."""

        def _wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _R:
            if predicate(*args, **kwargs):
                return self._fn(*args, **kwargs)
            return fallback

        return _wrapper

    def ignore_exceptions(
        self,
        *,
        predicate: Callable[_P, bool] = _always_true,
        exceptions: Iterable[type[BaseException]] = (Exception,),
        log: logging.Logger | None = None,
        fallback: _R,
    ) -> Callable[_P, _R]:
        """Returns a wrapper function that calls ``predicate`` and if that returns True, calls ``self.fn`` and returns its
        corresponding result.
        If ``predicate`` returns False or one of the given exceptions is caught, then returns the given fallback value.

        This can be helpful to isolate or cope with failures of callbacks like giveup() or after_attempt() in handler chains,
        especially where multiple complex independent handlers are involved."""
        exceptions = tuple(exceptions)

        def _wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _R:
            try:
                if predicate(*args, **kwargs):
                    return self._fn(*args, **kwargs)
            except exceptions:
                if log is not None:
                    try:
                        log.exception("Ignoring unexpected callback exception")
                    except Exception:
                        pass  # logging failures must not prevent returning the fallback
            return fallback

        return _wrapper

    def as_retryable(
        self,
        *,
        retry_on: Iterable[type[_E]] = (),
        retry_if: Callable[[_E], bool] = _always_true,
    ) -> Callable[_P, _R]:
        """Returns a wrapper function that forwards all arguments to ``self.fn``; thread-safe.

        If ``fn`` raises an exception other than ``RetryableError`` and the exception matches a type in ``retry_on`` and
        ``retry_if(exc)`` returns True, the wrapper translates it into a ``RetryableError`` with the original exception as
        its cause.
        Other exceptions propagate as-is.
        By default, ``retry_on`` is empty and ``retry_if`` accepts every match.

        Example Usage:

            import socket
            create_connection = Wrap(socket.create_connection).as_retryable(
                retry_on=(OSError,),
                retry_if=lambda exc: exc.errno in (errno.ETIMEDOUT, errno.EHOSTUNREACH, errno.ECONNREFUSED),
            )
            create_connection = RetryTemplate().wraps(create_connection)
            sock: socket.socket = create_connection(("example.com", 443))
            sock.close()
        """
        retry_on = tuple(retry_on)
        if not retry_on:
            return self._fn

        def _wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _R:
            try:
                return self._fn(*args, **kwargs)
            except RetryableError:
                raise
            except retry_on as exc:
                if retry_if(exc):
                    raise_retryable_error_from(exc)
                raise

        return _wrapper


@final
class AsyncWrap(Generic[_P, _R]):
    """Async version of class Wrap."""

    @overload
    def __init__(self, fn: Callable[_P, Awaitable[_R]]) -> None: ...

    @overload
    def __init__(self, fn: Callable[_P, _R | Awaitable[_R]]) -> None: ...

    def __init__(self, fn: Callable[_P, _R | Awaitable[_R]]) -> None:
        self._fn: Final = fn

    def when(
        self,
        predicate: Callable[_P, bool | Awaitable[bool]],
        *,
        fallback: _R,
    ) -> Callable[_P, Awaitable[_R]]:
        """Async version of Wrap.when()."""

        async def _wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _R:
            if await _await_result(predicate(*args, **kwargs)):
                return await _await_result(self._fn(*args, **kwargs))
            return fallback

        return _wrapper

    def ignore_exceptions(
        self,
        *,
        predicate: Callable[_P, bool | Awaitable[bool]] = _always_true,
        exceptions: Iterable[type[BaseException]] = (Exception,),
        log: logging.Logger | None = None,
        fallback: _R,
    ) -> Callable[_P, Awaitable[_R]]:
        """Async version of Wrap.ignore_exceptions()."""
        exceptions = tuple(exceptions)

        async def _wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _R:
            try:
                if await _await_result(predicate(*args, **kwargs)):
                    return await _await_result(self._fn(*args, **kwargs))
            except exceptions:
                if log is not None:
                    try:
                        log.exception("Ignoring unexpected callback exception")
                    except Exception:
                        pass  # logging failures must not prevent returning the fallback
            return fallback

        return _wrapper

    def as_retryable(
        self,
        *,
        retry_on: Iterable[type[_E]] = (),
        retry_if: Callable[[_E], bool | Awaitable[bool]] = _always_true,
    ) -> Callable[_P, Awaitable[_R]]:
        """Async version of Wrap.as_retryable()."""
        retry_on = tuple(retry_on)

        async def _wrapper(*args: _P.args, **kwargs: _P.kwargs) -> _R:
            try:
                return await _await_result(self._fn(*args, **kwargs))
            except RetryableError:
                raise
            except retry_on as exc:
                if await _await_result(retry_if(exc)):
                    raise_retryable_error_from(exc)
                raise

        return _wrapper


class TestWrap(unittest.IsolatedAsyncioTestCase):
    """Demonstrates and tests class Wrap and AsyncWrap, including with retries."""

    def test_demo(self) -> None:
        """Demonstrates how class Wrap isolates callback failures so the retry loop can continue functioning nonetheless."""

        call_count: int = 0

        def _fn(attempt: Attempt) -> str:
            if attempt.number == 1:
                raise RetryableError("busy")
            return "ok"

        def _giveup_if_budget_exceeded(outcome: AttemptOutcome) -> object:
            raise TimeoutError  # might raise this unexpected exception if things to wrong

        def _after_attempt_prometheus(outcome: AttemptOutcome) -> None:
            raise FileNotFoundError()  # might raise this unexpected exception if things to wrong

        def _after_attempt_telemetry(outcome: AttemptOutcome) -> None:
            nonlocal call_count
            call_count += 1
            raise ConnectionError()  # might raise this unexpected exception if things to wrong

        policy = RetryPolicy(max_attempts=2, max_delay_secs=0)
        giveup = any_giveup(
            [  # isolate failures of multiple independent callbacks in handler chain
                giveup_if_backoff_exceeds_deadline,
                Wrap(_giveup_if_budget_exceeded).ignore_exceptions(exceptions=[TimeoutError], fallback=None),
            ]
        )
        after_attempt = multi_after_attempt(
            [  # isolate failures of multiple independent callbacks in handler chain
                Wrap(after_attempt_log_failure).ignore_exceptions(fallback=None),
                Wrap(
                    Wrap(_after_attempt_prometheus).when(lambda outcome: not outcome.is_terminated, fallback=None)
                ).ignore_exceptions(exceptions=[OSError], fallback=None),
                Wrap(_after_attempt_telemetry).ignore_exceptions(fallback=None),
            ]
        )
        self.assertEqual("ok", call_with_retries(_fn, policy, giveup=giveup, after_attempt=after_attempt))
        self.assertEqual(2, call_count)

    async def test_async_demo(self) -> None:
        """Async verssion of test_demo()."""

        call_count: int = 0

        async def _fn(attempt: Attempt) -> str:
            if attempt.number == 1:
                raise RetryableError("busy")
            return "ok"

        async def _giveup_if_budget_exceeded(outcome: AttemptOutcome) -> object:
            raise TimeoutError

        async def _after_attempt_prometheus(outcome: AttemptOutcome) -> None:
            raise FileNotFoundError

        async def _after_attempt_telemetry(outcome: AttemptOutcome) -> None:
            nonlocal call_count
            call_count += 1
            raise ConnectionError

        policy = RetryPolicy(max_attempts=2, max_delay_secs=0)
        giveup = any_giveup_async(
            [  # isolate failures of multiple independent callbacks in handler chain
                giveup_if_backoff_exceeds_deadline,
                AsyncWrap(_giveup_if_budget_exceeded).ignore_exceptions(exceptions=[TimeoutError], fallback=None),
            ]
        )
        after_attempt = multi_after_attempt_async(
            [  # isolate failures of multiple independent callbacks in handler chain
                AsyncWrap(after_attempt_log_failure).ignore_exceptions(fallback=None),
                AsyncWrap(
                    AsyncWrap(_after_attempt_prometheus).when(lambda outcome: not outcome.is_terminated, fallback=None)
                ).ignore_exceptions(exceptions=[OSError], fallback=None),
                AsyncWrap(_after_attempt_telemetry).ignore_exceptions(fallback=None),
            ]
        )
        self.assertEqual("ok", await call_with_retries_async(_fn, policy, giveup=giveup, after_attempt=after_attempt))
        self.assertEqual(2, call_count)

    async def test_when(self) -> None:
        """Skip rejected calls without side effects and forward accepted calls exactly once, including async callbacks."""
        calls: list[tuple[str, int]] = []

        def reserve(key: str, *, count: int) -> int:
            calls.append((key, count))
            return count

        async def reserve_async(key: str, *, count: int) -> int:
            return reserve(key, count=count)

        async def allowed(key: str, *, count: int) -> bool:
            return key == "local" and count <= 2

        sync_func = Wrap(reserve).when(lambda key, *, count: key == "local" and count <= 2, fallback=0)
        async_func = AsyncWrap(reserve_async).when(allowed, fallback=0)
        self.assertEqual(0, sync_func("remote", count=1))
        self.assertEqual(0, await async_func("local", count=3))
        self.assertEqual(1, sync_func("local", count=1))
        self.assertEqual(2, await async_func("local", count=2))
        self.assertEqual([("local", 1), ("local", 2)], calls)

    async def test_ignore_exceptions_with_predicate(self) -> None:
        """Both wrappers skip the callback if the predicate returns false or raises a handled exception."""

        def positive(value: str) -> bool:
            return int(value) > 0

        async def positive_async(value: str) -> bool:
            return positive(value)

        callback = MagicMock(return_value="ok")
        sync_func = Wrap(callback).ignore_exceptions(predicate=positive, fallback="skip")
        async_func = AsyncWrap(callback).ignore_exceptions(predicate=positive_async, fallback="skip")
        for value, expected in (("1", "ok"), ("0", "skip"), ("invalid", "skip")):
            self.assertEqual(expected, sync_func(value))
            self.assertEqual(expected, await async_func(value))
        self.assertEqual([call("1"), call("1")], callback.call_args_list)

    def test_ignore_exceptions_with_giveup_callback(self) -> None:

        def fn(attempt: Attempt) -> str:
            if attempt.number == 1:
                raise RetryableError("busy")
            return "ok"

        def giveup_if_budget_exceeded(outcome: AttemptOutcome) -> object:
            raise TimeoutError

        policy = RetryPolicy(max_attempts=2, max_delay_secs=0)
        giveup = Wrap(giveup_if_budget_exceeded).ignore_exceptions(fallback=None)
        self.assertEqual("ok", call_with_retries(fn, policy, giveup=giveup))
        giveup = Wrap(giveup_if_budget_exceeded).ignore_exceptions(
            exceptions=(ConnectionError, TimeoutError), fallback="budget unavailable"
        )
        with self.assertRaises(RetryExhaustedError) as cm:
            call_with_retries(fn, policy, giveup=giveup)
        self.assertEqual("budget unavailable", cm.exception.outcome.giveup_reason)
        self.assertEqual(1, cm.exception.outcome.attempt.number)

    async def test_ignore_exceptions_when_logging_fails(self) -> None:
        """Ensure both wrappers return the fallback even if logging the callback failure raises a different exception."""

        def fail() -> int:
            raise TimeoutError("callback failed")

        log = MagicMock(spec=logging.Logger)
        log.exception.side_effect = RuntimeError
        sync_func = Wrap(fail).ignore_exceptions(exceptions=(TimeoutError,), log=log, fallback=-1)
        async_func = AsyncWrap(fail).ignore_exceptions(exceptions=(TimeoutError,), log=log, fallback=-1)
        self.assertEqual(-1, sync_func())
        log.exception.assert_called_once_with("Ignoring unexpected callback exception")
        log.exception.reset_mock()
        self.assertEqual(-1, await async_func())
        log.exception.assert_called_once_with("Ignoring unexpected callback exception")

    async def test_ignore_exceptions_with_sync_callbacks(self) -> None:

        def remaining(key: str) -> int:
            return int({"spent": "0", "invalid": "?"}[key])

        sync_func = Wrap(remaining).ignore_exceptions(exceptions=[KeyError], fallback=-1)
        async_func = AsyncWrap(remaining).ignore_exceptions(exceptions=[KeyError], fallback=-1)
        self.assertEqual(0, sync_func("spent"))
        self.assertEqual(0, await async_func("spent"))
        self.assertEqual(-1, sync_func("missing"))
        self.assertEqual(-1, await async_func("missing"))
        with self.assertRaises(ValueError):
            sync_func("invalid")
        with self.assertRaises(ValueError):
            await async_func("invalid")
        func = Wrap(remaining).ignore_exceptions(exceptions=[], fallback=-1)
        with self.assertRaises(KeyError):
            func("missing")

    async def test_ignore_exceptions_with_awaitable_results(self) -> None:

        async def check(reason: str | BaseException) -> str:
            if isinstance(reason, BaseException):
                raise reason
            else:
                return reason

        func = AsyncWrap(check).ignore_exceptions(fallback="myfallback")
        self.assertEqual("exhausted", await func("exhausted"))
        self.assertEqual("myfallback", await func(TimeoutError()))
        with self.assertRaises(asyncio.CancelledError):
            await func(asyncio.CancelledError())

        def check_awaitable(reason: str | BaseException) -> Awaitable[str]:
            return check(reason)

        func2 = AsyncWrap(check_awaitable).ignore_exceptions(exceptions=(TimeoutError,), fallback="unavailable")
        self.assertEqual("exhausted", await func2("exhausted"))
        self.assertEqual("unavailable", await func2(TimeoutError()))
        with self.assertRaises(ValueError):
            await func2(ValueError())

    async def test_as_retryable_with_retries(self) -> None:
        """Both templates retry a matching subclass with the original arguments."""
        policy = RetryPolicy(max_attempts=2, max_delay_secs=0)
        read = MagicMock(side_effect=[ConnectionRefusedError(), "ok"])
        read_async = AsyncMock(side_effect=[ConnectionRefusedError(), "ok"])
        sync_func = Wrap(read).as_retryable(retry_on=(ConnectionError,))
        async_func = AsyncWrap(read_async).as_retryable(retry_on=(ConnectionError,))
        self.assertEqual("ok", RetryTemplate(policy=policy).wraps(sync_func)("item", version=3))
        self.assertEqual("ok", await AsyncRetryTemplate(policy=policy).wraps(async_func)("item", version=3))
        expected = [call("item", version=3)] * 2
        self.assertEqual(expected, read.call_args_list)
        self.assertEqual(expected, read_async.await_args_list)

    async def test_as_retryable_with_predicate(self) -> None:
        """Preserve the accepted error as the cause and propagate the rejected error unchanged."""
        timeout, denied = TimeoutError(), PermissionError()
        read = MagicMock(side_effect=[timeout, denied])
        read_async = AsyncMock(side_effect=[timeout, denied])
        retry_if = MagicMock(side_effect=[True, False])
        retry_if_async = AsyncMock(side_effect=[True, False])
        sync_func = Wrap(read).as_retryable(retry_on=(OSError,), retry_if=retry_if)
        async_func = AsyncWrap(read_async).as_retryable(retry_on=(OSError,), retry_if=retry_if_async)

        with self.assertRaises(RetryableError) as cm:
            sync_func()
        self.assertIs(timeout, cm.exception.__cause__)
        with self.assertRaises(RetryableError) as cm:
            await async_func()
        self.assertIs(timeout, cm.exception.__cause__)
        with self.assertRaises(PermissionError) as rejected:
            sync_func()
        self.assertIs(denied, rejected.exception)
        with self.assertRaises(PermissionError) as rejected:
            await async_func()
        self.assertIs(denied, rejected.exception)
        self.assertEqual([call(timeout), call(denied)], retry_if.call_args_list)
        self.assertEqual([call(timeout), call(denied)], retry_if_async.await_args_list)

    async def test_as_retryable_bypasses_predicate(self) -> None:
        """Empty filters, nonmatches, explicit retry signals and cancellation bypass the predicate."""
        retry_if = MagicMock(return_value=True)
        for error, retry_on in (
            (TimeoutError(), ()),
            (PermissionError(), (ConnectionError,)),
            (RetryableError(), (Exception,)),
            (asyncio.CancelledError(), (Exception,)),
        ):
            with self.subTest(error=error, retry_on=retry_on):
                fn = MagicMock(side_effect=error)
                with self.assertRaises(type(error)) as cm:
                    Wrap(fn).as_retryable(retry_on=retry_on, retry_if=retry_if)()
                self.assertIs(error, cm.exception)
                with self.assertRaises(type(error)) as cm:
                    await AsyncWrap(fn).as_retryable(retry_on=retry_on, retry_if=retry_if)()
                self.assertIs(error, cm.exception)
        retry_if.assert_not_called()


#############################################################################
def decorrelated_jitter_backoff_strategy(context: BackoffContext) -> tuple[int, int]:
    """Decorrelated-jitter picks random sleep in [base, prev*3] with cap; next state is sleep."""
    attempt: Attempt = context.attempt
    policy: RetryPolicy = attempt.policy
    prev_sleep_nanos: int = policy.min_delay_nanos if attempt.number == 1 else context.curr_max_delay_nanos
    upper_bound: int = max(prev_sleep_nanos * 3, policy.min_delay_nanos)
    sample: int = context.rng.randint(policy.min_delay_nanos, upper_bound)
    sleep_nanos: int = min(policy.max_delay_nanos, sample)
    return sleep_nanos, sleep_nanos


def backoff_from_retryable_error(retry_after: Callable[[RetryableError], int]) -> BackoffStrategy:
    """Returns an immutable strategy whose sleep duration is derived from RetryableError, e.g. RetryableError.attachment."""

    def _strategy(context: BackoffContext) -> tuple[int, int]:
        sleep_nanos: int = retry_after(context.retryable_error)
        return max(0, sleep_nanos), context.curr_max_delay_nanos

    return _strategy


def retry_after_or_fallback_strategy(
    *,
    retry_after: Callable[[BackoffContext], int | None] = lambda backoff_context: getattr(
        backoff_context.retryable_error, "retry_after_nanos", None
    ),
    fallback: BackoffStrategy = full_jitter_backoff_strategy,
    max_jitter_nanos: int = 100 * 1_000_000,  # 100ms
    honor_timeout_secs: bool = True,
) -> BackoffStrategy:
    """Returns an (immutable) BackoffStrategy that honors RetryableError.retry_after_nanos if present (or the result of a
    custom ``retry_after`` callback), else delegates to fallback strategy. When retry_after_nanos is present, adds a random
    value in [0, max_jitter_nanos] as jitter. honor_timeout_secs clamps the final result.

    Interprets RetryableError.retry_after_nanos as a relative sleep duration (in nanoseconds) before the next attempt.

    For example, this can be used to handle the Retry-After header of HTTP 429 "Too Many Requests" responses.
    """
    max_jitter_nanos = max(0, max_jitter_nanos)

    def _strategy(context: BackoffContext) -> tuple[int, int]:
        curr_max_delay_nanos: int = context.curr_max_delay_nanos
        retry_after_nanos: int | None = retry_after(context)
        if retry_after_nanos is None:
            sleep_nanos, curr_max_delay_nanos = fallback(context)
        else:
            retry_after_nanos = max(0, retry_after_nanos)
            retry_after_nanos = max(retry_after_nanos, context.attempt.policy.min_delay_nanos)
            retry_after_nanos += context.rng.randint(0, max_jitter_nanos)
            sleep_nanos = retry_after_nanos
        if honor_timeout_secs:
            remaining_nanos: int = max(0, context.attempt.policy.timeout_nanos - context.elapsed_nanos - 1)
            sleep_nanos = min(sleep_nanos, remaining_nanos)
        return sleep_nanos, curr_max_delay_nanos

    return _strategy


def retry_after_backoff_strategy(
    *,
    retry_after: Callable[[BackoffContext], int | None] = lambda backoff_context: getattr(
        backoff_context.retryable_error, "retry_after_nanos", None
    ),
    delegate: BackoffStrategy = full_jitter_backoff_strategy,
    max_jitter_nanos: int = 100 * 1_000_000,  # 100ms
    honor_timeout_secs: bool = True,
) -> BackoffStrategy:
    """Returns an (immutable) BackoffStrategy that combines RetryableError.retry_after_nanos if present (or the result of a
    custom ``retry_after`` callback), and a delegate strategy; the combined sleep duration is the maximum of the delegate's
    sleep duration and retry_after_nanos (after applying jitter). When retry_after_nanos is present, adds a random value in
    [0, max_jitter_nanos] as jitter. honor_timeout_secs clamps the final result.

    Interprets RetryableError.retry_after_nanos as a relative sleep duration (in nanoseconds) before the next attempt.
    """
    max_jitter_nanos = max(0, max_jitter_nanos)

    def _strategy(context: BackoffContext) -> tuple[int, int]:
        sleep_nanos: int
        sleep_nanos, curr_max_delay_nanos = delegate(context)
        retry_after_nanos: int | None = retry_after(context)
        if retry_after_nanos is not None:
            retry_after_nanos = max(0, retry_after_nanos)
            retry_after_nanos = max(retry_after_nanos, context.attempt.policy.min_delay_nanos)
            retry_after_nanos += context.rng.randint(0, max_jitter_nanos)
            sleep_nanos = max(sleep_nanos, retry_after_nanos)
        if honor_timeout_secs:
            remaining_nanos: int = max(0, context.attempt.policy.timeout_nanos - context.elapsed_nanos - 1)
            sleep_nanos = min(sleep_nanos, remaining_nanos)
        return sleep_nanos, curr_max_delay_nanos

    return _strategy


def jitter_backoff_strategy(
    delegate: BackoffStrategy = full_jitter_backoff_strategy,
    *,
    max_jitter_nanos: int = 100 * 1_000_000,  # 100ms
) -> BackoffStrategy:
    """Returns an (immutable) BackoffStrategy that adds random jitter to another strategy."""
    max_jitter_nanos = max(0, max_jitter_nanos)

    def _strategy(context: BackoffContext) -> tuple[int, int]:
        sleep_nanos, curr_max_delay_nanos = delegate(context)
        sleep_nanos += context.rng.randint(0, max_jitter_nanos)
        return sleep_nanos, curr_max_delay_nanos

    return _strategy


def max_elapsed_backoff_strategy(delegate: BackoffStrategy = full_jitter_backoff_strategy) -> BackoffStrategy:
    """Returns an immutable BackoffStrategy that delegates to another strategy, and honors attempt.policy.timeout_secs."""

    def _strategy(context: BackoffContext) -> tuple[int, int]:
        sleep_nanos, curr_max_delay_nanos = delegate(context)
        remaining_nanos: int = max(0, context.attempt.policy.timeout_nanos - context.elapsed_nanos - 1)
        sleep_nanos = min(sleep_nanos, remaining_nanos)
        return sleep_nanos, curr_max_delay_nanos

    return _strategy


def random_backoff_strategy(context: BackoffContext) -> tuple[int, int]:
    policy: RetryPolicy = context.attempt.policy
    sleep_nanos: int = context.rng.randint(policy.min_delay_nanos, policy.max_delay_nanos)
    return sleep_nanos, context.curr_max_delay_nanos


def fixed_backoff_strategy(sleep_nanos: int) -> BackoffStrategy:
    """Returns an (immutable) BackoffStrategy that always sleeps a fixed number of nanoseconds."""
    sleep_nanos = max(0, sleep_nanos)

    def _strategy(context: BackoffContext) -> tuple[int, int]:
        return sleep_nanos, context.curr_max_delay_nanos

    return _strategy


def linear_backoff_strategy(
    *,
    start_sleep_nanos: int = 85 * 1_000_000,  # 85ms
    increment_sleep_nanos: int = 1 * 1_111_000_000,  # ~1.1s
    max_delay_nanos: int = 11 * 1_000_000_000,  # 11s
) -> BackoffStrategy:
    start_sleep_nanos = max(0, start_sleep_nanos)
    increment_sleep_nanos = max(0, increment_sleep_nanos)
    max_delay_nanos = max(0, max_delay_nanos)

    def _strategy(context: BackoffContext) -> tuple[int, int]:
        sleep_nanos = start_sleep_nanos + increment_sleep_nanos * (context.attempt.number - 1)
        sleep_nanos = min(sleep_nanos, max_delay_nanos)
        return sleep_nanos, context.curr_max_delay_nanos

    return _strategy


def chained_backoff_strategy(strategies: Iterable[BackoffStrategy]) -> BackoffStrategy:
    """Returns a BackoffStrategy that walks a list of other strategies by retry count, then sticks to the last strategy."""
    strategies = tuple(strategies)
    if not strategies:
        raise ValueError("chained_backoff_strategy requires at least one strategy")

    def _strategy(context: BackoffContext) -> tuple[int, int]:
        strategy = strategies[min(context.attempt.number - 1, len(strategies) - 1)]
        return strategy(context)

    return _strategy


def backoff_from_classifier(
    *,
    classifier: Callable[[BackoffContext], object] = lambda backoff_context: (
        backoff_context.retryable_error.category
        if backoff_context.retryable_error.category is not None
        else type(backoff_context.retryable_error.__cause__ or backoff_context.retryable_error)
    ),
    strategies: Mapping[object, BackoffStrategy] | None = None,
    fallback: BackoffStrategy = full_jitter_backoff_strategy,
) -> BackoffStrategy:
    """Returns a BackoffStrategy that uses the underlying strategy that corresponds to the retryable error category derived
    by the classifier. This keeps retry classification separate from backoff policy selection, making category-specific
    behavior declarative and easy to extend.

    Assumes ``classifier(context)`` returns a stable category and ``strategies`` maps categories to BackoffStrategy values.
    The default classifier uses the underlying exception ``retryable_error.category`` or type (``retryable_error.__cause__``
    when present).
    If ``strategies`` is ``None`` it behaves like an empty map; missing categories use ``fallback``.
    """

    def _strategy(context: BackoffContext) -> tuple[int, int]:
        error_category: object = classifier(context)
        strategy: BackoffStrategy = strategies.get(error_category, fallback) if strategies is not None else fallback
        return strategy(context)

    return _strategy


@final
class RetryableErrorCategory(Enum):
    """Example RetryableError categories."""

    CONCURRENCY = auto()
    SERVER_ISSUE = auto()
    THROTTLING = auto()
    TRANSIENT = auto()
    OTHER = auto()


def category_giveup(
    *, max_retries: dict[Any, int] | None = None, timeout_nanos: dict[Any, int] | None = None
) -> Callable[[AttemptOutcome], object | None]:
    """Returns a giveup function that enforces per-category retry and duration budgets.

    Gives up if the maximum number of retries of any error category is exceeded, or the maximum duration of any error
    category is exceeded. Supply a fresh copy of counters for each call_with_retries() invocation.
    """

    def _giveup(outcome: AttemptOutcome) -> object:
        assert isinstance(outcome.result, RetryableError)
        category: object = outcome.result.category
        if max_retries is not None:
            max_retries[category] -= 1
            if max_retries[category] < 0:
                return f"exceeded {category}"
        if timeout_nanos is not None:
            timeout_nanos[category] -= outcome.attempt_elapsed_nanos() + outcome.sleep_nanos
            if timeout_nanos[category] < 0:
                return f"exceeded {category}"
        return None  # don't give up retrying

    return _giveup


#############################################################################
MAX_ELAPSED_NANOS_FACTORY: Final[Callable[[], dict[RetryableErrorCategory | None, int]]] = {
    RetryableErrorCategory.CONCURRENCY: 1 * 1_000_000_000,
    RetryableErrorCategory.SERVER_ISSUE: 1 * 1_000_000_000,
    RetryableErrorCategory.THROTTLING: 1 * 1_000_000_000,
    RetryableErrorCategory.TRANSIENT: 5 * 1_000_000_000,
    RetryableErrorCategory.OTHER: 0 * 1_000_000_000,
    None: 0,
}.copy


class TestGiveupExamples(unittest.TestCase):
    def test_category_giveup(self) -> None:
        retried_after: list[int] = []

        def unreliable_operation(attempt: Attempt) -> str:
            if attempt.number <= 3:
                raise RetryableError(
                    display_msg="temporary failure connecting to foo.example.com",
                    category=RetryableErrorCategory.TRANSIENT,
                ) from ValueError("oops")
            return "ok"

        retry_policy = RetryPolicy(
            max_delay_secs=60,
            timeout_secs=600,
            timing=RetryTiming(sleep=lambda _nanos, attempt: retried_after.append(attempt.number)),
        )
        log = logging.getLogger(__name__)
        actual: str = call_with_retries(
            fn=unreliable_operation,
            policy=retry_policy,
            backoff=backoff_from_classifier(
                classifier=lambda backoff_context: backoff_context.retryable_error.category,
                strategies={
                    RetryableErrorCategory.THROTTLING: retry_after_or_fallback_strategy(),
                    RetryableErrorCategory.TRANSIENT: full_jitter_backoff_strategy,
                    RetryableErrorCategory.OTHER: lambda backoff_context: random_backoff_strategy(backoff_context),
                },
                fallback=full_jitter_backoff_strategy,
            ),
            giveup=category_giveup(
                max_retries={
                    RetryableErrorCategory.CONCURRENCY: 1,
                    RetryableErrorCategory.SERVER_ISSUE: 1,
                    RetryableErrorCategory.THROTTLING: 1,
                    RetryableErrorCategory.TRANSIENT: 5,
                    RetryableErrorCategory.OTHER: 0,
                    None: 0,
                },
                timeout_nanos=MAX_ELAPSED_NANOS_FACTORY(),
            ),
            log=log,
        )
        self.assertEqual("ok", actual)
        self.assertEqual([1, 2, 3], retried_after)

        retried_after.clear()
        with self.assertRaises(ValueError) as cm:
            _result: str = call_with_retries(
                fn=unreliable_operation,
                policy=retry_policy,
                giveup=category_giveup(
                    max_retries=defaultdict(
                        int,
                        {
                            RetryableErrorCategory.TRANSIENT: 1,
                        },
                    ),
                    timeout_nanos=defaultdict(
                        int,
                        {
                            RetryableErrorCategory.TRANSIENT: 1 * 1_000_000_000,
                        },
                    ),
                ),
                log=log,
            )
        self.assertIn("oops", cm.exception.args)
        self.assertEqual([1], retried_after)


#############################################################################
class RetryIntegrationExamples(unittest.TestCase):
    def demo_circuit_breaker(self) -> None:
        """Demonstrates how to integrate a circuit breaker."""

        import subprocess
        from typing import (
            cast,
        )

        import pybreaker  # type: ignore[import-not-found]  # see https://github.com/danielfm/pybreaker

        from bzfs_main.util.retry import (
            RetryableError,
            RetryPolicy,
            call_with_retries,
        )

        breaker = pybreaker.CircuitBreaker(fail_max=3, reset_timeout=60)
        # pybreaker default semantics: Calls pass through while the circuit is "closed". After fail_max failures, the circuit
        # "opens" and subsequently fails fast with CircuitBreakerError until reset_timeout elapses, at which point a trial
        # call is allowed to either close or re-open the circuit.
        # Also see https://martinfowler.com/bliki/CircuitBreaker.html

        def unreliable_operation(attempt: Attempt) -> str:
            # return run_some_ssh_cmd(attempt)  # may raise TimeoutError, CalledProcessError, OSError, etc.
            if attempt.number <= 100:
                raise OSError("temporary failure connecting to foo.example.com")
            return "ok"

        _T = TypeVar("_T")

        def circuit_breaker(fn: Callable[[Attempt], _T], breaker: pybreaker.CircuitBreaker) -> Callable[[Attempt], _T]:

            def _fn(attempt: Attempt) -> _T:
                try:
                    return cast(_T, breaker.call(fn, attempt))
                except pybreaker.CircuitBreakerError as exc:
                    raise RetryableError(display_msg="circuit breaker open") from exc
                except (TimeoutError, subprocess.CalledProcessError, OSError) as exc:
                    raise RetryableError(display_msg=type(exc).__name__) from exc

            return _fn

        def retry_after_circuit_breaker(breaker: pybreaker.CircuitBreaker) -> Callable[[BackoffContext], int | None]:

            def _retry_after(backoff_context: BackoffContext) -> int | None:
                return (
                    int(breaker.reset_timeout * 1_000_000_000)
                    if isinstance(backoff_context.retryable_error.__cause__, pybreaker.CircuitBreakerError)
                    else None
                )

            return _retry_after

        retry_policy = RetryPolicy(
            max_delay_secs=60,
            timeout_secs=600,
        )
        log = logging.getLogger(__name__)
        _result: str = call_with_retries(
            fn=circuit_breaker(unreliable_operation, breaker),
            policy=retry_policy,
            backoff=retry_after_or_fallback_strategy(retry_after=retry_after_circuit_breaker(breaker)),
            log=log,
        )

    def demo_rate_limits_and_retry_after(self) -> None:
        """Demonstrates how to integrate rate limits and honoring a Retry-After delay."""
        import subprocess

        import limits  # type: ignore[import-not-found]  # see https://github.com/alisaifee/limits

        from bzfs_main.util.retry import (
            RetryableError,
            RetryPolicy,
            call_with_retries,
        )

        limiter = limits.strategies.MovingWindowRateLimiter(limits.storage.MemoryStorage())
        limit = limits.parse("5/second")
        # ``limits`` library default semantics of moving-window algorithm: each key tracks timestamped hits and allows at
        # most 5 hits per 1-second window. The limiter rejects a hit when the Nth most-recent entry is still within the
        # window (i.e., it would exceed the limit).

        def unreliable_operation(attempt: Attempt) -> str:
            try:
                # return run_some_ssh_cmd(attempt)  # may raise TimeoutError, CalledProcessError, etc.
                if attempt.number == 1:
                    exc = OSError("HTTP 429 Too Many Requests")
                    setattr(exc, "retry_after_secs", 2.0)  # noqa: B010
                    raise exc
                if attempt.number <= 100:
                    raise OSError("temporary failure connecting to foo.example.com")
                return "ok"
            except (TimeoutError, subprocess.CalledProcessError, OSError) as exc:
                raise RetryableError(display_msg=type(exc).__name__) from exc

        def retry_after(backoff_context: BackoffContext) -> int | None:
            retry_after_secs: object = getattr(backoff_context.retryable_error.__cause__, "retry_after_secs", None)
            if isinstance(retry_after_secs, (int, float)):
                return max(0, int(retry_after_secs * 1_000_000_000))  # relative delay in nanoseconds
            return None

        def rate_limited(
            limiter: limits.strategies.MovingWindowRateLimiter, limit: limits.RateLimitItem, *identifiers: str
        ) -> Callable[[Attempt], int]:

            def _before_attempt(attempt: Attempt) -> int:
                timing: RetryTiming = attempt.policy.timing
                while True:
                    if timing.is_terminated(attempt):
                        raise RetryableError(display_msg="terminated before attempt") from RetryTerminationError()
                    if limiter.hit(limit, *identifiers):
                        return 0
                    window = limiter.get_window_stats(limit, *identifiers)
                    if window.remaining > 0:
                        continue  # capacity became available between hit() and get_window_stats()
                    delay_nanos = int(1_000_000_000 * (window.reset_time - time.time()))
                    timing.sleep(max(1_000_000, delay_nanos), attempt)  # avoid spinning

            return _before_attempt

        retry_policy = RetryPolicy(
            timeout_secs=600,
        )
        log = logging.getLogger(__name__)
        _result: str = call_with_retries(
            fn=unreliable_operation,
            policy=retry_policy,
            before_attempt=rate_limited(limiter, limit, "ssh", "host1.example.com"),
            backoff=retry_after_or_fallback_strategy(retry_after=retry_after),
            log=log,
        )

    def demo_prometheus_metrics(self) -> None:
        """Demonstrates collecting retry latency/failure metrics via an `after_attempt` Prometheus textfile exporter;
        Also demonstrates passing Prometheus labels once per invocation via `call_context` parameter."""

        from dataclasses import (
            dataclass,
        )

        import prometheus_client  # type: ignore[import-not-found]  # https://github.com/prometheus/client_python

        from bzfs_main.util.retry import (
            RetryableError,
            RetryPolicy,
            call_with_retries,
        )

        @dataclass(frozen=True)
        class RequestLabels:
            """Prometheus labels."""

            service: str
            method: str
            route: str  # keep low-cardinality labels; avoid full URLs / user ids

        # Production services typically expose metrics to Prometheus via either an HTTP /metrics endpoint, or by writing a
        # `.prom` file for the node_exporter textfile collector. This example uses the textfile approach.
        registry = prometheus_client.CollectorRegistry()

        call_outcomes_total = prometheus_client.Counter(
            "web_client_call_outcomes_total",
            "Number of calls, labeled by final retry-loop outcome.",
            ["service", "method", "route", "outcome"],
            registry=registry,
        )
        call_duration_seconds = prometheus_client.Histogram(
            "web_client_call_duration_seconds",
            "Total time spent in call_with_retries() until final outcome.",
            ["service", "method", "route", "outcome"],
            # Typical production-ish latency buckets (seconds).
            buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
            registry=registry,
        )
        retries_per_call = prometheus_client.Histogram(
            "web_client_retries_per_call",
            "Retries per call_with_retries() invocation (attempt.number - 1 on the final attempt).",
            ["service", "method", "route", "outcome"],
            buckets=(0, 1, 2, 3, 4, 5, 8, 13),
            registry=registry,
        )

        attempt_outcomes_total = prometheus_client.Counter(
            "web_client_attempt_outcomes_total",
            "Number of attempt outcomes, including failed admissions.",
            ["service", "method", "route", "outcome"],
            registry=registry,
        )
        attempt_duration_seconds = prometheus_client.Histogram(
            "web_client_attempt_duration_seconds",
            "Attempt duration at each reported outcome.",
            ["service", "method", "route", "outcome"],
            buckets=(0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0),
            registry=registry,
        )
        backoff_sleep_seconds = prometheus_client.Histogram(
            "web_client_backoff_sleep_seconds",
            "Backoff sleep duration between attempts (0 on non-sleeping outcomes).",
            ["service", "method", "route"],
            buckets=(0.0, 0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.0, 5.0, 10.0),
            registry=registry,
        )
        retryable_errors_total = prometheus_client.Counter(
            "web_client_retryable_errors_total",
            "Retryable failure notifications by error type (keep low-cardinality).",
            ["service", "method", "route", "error_type"],
            registry=registry,
        )

        # In production you'd usually export periodically from a background task/thread, but this example keeps everything
        # within `after_attempt` for simplicity.
        prom_path: str = "/var/lib/node_exporter/textfile_collector/web_client_retry.prom"
        export_interval_nanos: int = 5 * 1_000_000_000
        last_export_time_nanos: int = 0

        def after_attempt_prometheus(outcome: AttemptOutcome) -> None:
            nonlocal last_export_time_nanos
            context = outcome.attempt.call_context
            assert isinstance(context, RequestLabels)
            labels: dict[str, str] = {"service": context.service, "method": context.method, "route": context.route}

            # An interrupted retry can report two outcomes for one attempt. Use on_fn_exit to count actual fn calls.
            if outcome.is_success:
                outcome_label = "success"
            elif not outcome.is_final:
                outcome_label = "retryable_error"
            elif not outcome.is_exhausted:
                outcome_label = "permanent_error"
            elif outcome.is_terminated:
                outcome_label = "terminated"
            elif outcome.giveup_reason is not None:
                outcome_label = "giveup"
            else:
                outcome_label = "exhausted"

            attempt_outcomes_total.labels(**labels, outcome=outcome_label).inc()
            attempt_duration_seconds.labels(**labels, outcome=outcome_label).observe(
                outcome.attempt_elapsed_nanos() / 1_000_000_000
            )
            backoff_sleep_seconds.labels(**labels).observe(outcome.sleep_nanos / 1_000_000_000)

            if not outcome.is_success and isinstance(outcome.result, RetryableError):
                cause = outcome.result.__cause__
                error_type = type(cause if cause is not None else outcome.result).__name__
                retryable_errors_total.labels(**labels, error_type=error_type).inc()

            if outcome.is_final:
                call_outcomes_total.labels(**labels, outcome=outcome_label).inc()
                call_duration_seconds.labels(**labels, outcome=outcome_label).observe(outcome.elapsed_nanos / 1_000_000_000)
                retries_per_call.labels(**labels, outcome=outcome_label).observe(outcome.attempt.number - 1)

            now_nanos: int = time.monotonic_ns()
            if now_nanos - last_export_time_nanos >= export_interval_nanos:
                last_export_time_nanos = now_nanos
                # Export metrics in Prometheus text exposition format for the node_exporter textfile collector
                prometheus_client.exposition.write_to_textfile(prom_path, registry)

        def web_call(attempt: Attempt) -> str:
            """Executes a single outbound request attempt; maps transient errors into RetryableError for retry."""
            import http.client
            import socket

            try:
                # Example only:
                # status_code, body = http_get("https://widgets.example.com/v1/widgets/123", timeout=..., headers=...)
                if attempt.number <= 2:
                    raise socket.timeout("upstream timed out")
                return "ok"
            except (http.client.HTTPException, OSError) as exc:
                # Keep the display_msg low-cardinality; use it for logs, not as a metric label.
                raise RetryableError(display_msg=type(exc).__name__) from exc

        retry_policy = RetryPolicy(
            max_attempts=6,
            min_delay_secs=0.05,
            initial_max_delay_secs=0.05,
            max_delay_secs=1,
            timeout_secs=10,
        )
        after_attempt = multi_after_attempt([after_attempt_log_failure, after_attempt_prometheus])
        log = logging.getLogger(__name__)
        _result1: str = call_with_retries(
            fn=web_call,
            policy=retry_policy,
            after_attempt=after_attempt,
            log=log,
            call_context=RequestLabels("widgets-api", "GET", "/v1/widgets/{id}"),
        )
        _result2: str = call_with_retries(
            fn=lambda _attempt: "ok",  # inventory lookup succeeds on the first attempt
            policy=retry_policy,
            after_attempt=after_attempt,
            log=log,
            call_context=RequestLabels("inventory-api", "HEAD", "/v1/items/{sku}"),
        )


#############################################################################
class TestMiscBackoffStrategies(unittest.TestCase):
    def test_linear_backoff_strategy(self) -> None:
        strategy = linear_backoff_strategy(
            start_sleep_nanos=1_000_000_000, increment_sleep_nanos=2_000_000_000, max_delay_nanos=5_000_000_000
        )
        sleeps, mock_sleep = self._run_and_collect_sleep_nanos(backoff_strategy=strategy, failures=4)
        self.assertEqual([1_000_000_000, 3_000_000_000, 5_000_000_000, 5_000_000_000], sleeps)
        self.assertEqual(4, mock_sleep.call_count)

    def test_backoff_from_retryable_error_receives_retryable_error_with_cause(self) -> None:
        strategy = backoff_from_retryable_error(
            lambda err: 7_000_000_000 if isinstance(err.__cause__, ValueError) else 11_000_000_000
        )
        sleeps, mock_sleep = self._run_and_collect_sleep_nanos(backoff_strategy=strategy, failures=1, with_cause=True)
        self.assertEqual([7_000_000_000], sleeps)
        self.assertEqual(1, mock_sleep.call_count)

    def test_backoff_from_retryable_error_receives_retryable_error_without_cause(self) -> None:
        strategy = backoff_from_retryable_error(
            lambda err: 7_000_000_000 if isinstance(err.__cause__, ValueError) else 11_000_000_000
        )
        sleeps, mock_sleep = self._run_and_collect_sleep_nanos(backoff_strategy=strategy, failures=1, with_cause=False)
        self.assertEqual([11_000_000_000], sleeps)
        self.assertEqual(1, mock_sleep.call_count)

    def test_retry_after_or_fallback_strategy_delegates_when_retry_after_is_none(self) -> None:
        policy = RetryPolicy(max_attempts=1, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=10)
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=policy,
            log=None,
            call_context=None,
        )
        err = RetryableError("fail")
        rng = random.Random(0)

        delegate = MagicMock(return_value=(111, 222))
        backoff_strategy: BackoffStrategy = retry_after_or_fallback_strategy(fallback=delegate)
        context = BackoffContext(attempt, 123, rng, 0, err)
        sleep_nanos, next_curr_max = backoff_strategy(context)
        self.assertEqual(111, sleep_nanos)
        self.assertEqual(222, next_curr_max)
        delegate.assert_called_once()
        (delegate_context,) = delegate.call_args.args
        self.assertIs(attempt, delegate_context.attempt)
        self.assertEqual(123, delegate_context.curr_max_delay_nanos)
        self.assertIs(rng, delegate_context.rng)
        self.assertEqual(0, delegate_context.elapsed_nanos)
        self.assertIs(err, delegate_context.retryable_error)

    def test_retry_after_or_fallback_strategy_does_not_delegate_when_retry_after_is_present(self) -> None:
        policy = RetryPolicy(max_attempts=1, min_delay_secs=10, initial_max_delay_secs=0, max_delay_secs=10)
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=policy,
            log=None,
            call_context=None,
        )
        err = RetryableError("fail")
        setattr(err, "retry_after_nanos", 500)  # noqa: B010
        rng = random.Random(0)

        delegate = MagicMock(side_effect=AssertionError("delegate must not be called"))
        backoff_strategy: BackoffStrategy = retry_after_or_fallback_strategy(fallback=delegate)
        sleep_nanos, next_curr_max = backoff_strategy(BackoffContext(attempt, 123, rng, 0, err))
        max_jitter_nanos: int = 100 * 1_000_000
        self.assertGreaterEqual(sleep_nanos, policy.min_delay_nanos)
        self.assertLessEqual(sleep_nanos, policy.min_delay_nanos + max_jitter_nanos)
        self.assertEqual(123, next_curr_max)
        delegate.assert_not_called()

    def test_retry_after_backoff_strategy_uses_max_of_delegate_and_retry_after_and_honors_max_elapsed(self) -> None:
        policy = RetryPolicy(
            max_attempts=1,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=10,
            timeout_secs=1,
        )
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=policy,
            log=None,
            call_context=None,
        )
        elapsed_nanos: int = policy.timeout_nanos - 300

        for retry_after_nanos, expected_sleep_nanos in [(500, 300 - 1), (50, 100)]:
            with self.subTest(retry_after_nanos=retry_after_nanos):
                err = RetryableError("fail")
                setattr(err, "retry_after_nanos", retry_after_nanos)  # noqa: B010
                rng = random.Random(0)
                delegate = MagicMock(return_value=(100, 222))

                backoff_strategy: BackoffStrategy = retry_after_backoff_strategy(
                    retry_after=lambda backoff_context: getattr(backoff_context.retryable_error, "retry_after_nanos", None),
                    delegate=delegate,
                    max_jitter_nanos=0,
                    honor_timeout_secs=True,
                )
                context = BackoffContext(attempt, 123, rng, elapsed_nanos, err)
                sleep_nanos, next_curr_max = backoff_strategy(context)
                self.assertEqual(expected_sleep_nanos, sleep_nanos)
                self.assertEqual(222, next_curr_max)
                delegate.assert_called_once()
                (delegate_context,) = delegate.call_args.args
                self.assertIs(attempt, delegate_context.attempt)
                self.assertEqual(123, delegate_context.curr_max_delay_nanos)
                self.assertIs(rng, delegate_context.rng)
                self.assertEqual(elapsed_nanos, delegate_context.elapsed_nanos)
                self.assertIs(err, delegate_context.retryable_error)

    def test_jitter_backoff_strategy_adds_jitter_and_preserves_curr_max_delay_nanos(self) -> None:
        policy = RetryPolicy(max_attempts=1, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=10)
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=policy,
            log=None,
            call_context=None,
        )
        err = RetryableError("fail")

        for max_jitter_nanos, expected_upper_bound, expected_jitter_nanos in [(10, 10, 7), (-5, 0, 0)]:
            with self.subTest(max_jitter_nanos=max_jitter_nanos):
                rng = MagicMock(spec=random.Random)
                rng.randint.return_value = expected_jitter_nanos
                delegate = MagicMock(return_value=(100, 222))
                backoff_strategy: BackoffStrategy = jitter_backoff_strategy(
                    delegate=delegate, max_jitter_nanos=max_jitter_nanos
                )
                context = BackoffContext(attempt, 123, rng, 0, err)
                sleep_nanos, next_curr_max = backoff_strategy(context)
                self.assertEqual(100 + expected_jitter_nanos, sleep_nanos)
                self.assertEqual(222, next_curr_max)
                delegate.assert_called_once_with(context)
                rng.randint.assert_called_once_with(0, expected_upper_bound)

    def test_honor_max_elapsed_backoff_strategy_clamps_sleep_to_remaining_time_budget(self) -> None:
        policy = RetryPolicy(
            max_attempts=1,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=10,
            timeout_secs=1,
        )
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=policy,
            log=None,
            call_context=None,
        )
        err = RetryableError("fail")
        rng = random.Random(0)

        delegate = MagicMock(return_value=(500, 222))
        backoff_strategy: BackoffStrategy = max_elapsed_backoff_strategy(delegate=delegate)

        elapsed_nanos = policy.timeout_nanos - 300
        context = BackoffContext(attempt, 123, rng, elapsed_nanos, err)
        sleep_nanos, next_curr_max = backoff_strategy(context)
        self.assertEqual(300 - 1, sleep_nanos)
        self.assertEqual(222, next_curr_max)
        delegate.assert_called_once()
        (delegate_context,) = delegate.call_args.args
        self.assertIs(attempt, delegate_context.attempt)
        self.assertEqual(123, delegate_context.curr_max_delay_nanos)
        self.assertIs(rng, delegate_context.rng)
        self.assertEqual(elapsed_nanos, delegate_context.elapsed_nanos)
        self.assertIs(err, delegate_context.retryable_error)

        delegate.reset_mock()
        delegate.return_value = (100, 333)
        context = BackoffContext(attempt, 123, rng, 0, err)
        sleep_nanos, next_curr_max = backoff_strategy(context)
        self.assertEqual(100, sleep_nanos)
        self.assertEqual(333, next_curr_max)
        delegate.assert_called_once()
        (delegate_context,) = delegate.call_args.args
        self.assertIs(attempt, delegate_context.attempt)
        self.assertEqual(123, delegate_context.curr_max_delay_nanos)
        self.assertIs(rng, delegate_context.rng)
        self.assertEqual(0, delegate_context.elapsed_nanos)
        self.assertIs(err, delegate_context.retryable_error)

        delegate.reset_mock()
        delegate.return_value = (100, 444)
        elapsed_nanos = policy.timeout_nanos + 1
        context = BackoffContext(attempt, 123, rng, elapsed_nanos, err)
        sleep_nanos, next_curr_max = backoff_strategy(context)
        self.assertEqual(0, sleep_nanos)
        self.assertEqual(444, next_curr_max)
        delegate.assert_called_once()
        (delegate_context,) = delegate.call_args.args
        self.assertIs(attempt, delegate_context.attempt)
        self.assertEqual(123, delegate_context.curr_max_delay_nanos)
        self.assertIs(rng, delegate_context.rng)
        self.assertEqual(elapsed_nanos, delegate_context.elapsed_nanos)
        self.assertIs(err, delegate_context.retryable_error)

    def test_chained_backoff_strategy(self) -> None:
        chained = chained_backoff_strategy(
            [
                fixed_backoff_strategy(1_000_000_000),
                fixed_backoff_strategy(2_000_000_000),
                fixed_backoff_strategy(3_000_000_000),
            ]
        )
        sleeps, mock_sleep = self._run_and_collect_sleep_nanos(backoff_strategy=chained, failures=4)
        self.assertEqual([1_000_000_000, 2_000_000_000, 3_000_000_000, 3_000_000_000], sleeps)
        self.assertEqual(4, mock_sleep.call_count)

    def test_backoff_from_classifier_selects_category_strategy(self) -> None:
        policy = RetryPolicy(max_attempts=1, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=10)
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=policy,
            log=None,
            call_context=None,
        )
        err = RetryableError("fail")
        rng = random.Random(0)
        context = BackoffContext(attempt, 123, rng, 50, err)

        classifier = MagicMock(return_value=RetryableErrorCategory.THROTTLING)
        category_strategy = MagicMock(return_value=(111, 222))
        fallback = MagicMock(return_value=(333, 444))

        strategy = backoff_from_classifier(
            classifier=classifier,
            strategies={RetryableErrorCategory.THROTTLING: category_strategy},
            fallback=fallback,
        )
        sleep_nanos, next_curr_max = strategy(context)
        self.assertEqual(111, sleep_nanos)
        self.assertEqual(222, next_curr_max)
        classifier.assert_called_once_with(context)
        category_strategy.assert_called_once_with(context)
        fallback.assert_not_called()

    def test_backoff_from_classifier_uses_fallback_when_category_is_missing(self) -> None:
        policy = RetryPolicy(max_attempts=1, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=10)
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=policy,
            log=None,
            call_context=None,
        )
        err = RetryableError("fail")
        rng = random.Random(0)
        context = BackoffContext(attempt, 123, rng, 50, err)

        classifier = MagicMock(return_value=RetryableErrorCategory.OTHER)
        mapped_strategy = MagicMock(return_value=(111, 222))
        fallback = MagicMock(return_value=(333, 444))

        strategy = backoff_from_classifier(
            classifier=classifier,
            strategies={RetryableErrorCategory.THROTTLING: mapped_strategy},
            fallback=fallback,
        )
        sleep_nanos, next_curr_max = strategy(context)
        self.assertEqual(333, sleep_nanos)
        self.assertEqual(444, next_curr_max)
        classifier.assert_called_once_with(context)
        mapped_strategy.assert_not_called()
        fallback.assert_called_once_with(context)

    def test_backoff_from_classifier_treats_none_strategies_as_empty_map(self) -> None:
        policy = RetryPolicy(max_attempts=1, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=10)
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=policy,
            log=None,
            call_context=None,
        )
        err = RetryableError("fail")
        rng = random.Random(0)
        context = BackoffContext(attempt, 123, rng, 50, err)

        classifier = MagicMock(return_value=RetryableErrorCategory.OTHER)
        fallback = MagicMock(return_value=(555, 666))
        strategy = backoff_from_classifier(
            classifier=classifier,
            fallback=fallback,
        )
        sleep_nanos, next_curr_max = strategy(context)
        self.assertEqual(555, sleep_nanos)
        self.assertEqual(666, next_curr_max)
        classifier.assert_called_once_with(context)
        fallback.assert_called_once_with(context)

    def test_backoff_from_classifier_default_classifier_prefers_underlying_cause_type(self) -> None:
        policy = RetryPolicy(max_attempts=1, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=10)
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=policy,
            log=None,
            call_context=None,
        )
        try:
            raise RetryableError("fail") from ValueError("boom")
        except RetryableError as err:
            context = BackoffContext(attempt, 123, random.Random(0), 50, err)

        category_strategy = MagicMock(return_value=(111, 222))
        fallback = MagicMock(return_value=(333, 444))
        strategy = backoff_from_classifier(strategies={ValueError: category_strategy}, fallback=fallback)
        sleep_nanos, next_curr_max = strategy(context)
        self.assertEqual(111, sleep_nanos)
        self.assertEqual(222, next_curr_max)
        category_strategy.assert_called_once_with(context)
        fallback.assert_not_called()

    def test_backoff_from_classifier_default_classifier_uses_retryable_error_type_without_cause(self) -> None:
        policy = RetryPolicy(max_attempts=1, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=10)
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=policy,
            log=None,
            call_context=None,
        )
        err = RetryableError("fail")
        context = BackoffContext(attempt, 123, random.Random(0), 50, err)

        category_strategy = MagicMock(return_value=(555, 666))
        fallback = MagicMock(return_value=(333, 444))
        strategy = backoff_from_classifier(strategies={RetryableError: category_strategy}, fallback=fallback)
        sleep_nanos, next_curr_max = strategy(context)
        self.assertEqual(555, sleep_nanos)
        self.assertEqual(666, next_curr_max)
        category_strategy.assert_called_once_with(context)
        fallback.assert_not_called()

    def _run_and_collect_sleep_nanos(
        self,
        *,
        backoff_strategy: BackoffStrategy,
        failures: int,
        with_cause: bool = True,
    ) -> tuple[list[int], MagicMock]:
        """Runs a few retries and collects AttemptOutcome.sleep_nanos for each retry."""
        mock_sleep = MagicMock()
        retry_policy = RetryPolicy(
            max_attempts=failures + 1,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=10,
            timing=RetryTiming(sleep=mock_sleep),
        )
        sleep_nanos: list[int] = []

        def fn(attempt: Attempt) -> str:
            if attempt.number <= failures:
                if with_cause:
                    raise RetryableError("fail") from ValueError("boom")
                raise RetryableError("fail")
            return "ok"

        def after_attempt(outcome: AttemptOutcome) -> None:
            if not outcome.is_final:
                sleep_nanos.append(outcome.sleep_nanos)

        call_with_retries(fn, policy=retry_policy, backoff=backoff_strategy, after_attempt=after_attempt, log=None)
        return sleep_nanos, mock_sleep

    def test_call_with_retries_using_decorrelated_jitter_as_custom_backoff_strategy(self) -> None:
        """Ensures decorrelated-jitter can be used as a custom backoff_strategy."""
        rng = MagicMock(spec=random.Random)
        rng.randint.side_effect = [5, 6]
        rng_factory = MagicMock(return_value=rng)
        seen_state: list[int] = []

        def recording_strategy(context: BackoffContext) -> tuple[int, int]:
            seen_state.append(context.curr_max_delay_nanos)
            return decorrelated_jitter_backoff_strategy(context)

        retry_policy = RetryPolicy(
            max_attempts=4,
            min_delay_secs=4e-9,  # 4ns base
            initial_max_delay_secs=8e-9,  # intentionally != base; impl should still start at base
            max_delay_secs=16e-9,  # 16ns cap
            timeout_secs=1,
            exponential_base=2,
            timing=RetryTiming(rng=rng_factory),
        )
        calls: list[int] = []
        retry_sleep_nanos: list[int] = []

        def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            if attempt.number <= 2:
                raise RetryableError("fail") from ValueError("boom")
            return "ok"

        def after_attempt(outcome: AttemptOutcome) -> None:
            self.assertFalse(outcome.is_terminated)
            self.assertIsNone(outcome.giveup_reason)
            if not outcome.is_final:
                retry_sleep_nanos.append(outcome.sleep_nanos)
                self.assertIsInstance(outcome.result, RetryableError)
                self.assertGreaterEqual(outcome.elapsed_nanos, 0)
            self.assertIsNone(outcome.attempt.log)

        actual = call_with_retries(
            fn,
            policy=retry_policy,
            backoff=recording_strategy,
            after_attempt=after_attempt,
            log=None,
        )

        self.assertEqual("ok", actual)
        self.assertEqual([1, 2, 3], calls)
        rng_factory.assert_called_once_with()
        self.assertEqual([call(4, 12), call(4, 15)], rng.randint.call_args_list)
        self.assertEqual([retry_policy.initial_max_delay_nanos, 5], seen_state)
        self.assertEqual([5, 6], retry_sleep_nanos)


#############################################################################
_T = TypeVar("_T")
ExceptionPredicate = Union[bool, Callable[[BaseException], bool]]  # Type alias


def call_with_exception_handlers(
    fn: Callable[[], _T],  # typically a lambda
    *,
    continue_scanning_if_no_predicate_matches: bool = False,
    handlers: Mapping[type[BaseException], Sequence[tuple[ExceptionPredicate, Callable[[BaseException], _T]]]],
) -> _T:
    """Convenience function that calls ``fn`` and returns its result; on exception runs the first matching handler in a per-
    exception handler chain; composes independent handlers via predicates into one function, in Event-Predicate-Action style.

    Lookup uses the exception type's Method Resolution Order (most-specific class in the exception class hierarchy wins). For
    the first class that exists as a key in ``handlers``, its chain is scanned in order. Each chain element is
    ``(predicate, handler)`` where ``predicate`` is either ``True`` (always matches), ``False`` (disabled), or
    ``predicate(exc) -> bool``. The first matching handler is called with the exception and its return value is returned. If
    no predicate matches then, by default, the original exception is re-raised and no less-specific handler chains are
    consulted. Set ``continue_scanning_if_no_predicate_matches=True`` to continue scanning exception base classes instead.

    Typically (but not necessarily) the handler raises a ``RetryableError``, via ``raise_retryable_error_from`` or similar.
    Or it may raise another exception type (which will not be retried), or even return a fallback value instead of raising.

    Example: turn transient ssh/zfs command failures into RetryableError for call_with_retries(), including feature flags:

        def run_remote(attempt: Attempt) -> str:
            p = subprocess.run(["ssh", "foo.example.com", "zfs", "list", "-H"], text=True, capture_output=True, check=True)
            return p.stdout

        def fn(attempt: Attempt) -> str:
            return call_with_exception_handlers(
                fn=lambda: run_remote(attempt),
                handlers={
                    TimeoutError: [(True, raise_retryable_error_from)],
                    ConnectionResetError: [(True, lambda exc: raise_retryable_error_from(exc, display_msg="ssh reset"))],
                    subprocess.CalledProcessError: [
                        (lambda exc: exc.returncode == 255, lambda exc: raise_retryable_error_from(exc, display_msg="ssh error")),
                        (lambda exc: "cannot receive" in (exc.stderr or ""), lambda exc: raise_retryable_error_from(exc, display_msg="zfs recv")),
                    ],
                    OSError: [
                        (lambda exc: getattr(exc, "errno", None) in {errno.ETIMEDOUT, errno.EHOSTUNREACH},
                         lambda exc: raise_retryable_error_from(exc, display_msg=f"network: {exc}")),
                        (False, lambda exc: raise_retryable_error_from(exc, display_msg="disabled handler example")),
                    ],
                },
            )

        stdout: str = call_with_retries(fn=fn, policy=RetryPolicy(max_attempts=4))

    Example: return a fallback value (no retry loop required):

        def read_optional_file(path: str) -> str:
            return call_with_exception_handlers(
                fn=lambda: open(path, encoding="utf-8").read(),
                handlers={FileNotFoundError: [(True, lambda _exc: "")]},
            )
    """
    try:
        return fn()
    except BaseException as exc:
        for cls in type(exc).__mro__:
            handler_chain = handlers.get(cls)
            if handler_chain is not None:
                for predicate, handler in handler_chain:
                    if predicate is True or (predicate is not False and predicate(exc)):
                        return handler(exc)
                if not continue_scanning_if_no_predicate_matches:
                    raise
        raise


#############################################################################
class TestCallWithExceptionHandlers(unittest.TestCase):
    def test_call_with_exception_handlers_success_returns_value(self) -> None:
        self.assertEqual("ok", call_with_exception_handlers(lambda: "ok", handlers={}))

    def test_call_with_exception_handlers_no_match_reraises_original_exception(self) -> None:
        err = ValueError("x")

        def fn() -> None:
            raise err

        with self.assertRaises(ValueError) as cm:
            call_with_exception_handlers(fn, handlers={KeyError: [(True, raise_retryable_error_from)]})
        self.assertIs(err, cm.exception)

    def test_call_with_exception_handlers_uses_base_class_handler_if_needed(self) -> None:
        calls: list[str] = []

        def fn() -> str:
            raise KeyError("x")

        def handler(exc: BaseException) -> str:
            calls.append(type(exc).__name__)
            return "handled"

        self.assertEqual(
            "handled",
            call_with_exception_handlers(
                fn,
                handlers={
                    Exception: [(True, lambda exc: handler(exc))],
                    OSError: [(True, lambda exc: raise_retryable_error_from(exc, display_msg=f"OSError: {exc}"))],
                },
            ),
        )
        self.assertEqual(["KeyError"], calls)

    def test_call_with_exception_handlers_uses_most_specific_handler(self) -> None:
        calls: list[str] = []

        def fn() -> str:
            raise KeyError("x")

        def base_handler(_exc: BaseException) -> str:
            calls.append("base")
            return "base"

        def key_handler(_exc: BaseException) -> str:
            calls.append("key")
            return "key"

        self.assertEqual(
            "key",
            call_with_exception_handlers(
                fn,
                handlers={
                    Exception: [(True, base_handler)],
                    KeyError: [(True, key_handler)],
                },
            ),
        )
        self.assertEqual(["key"], calls)

    def test_call_with_exception_handlers_raise_retryable_error_from(self) -> None:
        err = KeyError("x")

        def fn() -> None:
            raise err

        with self.assertRaises(RetryableError) as cm:
            call_with_exception_handlers(fn, handlers={KeyError: [(True, raise_retryable_error_from)]})
        self.assertIs(err, cm.exception.__cause__)
        self.assertEqual((), cm.exception.args)
        self.assertEqual("KeyError", cm.exception.display_msg_str())

    def test_call_with_exception_handlers_propagates_handler_exception(self) -> None:
        err = KeyError("x")

        def fn() -> None:
            raise err

        def handler(exc: BaseException) -> None:
            self.assertIs(err, exc)
            raise RetryableError("boom") from exc

        with self.assertRaises(RetryableError) as cm:
            call_with_exception_handlers(fn, handlers={KeyError: [(True, handler)]})
        self.assertIs(err, cm.exception.__cause__)

    def test_call_with_exception_handlers_predicate_types_and_order(self) -> None:
        calls: list[str] = []
        err = OSError("network glitch")

        def fn() -> str:
            raise err

        def pred_false(_exc: BaseException) -> bool:
            calls.append("pred_false")
            return False

        def handler(_exc: BaseException) -> str:
            calls.append("handler")
            return "handled"

        def handler_disabled(_exc: BaseException) -> str:
            calls.append("handler_disabled")
            return "disabled"

        self.assertEqual(
            "handled",
            call_with_exception_handlers(
                fn,
                handlers={
                    OSError: [
                        (False, handler_disabled),
                        (pred_false, handler_disabled),
                        (True, handler),
                    ],
                },
            ),
        )
        self.assertEqual(["pred_false", "handler"], calls)

    def test_call_with_exception_handlers_callable_predicate_true_runs_handler(self) -> None:
        calls: list[str] = []
        err = OSError("network glitch")

        def fn() -> str:
            raise err

        def pred_true(_exc: BaseException) -> bool:
            calls.append("pred_true")
            return True

        def handler(_exc: BaseException) -> str:
            calls.append("handler")
            return "handled"

        def handler_never(_exc: BaseException) -> str:
            calls.append("handler_never")
            return "never"

        self.assertEqual(
            "handled",
            call_with_exception_handlers(
                fn,
                handlers={
                    OSError: [
                        (pred_true, handler),
                        (True, handler_never),
                    ],
                },
            ),
        )
        self.assertEqual(["pred_true", "handler"], calls)

    def test_call_with_exception_handlers_chain_present_but_no_predicate_matches_reraises(self) -> None:
        calls: list[str] = []
        err = KeyError("x")

        def fn() -> str:
            raise err

        def base_handler(_exc: BaseException) -> str:
            calls.append("base_handler")
            return "base"

        def pred_false(_exc: BaseException) -> bool:
            calls.append("pred_false")
            return False

        def never_called_handler(_exc: BaseException) -> str:
            calls.append("never_called_handler")
            return "nope"

        with self.assertRaises(KeyError) as cm:
            call_with_exception_handlers(
                fn,
                handlers={
                    KeyError: [
                        (False, never_called_handler),
                        (pred_false, never_called_handler),
                    ],
                    Exception: [(True, base_handler)],
                },
            )
        self.assertIs(err, cm.exception)
        self.assertEqual(["pred_false"], calls)

    def test_call_with_exception_handlers_empty_chain_reraises_and_shadows_base_chain(self) -> None:
        calls: list[str] = []
        err = KeyError("x")

        def fn() -> str:
            raise err

        def base_handler(_exc: BaseException) -> str:
            calls.append("base_handler")
            return "base"

        with self.assertRaises(KeyError) as cm:
            call_with_exception_handlers(
                fn,
                handlers={
                    KeyError: [],
                    Exception: [(True, base_handler)],
                },
            )
        self.assertIs(err, cm.exception)
        self.assertEqual([], calls)

    def test_call_with_exception_handlers_fall_through_to_base_class_chain_if_enabled(self) -> None:
        calls: list[str] = []
        err = KeyError("x")

        def fn() -> str:
            raise err

        def pred_false(_exc: BaseException) -> bool:
            calls.append("pred_false")
            return False

        def base_handler(_exc: BaseException) -> str:
            calls.append("base_handler")
            return "base"

        self.assertEqual(
            "base",
            call_with_exception_handlers(
                fn,
                continue_scanning_if_no_predicate_matches=True,
                handlers={
                    KeyError: [
                        (False, base_handler),
                        (pred_false, base_handler),
                    ],
                    Exception: [(True, base_handler)],
                },
            ),
        )
        self.assertEqual(["pred_false", "base_handler"], calls)

        calls = []
        self.assertEqual(
            "base",
            call_with_exception_handlers(
                fn,
                continue_scanning_if_no_predicate_matches=True,
                handlers={
                    KeyError: [],
                    Exception: [(True, base_handler)],
                },
            ),
        )
        self.assertEqual(["base_handler"], calls)
