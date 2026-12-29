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
"""Unit tests for call_with_retries_async()."""

from __future__ import (
    annotations,
)
import asyncio
import functools
import logging
import pickle
import sys
import unittest
from collections.abc import (
    Awaitable,
    Callable,
)
from typing import (
    NoReturn,
    TypeVar,
)
from unittest.mock import (
    AsyncMock,
    MagicMock,
    call,
    patch,
)

from bzfs_main.util.retry import (
    AsyncRetryTemplate,
    Attempt,
    AttemptOutcome,
    BackoffContext,
    FnExitObserver,
    RetryableError,
    RetryExhaustedError,
    RetryLogConfig,
    RetryPolicy,
    RetryTiming,
    all_giveup_async,
    any_giveup_async,
    before_attempt_noop,
    call_with_retries_async,
    multi_after_attempt_async,
    raise_retryable_error_from,
    retry_immediately_once_backoff_strategy,
)


#############################################################################
def suite() -> unittest.TestSuite:
    test_cases = [
        TestAsyncCallWithRetries,
        TestAsyncRetryTemplateCall,
        TestAsyncRetryTemplateWraps,
        TestAsyncioAwaitWithRetryableTimeout,
    ]
    return unittest.TestSuite(unittest.TestLoader().loadTestsFromTestCase(test_case) for test_case in test_cases)


#############################################################################
_T = TypeVar("_T")


async def asyncio_await_with_retryable_timeout(
    awaitable: Awaitable[_T],
    timeout_nanos: int,
    *,
    reraise_timeout_error: bool = True,
    raise_retryable_error: Callable[[TimeoutError], NoReturn] = lambda exc: raise_retryable_error_from(
        exc, display_msg="timeout"
    ),
) -> _T:
    """Await an awaitable (for example a coroutine), translating successful cancellation on timeout into RetryableError while
    preserving the awaitable's results and errors, including its own TimeoutError if `reraise_timeout_error == True`;
    assumes cooperative cancellation and that retrying on timeout is appropriate.

    The semantics are intended for cooperative, per-attempt timeouts for work the caller knows is safe to retry. For example
    reads, idempotent writes, requests with deduplication keys, and operations with explicit reconciliation or recovery.

    Requires Python >= 3.11.
    Cancellation is cooperative; the awaitable may exceed the timeout while running or performing cleanup.
    Zero and negative `timeout_nanos` still permit work to start, consistent with asyncio's scheduling semantics.
    Direct coroutines run in the caller's task; supplied tasks may already be running and retain their own task identity.

    reraise_timeout_error=False treats all directly raised TimeoutErrors as retryable.
    For example, with timeout_nanos=2_000_000_000, if the `awaitable` internally raises TimeoutError after one second:
    - reraise_timeout_error=False: raises RetryableError to enable convenient automatic retry.
    - reraise_timeout_error=True: propagates the original TimeoutError so callers can handle it in custom ways.
    """
    reraise: bool = False
    try:
        async with asyncio.timeout(timeout_nanos / 1_000_000_000):  # type: ignore[attr-defined]  # requires Python >= 3.11
            try:
                return await awaitable
            except TimeoutError:
                reraise = reraise_timeout_error
                raise
    except TimeoutError as exc:
        if reraise:
            raise
        else:
            raise_retryable_error(exc)


#############################################################################
class TestAsyncCallWithRetries(unittest.IsolatedAsyncioTestCase):
    """Unit tests for call_with_retries_async()."""

    async def test_sleep_async_delegates_to_asyncio_sleep(self) -> None:

        sleep_nanos = 456_000_000
        expected_secs = sleep_nanos / 1_000_000_000
        timing = RetryTiming()
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=RetryPolicy.no_retries().copy(timing=timing),
            log=None,
            call_context=None,
        )
        with patch("asyncio.sleep", new=AsyncMock()) as mock_sleep:
            await timing.sleep_async(sleep_nanos, attempt)
        mock_sleep.assert_awaited_once_with(expected_secs)

    async def test_call_with_retries_async_success_retries_and_sleeps(self) -> None:
        retry_policy = RetryPolicy(
            max_attempts=3,
            min_delay_secs=0.001,
            initial_max_delay_secs=0.001,
            max_delay_secs=0.001,
            timeout_secs=1,
        )
        expected_sleep_nanos: int = 1_000_000
        calls: list[int] = []
        events: list[AttemptOutcome] = []
        sleep_calls: list[tuple[int, int]] = []

        async def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            if attempt.number <= 2:
                raise RetryableError("fail", display_msg="connect") from ValueError("boom")
            return "ok"

        def after_attempt(outcome: AttemptOutcome) -> None:
            events.append(outcome)

        async def fake_sleep_async(sleep_nanos: int, attempt: Attempt) -> None:
            sleep_calls.append((sleep_nanos, attempt.number))

        mock_sleep_async = AsyncMock(side_effect=fake_sleep_async)
        retry_policy = retry_policy.copy(timing=RetryTiming().copy(sleep_async=mock_sleep_async))
        actual = await call_with_retries_async(
            fn,
            policy=retry_policy,
            after_attempt=after_attempt,
            log=None,
        )

        self.assertEqual("ok", actual)
        self.assertEqual([1, 2, 3], calls)
        self.assertEqual([(expected_sleep_nanos, 1), (expected_sleep_nanos, 2)], sleep_calls)
        self.assertEqual(2, mock_sleep_async.await_count)

        self.assertEqual(3, len(events))
        self.assertFalse(events[0].is_success)
        self.assertFalse(events[0].is_exhausted)
        self.assertEqual(1, events[0].attempt.number)
        self.assertEqual(expected_sleep_nanos, events[0].sleep_nanos)

        self.assertFalse(events[1].is_success)
        self.assertFalse(events[1].is_exhausted)
        self.assertEqual(2, events[1].attempt.number)
        self.assertEqual(expected_sleep_nanos, events[1].sleep_nanos)

        self.assertTrue(events[2].is_success)
        self.assertEqual(3, events[2].attempt.number)
        self.assertEqual(0, events[2].sleep_nanos)

    async def test_call_with_retries_async_ignores_immediate_retry_by_default(self) -> None:
        """A request for an immediate retry must preserve the configured async backoff by default."""
        fn = AsyncMock(side_effect=[RetryableError(retry_immediately_once=True), "ok"])
        sleep = AsyncMock()
        policy = RetryPolicy(max_attempts=2, min_delay_secs=1, timing=RetryTiming(sleep_async=sleep))
        self.assertEqual("ok", await call_with_retries_async(fn, policy))
        sleep.assert_awaited_once_with(1_000_000_000, fn.await_args_list[0].args[0])

    async def test_call_with_retries_async_retry_immediately_once_skips_backoff_and_sleeps_zero(self) -> None:
        backoff_strategy = MagicMock(return_value=(11, 0))
        mock_sleep_async = AsyncMock()
        retry_policy = RetryPolicy(max_attempts=3, timing=RetryTiming(sleep_async=mock_sleep_async))
        calls: list[int] = []
        events: list[AttemptOutcome] = []

        async def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            if len(calls) <= 2:
                raise RetryableError("fail", retry_immediately_once=True) from ValueError("boom")
            return "ok"

        actual = await call_with_retries_async(
            fn,
            policy=retry_policy,
            backoff=retry_immediately_once_backoff_strategy(backoff_strategy),
            after_attempt=events.append,
        )

        self.assertEqual("ok", actual)
        self.assertEqual([1, 2, 3], calls)
        self.assertEqual([1, 2, 3], [event.attempt.number for event in events])
        self.assertFalse(events[0].is_success)
        self.assertFalse(events[0].is_exhausted)
        self.assertTrue(events[2].is_success)
        self.assertEqual([0, 11, 0], [event.sleep_nanos for event in events])
        self.assertEqual([call(0, events[0].attempt), call(11, events[1].attempt)], mock_sleep_async.await_args_list)
        backoff_strategy.assert_called_once()
        self.assertIs(events[1].attempt, backoff_strategy.call_args.args[0].attempt)

    async def test_call_with_retries_async_after_attempt_retryable_error_on_failure_aborts(self) -> None:
        """Ensures raising RetryableError from after_attempt() on failure aborts without additional retries."""
        retry_policy = RetryPolicy(max_attempts=4, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=0)
        fn_calls: list[int] = []
        after_attempt_calls: list[int] = []

        async def fn(attempt: Attempt) -> None:
            fn_calls.append(attempt.number)
            raise RetryableError("attempt failed")

        def after_attempt(outcome: AttemptOutcome) -> None:
            after_attempt_calls.append(outcome.attempt.number)
            if not outcome.is_final:
                raise RetryableError("after_attempt abort")

        mock_sleep_async = AsyncMock()
        retry_policy = retry_policy.copy(timing=RetryTiming(sleep_async=mock_sleep_async))
        with self.assertRaises(RetryableError):
            await call_with_retries_async(fn, policy=retry_policy, after_attempt=after_attempt, log=None)

        self.assertEqual([1], fn_calls)
        self.assertEqual([1], after_attempt_calls)
        mock_sleep_async.assert_not_called()

    async def test_call_with_retries_async_awaits_async_after_attempt(self) -> None:
        """Ensures async after_attempt() is awaited for failed and successful attempts."""
        retry_policy = RetryPolicy(max_attempts=2, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=0)
        events: list[tuple[bool, bool, int]] = []

        async def fn(attempt: Attempt) -> str:
            if attempt.number == 1:
                raise RetryableError("fail") from ValueError("boom")
            return "ok"

        async def after_attempt(outcome: AttemptOutcome) -> None:
            await asyncio.sleep(0)
            events.append((outcome.is_success, outcome.is_exhausted, outcome.attempt.number))

        actual = await call_with_retries_async(fn, policy=retry_policy, after_attempt=after_attempt, log=None)

        self.assertEqual("ok", actual)
        self.assertEqual([(False, False, 1), (True, False, 2)], events)

    async def test_call_with_retries_async_awaits_async_after_attempt_on_exhaustion(self) -> None:
        """Ensures async after_attempt() is awaited for the terminal exhausted outcome."""
        retry_policy = RetryPolicy.no_retries().copy(reraise=False)
        events: list[tuple[bool, bool, int]] = []

        async def fn(_attempt: Attempt) -> None:
            raise RetryableError("fail")

        async def after_attempt(outcome: AttemptOutcome) -> None:
            await asyncio.sleep(0)
            events.append((outcome.is_success, outcome.is_exhausted, outcome.attempt.number))

        with self.assertRaises(RetryExhaustedError):
            await call_with_retries_async(fn, policy=retry_policy, after_attempt=after_attempt, log=None)

        self.assertEqual([(False, True, 1)], events)

    async def test_call_with_retries_async_async_after_attempt_cancelled_error_propagates(self) -> None:
        """Ensures asyncio.CancelledError from async after_attempt() propagates without retrying."""
        retry_policy = RetryPolicy(max_attempts=4, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=0)
        fn_calls: list[int] = []
        after_attempt_calls: list[int] = []

        async def fn(attempt: Attempt) -> str:
            fn_calls.append(attempt.number)
            return "ok"

        async def after_attempt(outcome: AttemptOutcome) -> None:
            after_attempt_calls.append(outcome.attempt.number)
            raise asyncio.CancelledError()

        with self.assertRaises(asyncio.CancelledError):
            await call_with_retries_async(fn, policy=retry_policy, after_attempt=after_attempt, log=None)

        self.assertEqual([1], fn_calls)
        self.assertEqual([1], after_attempt_calls)

    async def test_multi_after_attempt_async_runs_sync_and_async_handlers_in_order(self) -> None:
        """Ensures multi_after_attempt_async() awaits mixed sync and async handlers in order."""
        retry_policy = RetryPolicy(max_attempts=2, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=0)
        events: list[tuple[str, bool, int]] = []

        async def fn(attempt: Attempt) -> str:
            if attempt.number == 1:
                raise RetryableError("fail") from ValueError("boom")
            return "ok"

        def handler1(outcome: AttemptOutcome) -> None:
            events.append(("sync", outcome.is_success, outcome.attempt.number))

        async def handler2(outcome: AttemptOutcome) -> None:
            await asyncio.sleep(0)
            events.append(("async", outcome.is_success, outcome.attempt.number))

        actual = await call_with_retries_async(
            fn,
            policy=retry_policy,
            after_attempt=multi_after_attempt_async([handler1, handler2]),
            log=None,
        )

        self.assertEqual("ok", actual)
        self.assertEqual(
            [
                ("sync", False, 1),
                ("async", False, 1),
                ("sync", True, 2),
                ("async", True, 2),
            ],
            events,
        )

    async def test_multi_after_attempt_async_cancelled_error_propagates(self) -> None:
        """Ensures multi_after_attempt_async() propagates cancellation and stops later handlers."""
        retry_policy = RetryPolicy.no_retries()
        events: list[str] = []

        async def fn(_attempt: Attempt) -> str:
            return "ok"

        async def handler1(_outcome: AttemptOutcome) -> None:
            events.append("before-cancel")
            raise asyncio.CancelledError()

        def handler2(_outcome: AttemptOutcome) -> None:
            events.append("must-not-run")

        with self.assertRaises(asyncio.CancelledError):
            await call_with_retries_async(
                fn,
                policy=retry_policy,
                after_attempt=multi_after_attempt_async([handler1, handler2]),
                log=None,
            )

        self.assertEqual(["before-cancel"], events)

    async def test_any_giveup_async_stops_at_first_reason(self) -> None:
        """An awaited None lets the next handler decide, and an empty string is a stop reason."""
        outcome = MagicMock(spec=AttemptOutcome)
        keep_going = AsyncMock(return_value=None)
        skipped = MagicMock()
        handlers: list[Callable[[AttemptOutcome], object]] = [keep_going, lambda _: "", skipped]
        giveup = any_giveup_async(iter(handlers))
        self.assertEqual("", await giveup(outcome))
        keep_going.assert_awaited_once_with(outcome)
        self.assertEqual("", await giveup(outcome))
        skipped.assert_not_called()
        self.assertIsNone(await any_giveup_async([])(outcome))

    async def test_all_giveup_async_stops_at_none_or_returns_last_reason(self) -> None:
        """An awaited None short-circuits the chain. When all handlers give reasons, the last reason wins."""
        outcome = MagicMock(spec=AttemptOutcome)
        first = AsyncMock(side_effect=[None, False])
        last = MagicMock(return_value="")
        giveup = all_giveup_async(iter([first, last]))

        self.assertIsNone(await giveup(outcome))
        last.assert_not_called()
        self.assertEqual("", await giveup(outcome))
        self.assertEqual(2, first.await_count)
        self.assertIsNone(await all_giveup_async([])(outcome))

    async def test_call_with_retries_async_giveup_stops_retries(self) -> None:
        """Ensures giveup() stops retries immediately and custom after_attempt disables default logging."""
        retry_policy = RetryPolicy(
            max_attempts=6,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )
        mock_log = MagicMock(spec=logging.Logger)
        calls: list[int] = []

        async def fn(attempt: Attempt) -> None:
            calls.append(attempt.number)
            raise RetryableError("fail") from ValueError("boom")

        def giveup(outcome: AttemptOutcome) -> object | None:
            self.assertEqual(1, outcome.attempt.number)
            self.assertEqual(1234, outcome.elapsed_nanos)
            self.assertGreaterEqual(outcome.sleep_nanos, 0)
            self.assertIs(retry_policy, outcome.attempt.policy)
            self.assertIsInstance(outcome.result, RetryableError)
            return "circuit breaker triggered"

        after_attempt_events: list[AttemptOutcome] = []

        def after_attempt(outcome: AttemptOutcome) -> None:
            self.assertEqual(1, outcome.attempt.number)
            self.assertIsInstance(outcome.result, RetryableError)
            self.assertIs(mock_log, outcome.attempt.log)
            self.assertEqual(1234, outcome.elapsed_nanos)
            self.assertGreaterEqual(outcome.sleep_nanos, 0)
            after_attempt_events.append(outcome)

        monotonic_ns = MagicMock(side_effect=[0, 1234])
        retry_policy = retry_policy.copy(timing=RetryTiming(monotonic_ns=monotonic_ns))
        with self.assertRaises(ValueError):
            await call_with_retries_async(
                fn,
                policy=retry_policy,
                giveup=giveup,
                after_attempt=after_attempt,
                log=mock_log,
            )

        # giveup() must prevent additional retries
        self.assertEqual([1], calls)
        mock_log.log.assert_not_called()
        self.assertEqual(1, len(after_attempt_events))
        self.assertFalse(after_attempt_events[0].is_success)
        self.assertTrue(after_attempt_events[0].is_final)
        self.assertTrue(after_attempt_events[0].is_exhausted)
        self.assertFalse(after_attempt_events[0].is_terminated)
        self.assertEqual("circuit breaker triggered", after_attempt_events[0].giveup_reason)

    async def test_call_with_retries_async_before_attempt_can_delay_without_consuming_retry_count(self) -> None:
        """Ensures before_attempt can delay an attempt without incrementing attempt.number."""
        retry_policy = RetryPolicy(
            max_attempts=1,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=10,
        )
        before_attempt_calls: list[int] = []
        sleeps: list[tuple[int, int]] = []
        fn_calls: list[int] = []

        def before_attempt(attempt: Attempt) -> int:
            before_attempt_calls.append(attempt.number)
            return 123

        async def sleep_async(sleep_nanos: int, attempt: Attempt) -> None:
            sleeps.append((sleep_nanos, attempt.number))

        async def fn(attempt: Attempt) -> str:
            fn_calls.append(attempt.number)
            return "ok"

        retry_policy = retry_policy.copy(timing=RetryTiming().copy(sleep_async=sleep_async))
        self.assertEqual(
            "ok",
            await call_with_retries_async(
                fn,
                policy=retry_policy,
                before_attempt=before_attempt,
                log=None,
            ),
        )
        self.assertEqual([1], before_attempt_calls)
        self.assertEqual([1], fn_calls)
        self.assertEqual([(123, 1)], sleeps)

    async def test_call_with_retries_async_awaits_async_before_attempt(self) -> None:
        """Ensures async before_attempt() is awaited and its returned sleep duration is used."""
        retry_policy = RetryPolicy.no_retries()
        before_attempt_calls: list[int] = []
        sleeps: list[tuple[int, int]] = []
        fn_calls: list[int] = []

        async def before_attempt(attempt: Attempt) -> int:
            await asyncio.sleep(0)
            before_attempt_calls.append(attempt.number)
            return 123

        async def sleep_async(sleep_nanos: int, attempt: Attempt) -> None:
            sleeps.append((sleep_nanos, attempt.number))

        async def fn(attempt: Attempt) -> str:
            fn_calls.append(attempt.number)
            return "ok"

        retry_policy = retry_policy.copy(timing=RetryTiming().copy(sleep_async=sleep_async))
        self.assertEqual(
            "ok",
            await call_with_retries_async(
                fn,
                policy=retry_policy,
                before_attempt=before_attempt,
                log=None,
            ),
        )
        self.assertEqual([1], before_attempt_calls)
        self.assertEqual([1], fn_calls)
        self.assertEqual([(123, 1)], sleeps)

    async def test_call_with_retries_async_async_before_attempt_runs_for_each_attempt(self) -> None:
        """Ensures async before_attempt() runs before each fn(attempt) invocation, including retries."""
        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=10,
        )
        before_attempt_calls: list[int] = []
        sleeps: list[int] = []
        fn_calls: list[int] = []

        async def before_attempt(attempt: Attempt) -> int:
            await asyncio.sleep(0)
            before_attempt_calls.append(attempt.number)
            return 0 if attempt.number == 1 else 7

        async def sleep_async(sleep_nanos: int, _attempt: Attempt) -> None:
            if sleep_nanos != 0:
                sleeps.append(sleep_nanos)

        async def fn(attempt: Attempt) -> str:
            fn_calls.append(attempt.number)
            if attempt.number == 1:
                raise RetryableError("fail", retry_immediately_once=False)
            return "ok"

        retry_policy = retry_policy.copy(timing=RetryTiming().copy(sleep_async=sleep_async))
        self.assertEqual(
            "ok",
            await call_with_retries_async(
                fn,
                policy=retry_policy,
                before_attempt=before_attempt,
                backoff=lambda ctx: (0, ctx.curr_max_delay_nanos),
                log=None,
            ),
        )
        self.assertEqual([1, 2], before_attempt_calls)
        self.assertEqual([1, 2], fn_calls)
        self.assertEqual([7], sleeps)

    async def test_call_with_retries_async_async_before_attempt_cancelled_error_propagates(self) -> None:
        """Ensures asyncio.CancelledError from async before_attempt() propagates without invoking fn."""
        retry_policy = RetryPolicy.no_retries()
        before_attempt_calls: list[int] = []
        fn_calls: list[int] = []

        async def before_attempt(attempt: Attempt) -> int:
            before_attempt_calls.append(attempt.number)
            raise asyncio.CancelledError()

        async def fn(attempt: Attempt) -> str:
            fn_calls.append(attempt.number)
            return "ok"

        with self.assertRaises(asyncio.CancelledError):
            await call_with_retries_async(fn, policy=retry_policy, before_attempt=before_attempt, log=None)

        self.assertEqual([1], before_attempt_calls)
        self.assertEqual([], fn_calls)

    async def test_call_with_retries_async_before_attempt_is_invoked_for_each_attempt(self) -> None:
        """Ensures before_attempt runs before each fn(attempt) invocation, including retries."""
        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=10,
        )
        before_attempt_calls: list[int] = []
        fn_calls: list[int] = []

        def before_attempt(attempt: Attempt) -> int:
            before_attempt_calls.append(attempt.number)
            return 0 if attempt.number == 1 else 7

        sleeps: list[int] = []

        async def sleep_async(sleep_nanos: int, _attempt: Attempt) -> None:
            if sleep_nanos != 0:
                sleeps.append(sleep_nanos)

        async def fn(attempt: Attempt) -> str:
            fn_calls.append(attempt.number)
            if attempt.number == 1:
                raise RetryableError("fail", retry_immediately_once=False)
            return "ok"

        retry_policy = retry_policy.copy(timing=RetryTiming().copy(sleep_async=sleep_async))
        self.assertEqual(
            "ok",
            await call_with_retries_async(
                fn,
                policy=retry_policy,
                before_attempt=before_attempt,
                backoff=lambda ctx: (0, ctx.curr_max_delay_nanos),
                log=None,
            ),
        )
        self.assertEqual([1, 2], before_attempt_calls)
        self.assertEqual([1, 2], fn_calls)
        self.assertEqual([7], sleeps)

    async def test_call_with_retries_async_before_attempt_wrapper_around_noop_reaches_before_attempt_path(self) -> None:
        """Ensures wrapping before_attempt_noop still executes the before_attempt callback path."""
        retry_policy = RetryPolicy.no_retries()
        wrapper_calls: list[int] = []
        sleeps: list[int] = []

        def before_attempt_wrapper(attempt: Attempt) -> int:
            wrapper_calls.append(attempt.number)
            return before_attempt_noop(attempt)

        async def sleep_async(sleep_nanos: int, _attempt: Attempt) -> None:
            sleeps.append(sleep_nanos)

        monotonic_ns = MagicMock(side_effect=[1_000, 1_234])
        retry_policy = retry_policy.copy(timing=RetryTiming(monotonic_ns=monotonic_ns).copy(sleep_async=sleep_async))

        async def fn(attempt: Attempt) -> str:
            self.assertEqual(1_000, attempt.call_start_time_nanos)
            self.assertEqual(1_000, attempt.before_attempt_start_time_nanos)
            self.assertEqual(1_234, attempt.attempt_start_time_nanos)
            self.assertEqual(234, attempt.before_attempt_sleep_nanos())
            self.assertEqual(234, attempt.idle_nanos)
            return "ok"

        self.assertEqual(
            "ok",
            await call_with_retries_async(
                fn,
                policy=retry_policy,
                before_attempt=before_attempt_wrapper,
                log=None,
            ),
        )
        self.assertEqual([1], wrapper_calls)
        self.assertEqual([], sleeps)
        self.assertEqual(2, monotonic_ns.call_count)

    async def test_call_with_retries_async_before_attempt_negative_sleep_is_an_error(self) -> None:
        """Ensures before_attempt returning a negative duration raises an error."""
        retry_policy = RetryPolicy.no_retries()
        sleeps: list[int] = []

        def before_attempt(_attempt: Attempt) -> int:
            return -1

        async def sleep_async(sleep_nanos: int, _attempt: Attempt) -> None:
            sleeps.append(sleep_nanos)

        retry_policy = retry_policy.copy(timing=RetryTiming().copy(sleep_async=sleep_async))
        with self.assertRaises(AssertionError):
            await call_with_retries_async(
                lambda _attempt: asyncio.sleep(0, result="ok"),
                policy=retry_policy,
                before_attempt=before_attempt,
                log=None,
            )
        self.assertEqual([], sleeps)

    async def test_attempt_async_before_attempt_time_nanos_matches_attempt_start_without_sleep(self) -> None:
        """Ensures Attempt captures before_attempt_time_nanos when before_attempt returns 0."""
        retry_policy = RetryPolicy.no_retries()

        def before_attempt(_attempt: Attempt) -> int:
            return 0

        monotonic_ns = MagicMock(side_effect=[1_000, 1_000])
        retry_policy = retry_policy.copy(timing=RetryTiming(monotonic_ns=monotonic_ns).copy(sleep_async=AsyncMock()))

        async def fn(attempt: Attempt) -> int:
            self.assertEqual(1_000, attempt.call_start_time_nanos)
            self.assertEqual(1_000, attempt.before_attempt_start_time_nanos)
            self.assertEqual(1_000, attempt.attempt_start_time_nanos)
            self.assertEqual(0, attempt.before_attempt_sleep_nanos())
            self.assertEqual(0, attempt.idle_nanos)
            return 123

        self.assertEqual(
            123,
            await call_with_retries_async(
                fn,
                policy=retry_policy,
                before_attempt=before_attempt,
                log=None,
            ),
        )
        self.assertEqual(2, monotonic_ns.call_count)

    async def test_attempt_async_before_attempt_sleep_nanos_reflects_time_elapsed_until_fn(self) -> None:
        """Ensures before_attempt_sleep_nanos is attempt_start_time - before_attempt_time."""
        retry_policy = RetryPolicy.no_retries()

        def before_attempt(_attempt: Attempt) -> int:
            return 123

        monotonic_ns = MagicMock(side_effect=[1_000, 2_000])
        retry_policy = retry_policy.copy(timing=RetryTiming(monotonic_ns=monotonic_ns).copy(sleep_async=AsyncMock()))

        async def fn(attempt: Attempt) -> int:
            self.assertEqual(1_000, attempt.call_start_time_nanos)
            self.assertEqual(1_000, attempt.before_attempt_start_time_nanos)
            self.assertEqual(2_000, attempt.attempt_start_time_nanos)
            self.assertEqual(1_000, attempt.before_attempt_sleep_nanos())
            self.assertEqual(1_000, attempt.idle_nanos)
            return 456

        self.assertEqual(
            456,
            await call_with_retries_async(
                fn,
                policy=retry_policy,
                before_attempt=before_attempt,
                log=None,
            ),
        )

    async def test_attempt_async_idle_nanos_includes_retry_sleep_nanos(self) -> None:
        """Ensures Attempt.idle_nanos includes retry-loop sleep_nanos on subsequent async attempts."""
        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=10,
        )
        sleeps: list[tuple[int, int]] = []
        attempt_idle_nanos: list[tuple[int, int]] = []

        async def sleep_async(sleep_nanos: int, attempt: Attempt) -> None:
            sleeps.append((sleep_nanos, attempt.number))

        retry_policy = retry_policy.copy(timing=RetryTiming(monotonic_ns=lambda: 0).copy(sleep_async=sleep_async))

        async def fn(attempt: Attempt) -> str:
            attempt_idle_nanos.append((attempt.number, attempt.idle_nanos))
            if attempt.number == 1:
                raise RetryableError("fail") from ValueError("boom")
            return "ok"

        self.assertEqual(
            "ok",
            await call_with_retries_async(
                fn,
                policy=retry_policy,
                backoff=lambda ctx: (11, ctx.curr_max_delay_nanos),
                log=None,
            ),
        )
        self.assertEqual([(11, 1)], sleeps)
        self.assertEqual([(1, 0), (2, 11)], attempt_idle_nanos)

    async def test_call_with_retries_async_after_attempt_success(self) -> None:
        """Ensures after_attempt is invoked for both retries and final success with correct flags."""
        retry_policy = RetryPolicy(
            max_attempts=4,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=10,
        )
        events: list[AttemptOutcome] = []

        async def fn(attempt: Attempt) -> str:
            # Fail twice, then succeed.
            if attempt.number <= 2:
                raise RetryableError("fail", retry_immediately_once=True) from ValueError("boom")
            return "ok"

        def after_attempt(outcome: AttemptOutcome) -> None:
            events.append(outcome)
            self.assertFalse(outcome.is_terminated)
            self.assertIsNone(outcome.giveup_reason)
            self.assertIsNone(outcome.attempt.log)

        final_result = await call_with_retries_async(
            fn,
            policy=retry_policy,
            after_attempt=after_attempt,
            log=None,
        )
        self.assertEqual("ok", final_result)

        # We expect two failed attempts followed by a success.
        self.assertEqual(3, len(events))

        # All intermediate events must be failures (is_success=False, is_exhausted=False, error present).
        for attempt_number, outcome in enumerate(events[:-1], start=1):
            self.assertEqual(attempt_number, outcome.attempt.number)
            self.assertFalse(outcome.is_success)
            self.assertFalse(outcome.is_exhausted)
            self.assertIsInstance(outcome.result, RetryableError)
            self.assertGreaterEqual(outcome.elapsed_nanos, 0)
            self.assertGreaterEqual(outcome.sleep_nanos, 0)
            if attempt_number == 1:
                self.assertEqual(0, outcome.sleep_nanos)

        # The third attempt must succeed.
        outcome = events[-1]
        self.assertEqual(3, outcome.attempt.number)
        self.assertTrue(outcome.is_success)
        self.assertFalse(outcome.is_exhausted)
        self.assertIsNone(outcome.giveup_reason)
        self.assertEqual("ok", outcome.result)
        self.assertGreaterEqual(outcome.elapsed_nanos, 0)
        self.assertEqual(0, outcome.sleep_nanos)

    async def test_call_with_retries_async_after_attempt_exhausted(self) -> None:
        """Ensures after_attempt is invoked with is_exhausted when retries are exhausted."""
        retry_policy = RetryPolicy(max_attempts=2, max_delay_secs=0, timing=RetryTiming(monotonic_ns=lambda: 0))
        events: list[AttemptOutcome] = []

        async def fn(_attempt: Attempt) -> None:
            raise RetryableError("fail", retry_immediately_once=True) from ValueError("boom")

        def after_attempt(outcome: AttemptOutcome) -> None:
            events.append(outcome)
            self.assertIsNone(outcome.giveup_reason)
            self.assertIsNone(outcome.attempt.log)

        with self.assertRaises(ValueError):
            await call_with_retries_async(fn, policy=retry_policy, after_attempt=after_attempt, log=None)

        self.assertEqual([1, 2], [event.attempt.number for event in events])
        self.assertEqual([False, True], [event.is_final for event in events])
        outcome = events[-1]
        self.assertFalse(outcome.is_success)
        self.assertTrue(outcome.is_exhausted)
        self.assertFalse(outcome.is_terminated)
        self.assertIsNone(outcome.giveup_reason)
        self.assertIsInstance(outcome.result, RetryableError)
        self.assertGreaterEqual(outcome.elapsed_nanos, 0)
        self.assertGreaterEqual(outcome.sleep_nanos, 0)

    async def test_call_with_retries_async_can_terminate_after_after_attempt_before_continue(self) -> None:
        """Ensures termination between after_attempt() and the next-attempt continue stops retries."""
        retry_policy = RetryPolicy(
            max_attempts=4,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=10,
        )
        calls: list[int] = []
        events: list[AttemptOutcome] = []
        terminated: bool = False

        def is_terminated(_attempt: Attempt) -> bool:
            return terminated

        retry_policy = retry_policy.copy(timing=RetryTiming(is_terminated=is_terminated))

        async def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            raise RetryableError("fail") from ValueError("boom")

        def after_attempt(outcome: AttemptOutcome) -> None:
            nonlocal terminated
            events.append(outcome)
            if not outcome.is_final:
                terminated = True

        exits: list[AttemptOutcome] = []
        actual = await call_with_retries_async(
            fn,
            policy=retry_policy,
            on_fn_exit=FnExitObserver(callback=exits.append),
            backoff=lambda ctx: (0, ctx.curr_max_delay_nanos),
            after_attempt=after_attempt,
            on_exhaustion=lambda _outcome: "exhausted",
            log=None,
        )

        self.assertEqual("exhausted", actual)
        self.assertEqual([1], calls)
        self.assertEqual(2, len(events))
        self.assertEqual([False], [outcome.is_terminated for outcome in exits])
        self.assertEqual([False, True], [outcome.is_final for outcome in events])
        self.assertFalse(events[0].is_exhausted)
        self.assertFalse(events[0].is_terminated)
        self.assertTrue(events[1].is_exhausted)
        self.assertTrue(events[1].is_terminated)
        self.assertEqual(1, events[1].attempt.number)

    async def test_call_with_retries_async_on_exhaustion_reraises_cause(self) -> None:
        """Preserve the caller's active exception across suspension and propagate the final attempt's cause."""
        caller_error = KeyError()
        timeout = TimeoutError("timed out")
        causes = [ConnectionError("disconnected"), timeout]

        async def fn(attempt: Attempt) -> None:
            await asyncio.sleep(0)
            self.assertIs(caller_error, sys.exc_info()[1])
            raise RetryableError("fail") from causes[attempt.number - 1]

        try:
            raise caller_error
        except KeyError:
            caught: TimeoutError | None = None  # assertRaises strips the traceback.
            try:
                await call_with_retries_async(fn, RetryPolicy(max_attempts=2, max_delay_secs=0))
            except TimeoutError as exc:
                caught = exc
            self.assertIs(caller_error, sys.exc_info()[1])
        self.assertIs(timeout, caught)
        self.assertIsNone(timeout.__context__)
        self.assertIsNotNone(timeout.__traceback__)

    async def test_call_with_retries_async_awaits_async_on_exhaustion(self) -> None:
        """Report the original error once before the retry loop marks it exhausted and returns a fallback."""
        error = RetryableError("fail")
        events: list[tuple[str, bool]] = []

        async def fn(attempt: Attempt) -> str:
            self.assertEqual(1, attempt.number)
            raise error from ValueError("boom")

        async def observe(outcome: AttemptOutcome) -> None:
            self.assertIs(error, outcome.result)
            events.append(("on_fn_exit", outcome.is_exhausted))

        async def on_exhaustion(outcome: AttemptOutcome) -> str:
            await asyncio.sleep(0)
            self.assertIs(error, outcome.result)
            self.assertIs(error, sys.exc_info()[1])
            events.append(("on_exhaustion", outcome.is_exhausted))
            return "fallback"

        actual = await call_with_retries_async(
            fn,
            policy=RetryPolicy.no_retries(),
            on_fn_exit=FnExitObserver(callback=observe),
            after_attempt=lambda outcome: events.append(("after_attempt", outcome.is_exhausted)),
            on_exhaustion=on_exhaustion,
        )
        self.assertEqual("fallback", actual)
        self.assertEqual([("on_fn_exit", False), ("after_attempt", True), ("on_exhaustion", True)], events)

    async def test_after_attempt_reports_permanent_failure_without_fn_observer(self) -> None:
        """A direct exception ends the retry loop without invoking the exhaustion handler."""
        error = PermissionError("denied")
        fn = AsyncMock(side_effect=[RetryableError("busy"), error])
        events: list[AttemptOutcome] = []
        fallback = AsyncMock()
        policy = RetryPolicy(max_attempts=3, max_delay_secs=0)
        with self.assertRaises(PermissionError) as cm:
            await call_with_retries_async(fn, policy, after_attempt=AsyncMock(wraps=events.append), on_exhaustion=fallback)
        self.assertIs(error, cm.exception)
        self.assertEqual([False, True], [event.is_final for event in events])
        outcome = events[-1]
        self.assertIs(error, outcome.result)
        self.assertFalse(outcome.is_success)
        self.assertFalse(outcome.is_exhausted)
        self.assertFalse(outcome.is_terminated)
        self.assertIsNone(outcome.giveup_reason)
        self.assertEqual(0, outcome.sleep_nanos)
        fallback.assert_not_called()

    async def test_after_attempt_reports_failed_admission(self) -> None:
        """A rejected attempt has a final outcome even though fn never ran."""
        error = PermissionError("denied")
        fn = AsyncMock()
        exits: list[AttemptOutcome] = []
        events: list[AttemptOutcome] = []
        with self.assertRaises(PermissionError):
            await call_with_retries_async(
                fn,
                RetryPolicy(),
                before_attempt=AsyncMock(side_effect=error),
                on_fn_exit=FnExitObserver(callback=exits.append),
                after_attempt=events.append,
            )
        fn.assert_not_called()
        self.assertEqual([], exits)
        self.assertEqual([error], [event.result for event in events])
        self.assertTrue(events[0].is_final)

    async def test_on_fn_exit_precedes_retry_decisions_and_after_attempt(self) -> None:
        """Distinguish raising an exception from returning it, before any retry decisions or logging."""
        error = RetryableError("busy")
        events: list[str] = []

        async def fn(attempt: Attempt) -> RetryableError:
            if attempt.number == 1:
                raise error
            return error

        async def observe(outcome: AttemptOutcome) -> None:
            await asyncio.sleep(0)
            self.assertIs(error, outcome.result)
            self.assertEqual(0, outcome.sleep_nanos)
            self.assertEqual(outcome.is_success, outcome.is_final)
            events.append("returned" if outcome.is_success else "raised")

        def backoff(context: BackoffContext) -> tuple[int, int]:
            events.append("backoff")
            return 1, 1

        await call_with_retries_async(
            fn,
            RetryPolicy(max_attempts=2, timing=RetryTiming(sleep_async=AsyncMock())),
            on_fn_exit=FnExitObserver(callback=observe, exceptions=()),
            backoff=backoff,
            giveup=lambda outcome: events.append("giveup"),
            after_attempt=lambda outcome: events.append("after"),
        )
        self.assertEqual(["raised", "backoff", "giveup", "after", "returned", "after"], events)

    async def test_on_fn_exit_skips_failed_admission(self) -> None:
        """Neither pre-call hook should report an exit when it prevents fn from running."""
        exits: list[AttemptOutcome] = []
        before = AsyncMock(side_effect=[0, RetryableError("before_attempt"), 0, 0])
        check = MagicMock(side_effect=[None, RetryableError("on_before_attempt"), None])
        policy = RetryPolicy(max_attempts=4, max_delay_secs=0, timing=RetryTiming(on_before_attempt=check))

        async def fn(attempt: Attempt) -> None:
            raise RetryableError("busy") from ValueError("cause")

        with self.assertRaises(ValueError):
            await call_with_retries_async(
                fn, policy, before_attempt=before, on_fn_exit=FnExitObserver(callback=exits.append)
            )
        self.assertEqual([1, 4], [outcome.attempt.number for outcome in exits])
        self.assertIsInstance(exits[-1].result, RetryableError)
        self.assertFalse(exits[-1].is_exhausted)
        self.assertFalse(exits[-1].is_final)

    async def test_on_fn_exit_failure_never_retries_fn(self) -> None:
        """A RetryableError from the observer must propagate without repeating fn, even after success."""
        for error in (None, RetryableError(), ValueError()):
            with self.subTest(error=error):
                fn = AsyncMock(side_effect=error)
                failure = RetryableError("observer failed")
                observer = FnExitObserver(callback=AsyncMock(side_effect=failure))
                with self.assertRaises(RetryableError) as cm:
                    await call_with_retries_async(fn, RetryPolicy(max_attempts=2, max_delay_secs=0), on_fn_exit=observer)
                self.assertIs(failure, cm.exception)
                fn.assert_awaited_once()

    async def test_call_with_retries_async_does_not_swallow_cancelled_error(self) -> None:
        """Cancellation bypasses retry handling and reaches only observers that explicitly opt in."""
        cancelled = asyncio.CancelledError()
        fn = AsyncMock(side_effect=cancelled)
        exits: list[AttemptOutcome] = []
        backoff = MagicMock()
        sleep = AsyncMock()
        after_attempt = MagicMock()

        async def observe(outcome: AttemptOutcome) -> None:
            exits.append(outcome)

        template = AsyncRetryTemplate(
            policy=RetryPolicy(max_attempts=2, timing=RetryTiming(sleep_async=sleep)),
            on_fn_exit=FnExitObserver(callback=observe),
            backoff=backoff,
            after_attempt=after_attempt,
        )
        with self.assertRaises(asyncio.CancelledError):
            await template.call_with_retries(fn)
        self.assertEqual([], exits)

        observer = FnExitObserver(callback=observe, exceptions=(asyncio.CancelledError,))
        with self.assertRaises(asyncio.CancelledError) as cm:
            await template.call_with_retries(fn, on_fn_exit=observer)
        self.assertIs(cancelled, cm.exception)
        self.assertEqual([cancelled], [outcome.result for outcome in exits])
        self.assertEqual(2, fn.await_count)
        backoff.assert_not_called()
        sleep.assert_not_called()
        after_attempt.assert_not_called()

    async def test_retry_template_call_with_retries_async(self) -> None:
        """Ensures AsyncRetryTemplate.call_with_retries() runs with template defaults and log overrides."""
        calls: list[int] = []
        before_attempt_calls: list[int] = []
        outcomes: list[AttemptOutcome] = []
        retry_policy = RetryPolicy.no_retries()
        logconfig = RetryLogConfig(display_msg="template")
        retry_policy = retry_policy.copy(logconfig=logconfig)
        template_log = MagicMock(spec=logging.Logger)

        def before_attempt(attempt: Attempt) -> int:
            before_attempt_calls.append(attempt.number)
            return 0

        def after_attempt(outcome: AttemptOutcome) -> None:
            outcomes.append(outcome)

        template = AsyncRetryTemplate(
            policy=retry_policy,
            before_attempt=before_attempt,
            after_attempt=after_attempt,
            log=template_log,
        )

        async def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            self.assertIs(retry_policy, attempt.policy)
            self.assertIs(logconfig, attempt.policy.logconfig)
            return "hello"

        with self.subTest("default_logger_from_template"):
            calls.clear()
            before_attempt_calls.clear()
            outcomes.clear()
            actual = await template.call_with_retries(fn)
            self.assertEqual("hello", actual)
            self.assertEqual([1], calls)
            self.assertEqual([1], before_attempt_calls)
            self.assertEqual(1, len(outcomes))
            self.assertTrue(outcomes[0].is_success)
            self.assertIs(template_log, outcomes[0].attempt.log)

        with self.subTest("no_logger_override"):
            calls.clear()
            before_attempt_calls.clear()
            outcomes.clear()
            actual = await template.call_with_retries(fn, log=None)
            self.assertEqual("hello", actual)
            self.assertEqual([1], calls)
            self.assertEqual([1], before_attempt_calls)
            self.assertEqual(1, len(outcomes))
            self.assertTrue(outcomes[0].is_success)
            self.assertIsNone(outcomes[0].attempt.log)

        with self.subTest("override_is_per_call"):
            override = MagicMock(spec=logging.Logger)
            await template.call_with_retries(fn, log=override)
            self.assertIs(override, outcomes[-1].attempt.log)
            await template.call_with_retries(fn)
            self.assertIs(template_log, outcomes[-1].attempt.log)

    async def test_make_from_asyncio_none_returns_default_timing(self) -> None:
        sleep_nanos = 456_000_000
        expected_secs = sleep_nanos / 1_000_000_000
        timing = RetryTiming.make_from_asyncio(None)
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=RetryPolicy.no_retries().copy(timing=timing),
            log=None,
            call_context=None,
        )
        with patch("asyncio.sleep", new=AsyncMock()) as mock_sleep:
            await timing.sleep_async(sleep_nanos, attempt)
        mock_sleep.assert_awaited_once_with(expected_secs)
        self.assertFalse(timing.is_terminated(attempt))

    async def test_make_from_asyncio_zero_sleep_yields(self) -> None:
        termination_event = asyncio.Event()
        timing = RetryTiming.make_from_asyncio(termination_event)
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=RetryPolicy.no_retries().copy(timing=timing),
            log=None,
            call_context=None,
        )
        with (
            patch("asyncio.sleep", new=AsyncMock()) as mock_sleep,
            patch("asyncio.wait_for", new=AsyncMock()) as mock_wait_for,
        ):
            await timing.sleep_async(0, attempt)
        mock_sleep.assert_awaited_once_with(0)
        mock_wait_for.assert_not_awaited()

    def test_make_from_asyncio_event_is_terminated_delegates_to_is_set(self) -> None:
        termination_event = MagicMock(spec=asyncio.Event)
        termination_event.is_set.return_value = True
        timing = RetryTiming.make_from_asyncio(termination_event)
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=RetryPolicy.no_retries().copy(timing=timing),
            log=None,
            call_context=None,
        )
        self.assertTrue(timing.is_terminated(attempt))
        termination_event.is_set.assert_called_once()

    async def test_make_from_asyncio_positive_sleep_waits_for_termination_event(self) -> None:
        sleep_nanos = 456_000_000
        expected_secs = sleep_nanos / 1_000_000_000
        termination_event = MagicMock()
        termination_event.is_set.return_value = False
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        fut.set_result(None)
        termination_event.wait.return_value = fut
        timing = RetryTiming.make_from_asyncio(termination_event)
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=RetryPolicy.no_retries().copy(timing=timing),
            log=None,
            call_context=None,
        )

        async def fake_wait_for(awaitable: Awaitable[object], *, timeout: float) -> None:
            self.assertEqual(expected_secs, timeout)
            await awaitable

        with (
            patch("asyncio.wait_for", new=AsyncMock(side_effect=fake_wait_for)) as mock_wait_for,
            patch("asyncio.sleep", new=AsyncMock()) as mock_sleep,
        ):
            await timing.sleep_async(sleep_nanos, attempt)

        termination_event.wait.assert_called_once_with()
        mock_wait_for.assert_awaited_once()
        self.assertIs(fut, mock_wait_for.call_args[0][0])
        self.assertEqual(expected_secs, mock_wait_for.call_args.kwargs["timeout"])
        mock_sleep.assert_not_awaited()

    async def test_make_from_asyncio_positive_sleep_timeout_is_swallowed(self) -> None:
        sleep_nanos = 456_000_000
        expected_secs = sleep_nanos / 1_000_000_000
        termination_event = MagicMock()
        termination_event.is_set.return_value = False
        fut: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        termination_event.wait.return_value = fut
        timing = RetryTiming.make_from_asyncio(termination_event)
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=RetryPolicy.no_retries().copy(timing=timing),
            log=None,
            call_context=None,
        )

        mock_wait_for = AsyncMock(side_effect=asyncio.TimeoutError)
        with (
            patch("asyncio.wait_for", new=mock_wait_for),
            patch("asyncio.sleep", new=AsyncMock()) as mock_sleep,
        ):
            await timing.sleep_async(sleep_nanos, attempt)

        termination_event.wait.assert_called_once_with()
        mock_wait_for.assert_awaited_once()
        self.assertIs(fut, mock_wait_for.call_args[0][0])
        self.assertEqual(expected_secs, mock_wait_for.call_args.kwargs["timeout"])
        mock_sleep.assert_not_awaited()

    def test_make_from_asyncio_none_result_is_pickleable(self) -> None:
        """RetryTiming.make_from_asyncio(None) must remain pickleable."""
        timing = RetryTiming.make_from_asyncio(None)
        roundtripped = pickle.loads(pickle.dumps(timing))
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=RetryPolicy.no_retries().copy(timing=roundtripped),
            log=None,
            call_context=None,
        )
        self.assertFalse(roundtripped.is_terminated(attempt))


#############################################################################
class TestAsyncRetryTemplateCall(unittest.IsolatedAsyncioTestCase):
    """Unit tests for the async callable facade of AsyncRetryTemplate."""

    def test_copy_overrides_selected_fields(self) -> None:
        """Clearing the copy's context preserves the shared policy and the original template."""
        original = AsyncRetryTemplate(policy=RetryPolicy.no_retries(), call_context="read")
        copied = original.copy(call_context=None)

        self.assertIsNot(original, copied)
        self.assertEqual("read", original.call_context)
        self.assertIsNone(copied.call_context)
        self.assertIs(original.policy, copied.policy)

    async def test_on_fn_exit_exception_filter_and_override(self) -> None:
        """A per-call filter selects subclasses independently of the template's after_attempt callback."""
        default: list[AttemptOutcome] = []
        selected: list[AttemptOutcome] = []
        attempts: list[AttemptOutcome] = []
        denied = PermissionError("denied")
        invalid = ValueError("invalid")
        other = TypeError()
        template = AsyncRetryTemplate(
            policy=RetryPolicy(max_attempts=2, max_delay_secs=0),
            on_fn_exit=FnExitObserver(callback=default.append),
            after_attempt=attempts.append,
        )
        for error, exceptions in ((denied, (OSError,)), (invalid, (OSError,)), (other, ())):
            fn = AsyncMock(side_effect=error)
            observer = FnExitObserver(callback=selected.append, exceptions=exceptions)
            with self.assertRaises(type(error)) as cm:
                await template.call_with_retries(fn, on_fn_exit=observer)
            self.assertIs(error, cm.exception)
            fn.assert_awaited_once()
        with self.assertRaises(ValueError):
            await template.call_with_retries(AsyncMock(side_effect=invalid))
        await template.call_with_retries(AsyncMock(return_value="ok"))
        self.assertEqual([denied], [outcome.result for outcome in selected])
        self.assertEqual([denied, invalid, other, invalid, "ok"], [outcome.result for outcome in attempts])
        self.assertIs(selected[0], attempts[0])
        self.assertFalse(selected[0].is_exhausted)
        self.assertIsNone(selected[0].giveup_reason)
        self.assertEqual([(False, invalid), (True, "ok")], [(outcome.is_success, outcome.result) for outcome in default])

    async def test_call_context(self) -> None:
        """Checks that the operation name survives a retry and overrides apply to just one call."""
        seen: list[object] = []

        async def fn(attempt: Attempt) -> object:
            if attempt.number == 1:
                raise RetryableError("transient")
            return attempt.call_context

        template = AsyncRetryTemplate(
            policy=RetryPolicy(max_attempts=2, max_delay_secs=0),
            call_context="replicate",
            after_attempt=lambda outcome: seen.append(outcome.attempt.call_context),
        )
        self.assertEqual("snapshot", await template.call_with_retries(fn, call_context="snapshot"))
        self.assertEqual(["snapshot", "snapshot"], seen)
        self.assertIsNone(await template.call_with_retries(fn, call_context=None))
        self.assertIs(False, await template.call_with_retries(fn, call_context=False))
        self.assertEqual("replicate", await template.call_with_retries(fn))

    async def test_reuse_template_across_result_types(self) -> None:
        """A closure binds a deferred operation while the template remains reusable for other result types."""
        calls: list[int] = []

        async def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            if attempt.number == 1:
                raise RetryableError("transient")
            return "ok"

        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )
        after_attempts: list[bool] = []

        async def after_attempt(outcome: AttemptOutcome) -> None:
            after_attempts.append(outcome.is_success)

        template = AsyncRetryTemplate(policy=retry_policy, after_attempt=after_attempt)

        async def run() -> str:
            return await template.call_with_retries(fn)

        self.assertEqual("ok", await run())
        self.assertEqual([1, 2], calls)
        self.assertEqual([False, True], after_attempts)

        async def number(attempt: Attempt) -> int:
            return attempt.number

        count: int = await template.call_with_retries(number, policy=None)
        self.assertEqual(1, count)
        self.assertEqual(1, await template.call_with_retries(number, policy=retry_policy))

    async def test_on_exhaustion_is_per_call(self) -> None:
        """Ensures AsyncRetryTemplate awaits an async on_exhaustion callback."""
        calls: list[int] = []
        outcomes: list[AttemptOutcome] = []

        async def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            raise RetryableError("fail") from ValueError("boom")

        async def on_exhaustion(outcome: AttemptOutcome) -> str:
            await asyncio.sleep(0)
            outcomes.append(outcome)
            return "fallback"

        template = AsyncRetryTemplate(policy=RetryPolicy.no_retries())
        self.assertFalse(callable(template))
        self.assertFalse(hasattr(template, "fn"))
        self.assertFalse(hasattr(template, "on_exhaustion"))

        result: str = await template.call_with_retries(fn, on_exhaustion=on_exhaustion)
        self.assertEqual("fallback", result)
        with self.assertRaisesRegex(ValueError, "boom"):
            await template.call_with_retries(fn)
        self.assertEqual([1, 1], calls)
        self.assertEqual(1, len(outcomes))
        self.assertTrue(all(outcome.is_exhausted for outcome in outcomes))
        self.assertEqual([1], [outcome.attempt.number for outcome in outcomes])


#############################################################################
class TestAsyncRetryTemplateWraps(unittest.IsolatedAsyncioTestCase):
    async def test_wraps_async_function_retries_and_passes_args(self) -> None:
        calls: list[tuple[int, int]] = []
        retry_count = 0

        async def fn(x: int) -> int:
            nonlocal retry_count
            calls.append((retry_count, x))
            retry_count += 1
            if retry_count == 1:
                raise RetryableError("fail")
            return x * 2

        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )
        template: AsyncRetryTemplate = AsyncRetryTemplate(policy=retry_policy, log=None)
        wrapped: Callable[[int], Awaitable[int]] = template.wraps(fn)

        actual: int = await wrapped(5)
        self.assertEqual(10, actual)
        self.assertEqual([(0, 5), (1, 5)], calls)

    async def test_wraps_awaitable_returning_function_retries_and_passes_args(self) -> None:
        """Ensures wraps() accepts synchronous callables that return awaitables."""
        calls: list[tuple[int, int]] = []
        retry_count = 0

        async def async_impl(x: int) -> int:
            nonlocal retry_count
            calls.append((retry_count, x))
            retry_count += 1
            if retry_count == 1:
                raise RetryableError("fail")
            return x * 2

        def fn(x: int) -> Awaitable[int]:
            return async_impl(x)

        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )
        template: AsyncRetryTemplate = AsyncRetryTemplate(policy=retry_policy, log=None)
        wrapped: Callable[[int], Awaitable[int]] = template.wraps(fn)

        actual: int = await wrapped(5)
        self.assertEqual(10, actual)
        self.assertEqual([(0, 5), (1, 5)], calls)

    async def test_wraps_async_callable_object_retries_and_passes_args(self) -> None:
        """Ensures wraps() treats async __call__ objects as async retry targets."""
        calls: list[tuple[int, int]] = []

        class MyAsyncCallable:
            """Async callable that fails once, then succeeds."""

            retry_count = 0

            async def __call__(self, x: int) -> int:
                """Raises RetryableError on first call and returns x*2 thereafter."""
                calls.append((self.retry_count, x))
                self.retry_count += 1
                if self.retry_count == 1:
                    raise RetryableError("fail")
                return x * 2

        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )
        template = AsyncRetryTemplate(policy=retry_policy, log=None)
        wrapped: Callable[[int], Awaitable[int]] = template.wraps(MyAsyncCallable())

        actual: int = await wrapped(5)
        self.assertEqual(10, actual)
        self.assertEqual([(0, 5), (1, 5)], calls)

    async def test_wraps_partial_of_async_callable_object_retries_and_passes_args(self) -> None:
        """Ensures wraps() handles functools.partial(async_callable_obj, ...) correctly."""
        calls: list[tuple[int, int]] = []

        class MyAsyncCallable:
            """Async callable that fails once, then succeeds."""

            retry_count = 0

            async def __call__(self, x: int) -> int:
                """Raises RetryableError on first call and returns x*2 thereafter."""
                calls.append((self.retry_count, x))
                self.retry_count += 1
                if self.retry_count == 1:
                    raise RetryableError("fail")
                return x * 2

        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )
        template: AsyncRetryTemplate = AsyncRetryTemplate(policy=retry_policy, log=None)
        wrapped: Callable[[], Awaitable[int]] = template.wraps(functools.partial(MyAsyncCallable(), 5))

        actual: int = await wrapped()
        self.assertEqual(10, actual)
        self.assertEqual([(0, 5), (1, 5)], calls)

    async def test_wraps_partial_of_async_function_retries_and_passes_args(self) -> None:
        """Ensures wraps() handles functools.partial(async_fn, ...) correctly."""
        calls: list[tuple[int, int]] = []
        retry_count = 0

        async def fn(x: int) -> int:
            nonlocal retry_count
            calls.append((retry_count, x))
            retry_count += 1
            if retry_count == 1:
                raise RetryableError("fail")
            return x * 2

        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )
        template: AsyncRetryTemplate = AsyncRetryTemplate(policy=retry_policy, log=None)
        wrapped: Callable[[], Awaitable[int]] = template.wraps(functools.partial(fn, 5))

        actual: int = await wrapped()
        self.assertEqual(10, actual)
        self.assertEqual([(0, 5), (1, 5)], calls)


#############################################################################
@unittest.skipIf(sys.version_info < (3, 11), "Requires asyncio.timeout() (Python >= 3.11)")
class TestAsyncioAwaitWithRetryableTimeout(unittest.IsolatedAsyncioTestCase):
    """Test retryable timeouts on Python 3.11+ with cooperative awaitables and isolated event loops, separating helper
    behavior from retry-loop coverage."""

    async def test_await_with_timeout_runs_in_caller_task(self) -> None:
        """Require a directly supplied coroutine to share the caller's task across suspension, avoiding child-task scheduling."""
        caller = asyncio.current_task()

        async def operation() -> str:
            self.assertIs(caller, asyncio.current_task())
            await asyncio.sleep(0)
            self.assertIs(caller, asyncio.current_task())
            return "ok"

        loop = asyncio.get_running_loop()
        with patch.object(loop, "time", return_value=loop.time()):
            actual = await asyncio_await_with_retryable_timeout(operation(), timeout_nanos=1_000_000_000)
        self.assertEqual("ok", actual)

    async def test_await_with_timeout_success_and_timeout(self) -> None:
        """Verify success, cooperative cancellation and fresh default errors for positive and nonpositive budgets. Freeze
        the loop clock and advance it inside the operation so deadlines do not race with startup."""
        loop = asyncio.get_running_loop()
        errors: list[RetryableError] = []

        async def immediate() -> str:
            return "ok"

        for timeout_nanos in (1_000_000_000, 0, -1):
            with (
                self.subTest(timeout_nanos=timeout_nanos),
                patch.object(loop, "time", return_value=loop.time()) as clock,
            ):
                with self.subTest("success"):
                    actual = await asyncio_await_with_retryable_timeout(immediate(), timeout_nanos=timeout_nanos)
                    self.assertEqual("ok", actual)

                with self.subTest("timeout"):
                    cancelled = asyncio.Event()

                    async def long_running(cancelled_event: asyncio.Event) -> None:
                        try:
                            clock.return_value += 2
                            await asyncio.Event().wait()  # wait forever until cancellation
                        except asyncio.CancelledError:
                            cancelled_event.set()
                            raise
                        raise AssertionError("unreachable")

                    with self.assertRaises(RetryableError) as exc:
                        await asyncio_await_with_retryable_timeout(long_running(cancelled), timeout_nanos=timeout_nanos)
                    errors.append(exc.exception)
                    self.assertEqual("timeout", exc.exception.display_msg)
                    self.assertIsInstance(exc.exception.__cause__, TimeoutError)
                    self.assertTrue(cancelled.is_set())
        self.assertEqual(3, len({id(error) for error in errors}))

    async def test_await_with_timeout_skips_handler_for_completed_future(self) -> None:
        """Avoid invoking the handler for completed results or propagated errors; completed futures isolate conversion
        from timeout scheduling without leaving unawaited coroutines on failure."""
        raise_retryable_error = MagicMock(side_effect=AssertionError("raise_retryable_error must not be called"))
        for error in (None, TimeoutError("operation"), ValueError("operation"), asyncio.CancelledError("operation")):
            with self.subTest(error=error):
                future: asyncio.Future[str] = asyncio.get_running_loop().create_future()
                if error is None:
                    future.set_result("ok")
                    actual = await asyncio_await_with_retryable_timeout(
                        future, timeout_nanos=0, raise_retryable_error=raise_retryable_error
                    )
                    self.assertEqual("ok", actual)
                else:
                    future.set_exception(error)
                    with self.assertRaises(type(error)) as exc:
                        await asyncio_await_with_retryable_timeout(
                            future, timeout_nanos=0, raise_retryable_error=raise_retryable_error
                        )
                    self.assertIs(error, exc.exception)
        raise_retryable_error.assert_not_called()

    async def test_await_with_timeout_preserves_completed_result_after_deadline(self) -> None:
        """Keep authoritative results when synchronous work exceeds the deadline, using a frozen loop clock for determinism."""
        loop = asyncio.get_running_loop()

        async def operation() -> str:
            clock.return_value += 2
            return "committed"

        with patch.object(loop, "time", return_value=loop.time()) as clock:
            actual = await asyncio_await_with_retryable_timeout(operation(), timeout_nanos=1_000_000_000)
        self.assertEqual("committed", actual)

    async def test_await_with_timeout_propagates_operation_errors(self) -> None:
        """Preserve operation exception identity; cancellation must propagate but asyncio may reconstruct its exception."""

        async def fail(error: BaseException) -> None:
            raise error

        for error in (
            TimeoutError("operation"),
            ValueError("operation"),
            asyncio.CancelledError("operation"),
        ):
            with self.subTest(error=error):
                with self.assertRaises(type(error)) as exc:
                    await asyncio_await_with_retryable_timeout(fail(error), timeout_nanos=1_000_000_000)
                if not isinstance(error, asyncio.CancelledError):
                    self.assertIs(error, exc.exception)

    async def test_await_with_timeout_wraps_operation_timeout_when_requested(self) -> None:
        """Verify opting in invokes the handler once for an operation's TimeoutError and preserves its cause; fail before
        suspension to isolate conversion from timeout scheduling."""
        error = TimeoutError("operation")
        expected_error = RetryableError(display_msg="connect")

        def raise_error(exc: TimeoutError) -> NoReturn:
            raise expected_error from exc

        raise_retryable_error = MagicMock(side_effect=raise_error)

        async def fail() -> None:
            raise error

        with self.assertRaises(RetryableError) as exc:
            await asyncio_await_with_retryable_timeout(
                fail(), timeout_nanos=1_000_000_000, reraise_timeout_error=False, raise_retryable_error=raise_retryable_error
            )
        raise_retryable_error.assert_called_once_with(error)
        self.assertIs(expected_error, exc.exception)
        self.assertIs(error, exc.exception.__cause__)

    async def test_await_with_timeout_uses_cancellation_cleanup_outcome(self) -> None:
        """Preserve cleanup outcomes using real cancellation; advance the frozen loop clock after startup to avoid timing races."""
        loop = asyncio.get_running_loop()
        start_time = loop.time()

        async def long_running(error: Exception | None) -> str:
            try:
                clock.return_value += 2
                await asyncio.Event().wait()  # wait forever until cancellation
            except asyncio.CancelledError:
                if error is not None:
                    raise error from None
            return "cleanup result"

        for error in (None, ValueError("cleanup"), TimeoutError("cleanup")):
            with (
                self.subTest(error=error),
                patch.object(loop, "time", return_value=start_time) as clock,
            ):
                coroutine = long_running(error)
                if error is None:
                    actual = await asyncio_await_with_retryable_timeout(coroutine, timeout_nanos=1_000_000_000)
                    self.assertEqual("cleanup result", actual)
                else:
                    with self.assertRaises(type(error)) as exc:
                        await asyncio_await_with_retryable_timeout(coroutine, timeout_nanos=1_000_000_000)
                    self.assertIs(error, exc.exception)

    async def test_await_with_timeout_propagates_caller_cancellation(self) -> None:
        """Freeze the loop clock so caller cancellation is the only cancellation source; require asynchronous
        cleanup before cancellation propagates."""
        loop = asyncio.get_running_loop()
        started = asyncio.Event()
        blocked = asyncio.Event()
        cleaned_up = asyncio.Event()

        async def long_running() -> None:
            started.set()
            try:
                await blocked.wait()
            finally:
                await asyncio.sleep(0)
                cleaned_up.set()

        with patch.object(loop, "time", return_value=loop.time()):
            task = asyncio.create_task(asyncio_await_with_retryable_timeout(long_running(), timeout_nanos=1_000_000_000))
            await started.wait()
            task.cancel()
            with self.assertRaises(asyncio.CancelledError):
                await task
        self.assertTrue(cleaned_up.is_set())

    async def test_await_with_timeout_accepts_future(self) -> None:
        """Await a pending future through the keyword API; freeze the clock so scheduled completion wins deterministically."""
        loop = asyncio.get_running_loop()
        future: asyncio.Future[str] = loop.create_future()
        with patch.object(loop, "time", return_value=loop.time()):
            loop.call_soon(future.set_result, "ok")
            actual = await asyncio_await_with_retryable_timeout(awaitable=future, timeout_nanos=1_000_000_000)
        self.assertEqual("ok", actual)

    async def test_await_with_timeout_accepts_task(self) -> None:
        """Preserve a supplied task's identity across suspension; freeze the clock to isolate execution from timeout races."""

        async def operation() -> asyncio.Task | None:
            await asyncio.sleep(0)
            return asyncio.current_task()

        loop = asyncio.get_running_loop()
        with patch.object(loop, "time", return_value=loop.time()):
            task = asyncio.create_task(operation())
            actual = await asyncio_await_with_retryable_timeout(awaitable=task, timeout_nanos=1_000_000_000)
        self.assertIs(task, actual)
        self.assertIsNot(asyncio.current_task(), actual)

    async def test_await_with_timeout_cancels_future(self) -> None:
        """Require timeout cancellation to reach a pending future, using a zero budget to avoid timing races."""
        future: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        with self.assertRaises(RetryableError) as exc:
            await asyncio_await_with_retryable_timeout(awaitable=future, timeout_nanos=0)
        self.assertTrue(future.cancelled())
        self.assertIsInstance(exc.exception.__cause__, TimeoutError)

    async def test_await_with_timeout_cancels_task_after_cleanup(self) -> None:
        """Build retry metadata after asynchronous cancellation cleanup, preserving configured metadata and cause;
        synchronize task startup before the zero-budget wait."""
        started = asyncio.Event()
        cleaned_up = asyncio.Event()

        async def operation() -> None:
            started.set()
            try:
                await asyncio.Event().wait()  # wait forever until cancellation
            finally:
                await asyncio.sleep(0)
                cleaned_up.set()

        task = asyncio.create_task(operation())
        await started.wait()
        with self.assertRaises(RetryableError) as exc:
            await asyncio_await_with_retryable_timeout(awaitable=task, timeout_nanos=0)
        self.assertTrue(task.cancelled())
        self.assertTrue(cleaned_up.is_set())
        self.assertIsInstance(exc.exception.__cause__, TimeoutError)
