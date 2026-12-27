# Copyright 2026 Wolfgang Hoschek AT mac DOT com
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
"""GrpcThrottler.call_with_retries[_async]() implements retries with gRPC retry throttling.

Share one GrpcThrottler per server name to limit retries across RPC methods.

Each attempt carries call_context by reference. A custom after_attempt receives outcomes even for attempts rejected before fn
runs. When a RetryableError ends the call, on_exhaustion can raise (the default) or return a fallback.

See https://grpc.io/docs/guides/retry/ and
https://github.com/grpc/proposal/blob/master/A6-client-retries.md#throttling-retry-attempts-and-hedged-rpcs
"""

from __future__ import (
    annotations,
)
import asyncio
import logging
import random
import threading
import unittest
from collections.abc import (
    Awaitable,
    Callable,
)
from fractions import (
    Fraction,
)
from typing import (
    Final,
    NoReturn,
    TypeVar,
    final,
)
from unittest.mock import (
    AsyncMock,
    Mock,
)

from bzfs_main.util.retry import (
    Attempt,
    AttemptOutcome,
    BackoffContext,
    FnExitObserver,
    RetryableError,
    RetryExhaustedError,
    RetryPolicy,
    RetryTerminationError,
    RetryTiming,
    after_attempt_log_failure,
    any_giveup,
    any_giveup_async,
    call_with_retries,
    call_with_retries_async,
    full_jitter_backoff_strategy,
    no_giveup,
    on_exhaustion_raise,
)

_T = TypeVar("_T")


#############################################################################
@final
class GrpcPushbackError(Exception):
    """Negative or malformed grpc-retry-pushback-ms forbids a retry, regardless of the RPC status."""


@final
class GrpcThrottler:
    """Limit retries across all RPC methods, threads and tasks that use the same server name.

    The balance starts at max_tokens. Each successful RPC restores token_ratio tokens (rounded down to three decimal places),
    up to max_tokens. Each RetryableError or GrpcPushbackError raised by fn costs one token, even on the last attempt. Other
    exceptions leave the balance unchanged.
    """

    def __init__(self, *, max_tokens: int = 10, token_ratio: float = 0.1) -> None:
        if type(max_tokens) is not int or not 1 <= max_tokens <= 1000:
            raise ValueError("max_tokens must be an integer in [1, 1000]")
        # Truncate the decimal value to thousandths. Using int(1.001 * 1000) would lose one millitoken
        self._credit: Final[int] = int(Fraction(str(token_ratio)) * 1000)
        if self._credit <= 0:
            raise ValueError("token_ratio must be at least 0.001")
        self._lock: Final[threading.Lock] = threading.Lock()
        self._capacity: Final[int] = max_tokens * 1000
        self._millitokens: int = self._capacity

    @staticmethod
    def _backoff(context: BackoffContext) -> tuple[int, int]:
        """Honor pushback_ms exactly and restart the exponential backoff window for the next ordinary retry."""
        pushback_ms = context.retryable_error.attachment
        if type(pushback_ms) is int and pushback_ms >= 0:
            return pushback_ms * 1_000_000, context.attempt.policy.initial_max_delay_nanos
        return full_jitter_backoff_strategy(context)

    @final
    class _GrpcCall:
        """Call state."""

        def __init__(self, client: GrpcThrottler) -> None:
            self._client: Final[GrpcThrottler] = client
            self._giveup_reason: object | None = None

        def record_response(self, outcome: AttemptOutcome) -> None:
            """Update the shared balance and decide whether to throttle this RPC under the same lock."""
            client = self._client
            with client._lock:
                if outcome.is_success:
                    client._millitokens = min(client._capacity, client._millitokens + client._credit)
                else:
                    client._millitokens = max(0, client._millitokens - 1000)
                    if client._millitokens <= client._capacity // 2:
                        self._giveup_reason = "gRPC retry throttled"

        def giveup(self, outcome: AttemptOutcome) -> object | None:
            return self._giveup_reason

    def call_with_retries(
        self,
        fn: Callable[[Attempt], _T],
        policy: RetryPolicy,
        *,
        giveup: Callable[[AttemptOutcome], object | None] = no_giveup,
        after_attempt: Callable[[AttemptOutcome], None] = after_attempt_log_failure,
        on_exhaustion: Callable[[AttemptOutcome], _T] = on_exhaustion_raise,
        log: logging.Logger | None = None,
        call_context: object = None,
    ) -> _T:
        """Return the result of fn(attempt). The throttler always permits the first RPC attempt.

        For negative or malformed grpc-retry-pushback-ms, fn should raise GrpcPushbackError even for a retryable status. It
        propagates without invoking on_exhaustion. Otherwise, raise RetryableError for retryable statuses only when the RPC
        is safe to repeat.

        For nonnegative grpc-retry-pushback-ms, raise RetryableError(attachment=pushback_ms) with the parsed integer.
        The next retry waits exactly that many milliseconds, then exponential backoff resets.

        By default, server pushback can delay a retry past policy.timeout_secs. Pass
        giveup=giveup_if_backoff_exceeds_deadline to skip retries scheduled at or after the deadline.

        If the policy permits a retry but the failure leaves half of max_tokens or less, on_exhaustion receives an outcome
        with giveup_reason="gRPC retry throttled". If gRPC permits a retry, the user-supplied giveup function can veto it by
        returning a non-None reason.
        """
        call = self._GrpcCall(self)
        return call_with_retries(
            fn,
            policy,
            on_fn_exit=FnExitObserver(callback=call.record_response, exceptions=(GrpcPushbackError,)),
            backoff=self._backoff,
            giveup=any_giveup((call.giveup, giveup)),
            after_attempt=after_attempt,
            on_exhaustion=on_exhaustion,
            log=log,
            call_context=call_context,
        )

    async def call_with_retries_async(
        self,
        fn: Callable[[Attempt], Awaitable[_T]],
        policy: RetryPolicy,
        *,
        giveup: Callable[[AttemptOutcome], object | Awaitable[object]] = no_giveup,
        after_attempt: Callable[[AttemptOutcome], Awaitable[None] | None] = after_attempt_log_failure,
        on_exhaustion: Callable[[AttemptOutcome], _T | Awaitable[_T]] = on_exhaustion_raise,
        log: logging.Logger | None = None,
        call_context: object = None,
    ) -> _T:
        """Async version of call_with_retries()."""
        call = self._GrpcCall(self)
        return await call_with_retries_async(
            fn,
            policy,
            on_fn_exit=FnExitObserver(callback=call.record_response, exceptions=(GrpcPushbackError,)),
            backoff=self._backoff,
            giveup=any_giveup_async((call.giveup, giveup)),
            after_attempt=after_attempt,
            on_exhaustion=on_exhaustion,
            log=log,
            call_context=call_context,
        )


#############################################################################
def suite() -> unittest.TestSuite:
    """Collect all gRPC retry throttling tests for the project test runner."""
    test_cases = [
        TestGrpcRetryThrottler,
        TestAsyncGrpcRetryThrottler,
    ]
    return unittest.TestSuite(unittest.TestLoader().loadTestsFromTestCase(test_case) for test_case in test_cases)


@final
class TestGrpcRetryThrottler(unittest.TestCase):
    def test_after_attempt(self) -> None:
        """A successful send reports its result to the caller's callback exactly once."""
        outcomes: list[AttemptOutcome] = []
        GrpcThrottler().call_with_retries(lambda _: "ok", RetryPolicy.no_retries(), after_attempt=outcomes.append)
        self.assertEqual(["ok"], [outcome.result for outcome in outcomes])

    def test_grpc_throttling_precedes_caller_giveup(self) -> None:
        """Each failure costs one token even when the caller vetoes the retry. At half capacity gRPC decides first."""
        server = GrpcThrottler(max_tokens=6)
        policy = RetryPolicy(max_attempts=2, max_delay_secs=0)
        giveup = Mock(return_value=False)  # Even a falsy reason stops retries
        for expected in (False, False, "gRPC retry throttled"):
            with self.assertRaises(RetryExhaustedError) as cm:
                server.call_with_retries(_succeed_on_retry, policy, giveup=giveup)
            self.assertEqual(expected, cm.exception.outcome.giveup_reason)
        self.assertEqual(2, giveup.call_count)

    def test_fallback_receives_grpc_throttling_reason(self) -> None:
        """A fallback can distinguish throttling from the attempt limit and return the caller's cached response."""
        server = GrpcThrottler(max_tokens=2)
        policy = RetryPolicy(max_attempts=2, max_delay_secs=0)
        cached = object()

        def fallback(outcome: AttemptOutcome) -> object:
            self.assertEqual("gRPC retry throttled", outcome.giveup_reason)
            return outcome.attempt.call_context

        result = server.call_with_retries(_unavailable, policy, on_exhaustion=fallback, call_context=cached)
        self.assertIs(cached, result)

    def test_threshold_and_fractional_recovery(self) -> None:
        """Ten 0.1 credits followed by a failure land exactly at half capacity. One extra credit permits a retry."""
        for ratio in (0.1, 0.1009):  # A6 ignores digits beyond the third decimal place
            with self.subTest(token_ratio=ratio):
                server = GrpcThrottler(max_tokens=4, token_ratio=ratio)
                policy = RetryPolicy(max_attempts=4, max_delay_secs=0)
                with self.assertRaises(RetryExhaustedError) as cm:
                    server.call_with_retries(_unavailable, policy)
                self.assertEqual(2, cm.exception.outcome.attempt.number)
                self.assertEqual("gRPC retry throttled", cm.exception.outcome.giveup_reason)

                for _ in range(10):
                    server.call_with_retries(lambda attempt: None, policy)
                with self.assertRaises(RetryExhaustedError) as cm:
                    server.call_with_retries(_succeed_on_retry, policy)
                self.assertEqual(1, cm.exception.outcome.attempt.number)

                for _ in range(11):
                    server.call_with_retries(lambda attempt: None, policy)
                self.assertEqual(2, server.call_with_retries(_succeed_on_retry, policy))

    def test_one_millitoken_above_threshold(self) -> None:
        """A credit of 1.001 leaves 2.001 tokens after the next failure, just enough to permit a retry."""
        server = GrpcThrottler(max_tokens=4, token_ratio=1.001)
        policy = RetryPolicy(max_attempts=2, max_delay_secs=0)
        with self.assertRaises(RetryExhaustedError):
            server.call_with_retries(_unavailable, policy)
        server.call_with_retries(lambda attempt: None, policy)
        self.assertEqual(2, server.call_with_retries(_succeed_on_retry, policy))

    def test_terminal_failure_and_server_isolation(self) -> None:
        """A RetryableError reduces the balance for just that server, even when the policy disables retries."""
        server = GrpcThrottler(max_tokens=4)
        with self.assertRaises(RetryExhaustedError):
            server.call_with_retries(_unavailable, RetryPolicy.no_retries())
        policy = RetryPolicy(max_attempts=2, max_delay_secs=0)
        with self.assertRaises(RetryExhaustedError) as cm:
            server.call_with_retries(_succeed_on_retry, policy)
        self.assertEqual("gRPC retry throttled", cm.exception.outcome.giveup_reason)
        other = GrpcThrottler(max_tokens=4)
        self.assertEqual(2, other.call_with_retries(_succeed_on_retry, policy))

    def test_odd_capacity_preserves_the_half_token(self) -> None:
        """With five tokens a successful retry leaves 4.5, then two failures hit the exact 2.5 cutoff."""
        server = GrpcThrottler(max_tokens=5, token_ratio=0.5)
        policy = RetryPolicy(max_attempts=4, max_delay_secs=0)
        self.assertEqual(2, server.call_with_retries(_succeed_on_retry, policy))
        with self.assertRaises(RetryExhaustedError) as cm:
            server.call_with_retries(_unavailable, policy)
        self.assertEqual(2, cm.exception.outcome.attempt.number)

    def test_pushback_overrides_delay_and_resets_backoff(self) -> None:
        """Server delays bypass jitter and both policy bounds. The next ordinary retry restarts at the initial window."""
        for pushback_ms in (0, 25, 1000):
            with self.subTest(pushback_ms=pushback_ms):
                clock = _FakeClock()
                policy = RetryPolicy(
                    max_attempts=5, min_delay_secs=0.01, initial_max_delay_secs=0.05, max_delay_secs=0.2, timing=clock.timing
                )
                pushback = RetryableError(attachment=pushback_ms)
                send = Mock(side_effect=[RetryableError(), pushback, RetryableError(), RetryableError(), "ok"])
                self.assertEqual("ok", GrpcThrottler().call_with_retries(send, policy))
                self.assertEqual([50_000_000, pushback_ms * 1_000_000, 50_000_000, 100_000_000], clock.sleeps)

    def test_pushback_cannot_override_throttling(self) -> None:
        """Each failure costs one token. At half capacity the server's requested delay must not cause another retry."""
        clock = _FakeClock()
        policy = RetryPolicy(max_attempts=3, max_delay_secs=0, timing=clock.timing)
        send = Mock(side_effect=RetryableError(attachment=250))
        with self.assertRaises(RetryExhaustedError) as cm:
            GrpcThrottler(max_tokens=4).call_with_retries(send, policy)
        self.assertEqual("gRPC retry throttled", cm.exception.outcome.giveup_reason)
        self.assertEqual([250_000_000], clock.sleeps)

    def test_server_pushback_stops_and_counts_once(self) -> None:
        """GrpcPushbackError costs one token and propagates without backoff or a call to on_exhaustion."""
        server = GrpcThrottler(max_tokens=4, token_ratio=1.001)
        clock = _FakeClock()
        timing = clock.timing.copy(rng=lambda: self.fail("a server veto must bypass backoff"))
        policy = RetryPolicy(max_attempts=3, timing=timing, reraise=False)
        veto = GrpcPushbackError("do not retry")

        def pushback(attempt: Attempt) -> NoReturn:
            raise veto

        with self.assertRaises(GrpcPushbackError) as cm:
            server.call_with_retries(pushback, policy)
        self.assertIs(veto, cm.exception)
        self.assertEqual([], clock.sleeps)

        policy = policy.copy(max_delay_secs=0, timing=clock.timing)
        with self.assertRaises(RetryExhaustedError):
            server.call_with_retries(_succeed_on_retry, policy)  # 3 - 1 = 2, exactly half
        self.assertIs(veto, server.call_with_retries(lambda attempt: veto, policy))  # returning it earns 1.001
        self.assertEqual(2, server.call_with_retries(_succeed_on_retry, policy))  # 3.001 - 1 > 2

    def test_interleaved_failure_preserves_retry_decision(self) -> None:
        """Another RPC failing during backoff calculation cannot revoke a retry the throttler already allowed."""
        server = GrpcThrottler(max_tokens=4)

        def interleaved_rng() -> random.Random:
            with self.assertRaises(RetryExhaustedError):
                server.call_with_retries(_unavailable, RetryPolicy.no_retries())
            return random.Random(42)

        timing = RetryTiming(rng=interleaved_rng, sleep=lambda nanos, attempt: None)
        self.assertEqual(2, server.call_with_retries(_succeed_on_retry, RetryPolicy(max_attempts=2, timing=timing)))

    def test_interrupted_backoff_costs_one_token(self) -> None:
        """One failed RPC costs one token even when after_attempt reports both the planned retry and its cancellation."""
        server = GrpcThrottler(max_tokens=5)
        clock = _FakeClock()
        timing = clock.timing.copy(is_terminated=lambda attempt: bool(clock.sleeps))
        policy = RetryPolicy(max_attempts=2, max_delay_secs=0)
        outcomes: list[AttemptOutcome] = []
        with self.assertRaises(RetryExhaustedError) as cm:
            server.call_with_retries(_unavailable, policy.copy(timing=timing), after_attempt=outcomes.append)
        self.assertTrue(cm.exception.outcome.is_terminated)
        self.assertEqual([(1, False), (1, True)], [(outcome.attempt.number, outcome.is_final) for outcome in outcomes])

        # One debit leaves 4 tokens. The next failure leaves 3, above the 2.5 cutoff. Success restores 0.1.
        self.assertEqual(2, server.call_with_retries(_succeed_on_retry, policy))
        with self.assertRaises(RetryExhaustedError):
            server.call_with_retries(_succeed_on_retry, policy)  # 3.1 - 1 = 2.1, below the cutoff

    def test_balance_is_bounded_and_successful_retries_earn_credit(self) -> None:
        """Repeated failures cannot create debt and extra successes cannot stockpile credits above capacity."""
        server = GrpcThrottler(max_tokens=4, token_ratio=1)
        policy = RetryPolicy(max_attempts=4, max_delay_secs=0)
        for _ in range(6):
            with self.assertRaises(RetryExhaustedError):
                server.call_with_retries(_unavailable, RetryPolicy.no_retries())
        for _ in range(4):
            server.call_with_retries(lambda attempt: None, policy)
        for _ in range(3):
            self.assertEqual(2, server.call_with_retries(_succeed_on_retry, policy))
        server.call_with_retries(lambda attempt: None, policy)
        with self.assertRaises(RetryExhaustedError) as cm:
            server.call_with_retries(_unavailable, policy)
        self.assertEqual(2, cm.exception.outcome.attempt.number)

    def test_only_qualified_failures_count(self) -> None:
        """Shutdown, a RetryableError before fn runs and a ValueError from fn all leave the balance unchanged."""
        server = GrpcThrottler(max_tokens=4)
        policy = RetryPolicy(max_attempts=2, max_delay_secs=0)
        terminated = RetryTiming(is_terminated=lambda attempt: True)
        with self.assertRaises(RetryTerminationError):
            server.call_with_retries(lambda attempt: self.fail(), policy.copy(timing=terminated))
        timing = RetryTiming(on_before_attempt=_unavailable)
        with self.assertRaises(RetryExhaustedError):
            server.call_with_retries(lambda attempt: self.fail(), policy.copy(timing=timing, max_attempts=1))

        def invalid_argument(attempt: Attempt) -> NoReturn:
            raise ValueError("invalid argument")

        with self.assertRaisesRegex(ValueError, "invalid argument"):
            server.call_with_retries(invalid_argument, policy)
        self.assertEqual(2, server.call_with_retries(_succeed_on_retry, policy))

    def test_invalid_configuration(self) -> None:
        """Reject invalid A6 capacities and ratios that cannot restore a single millitoken."""
        for max_tokens in (0, 1001, True):
            with self.assertRaises(ValueError):
                GrpcThrottler(max_tokens=max_tokens)
        for ratio in (0, -1, 0.0009, float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                GrpcThrottler(token_ratio=ratio)


#############################################################################
@final
class TestAsyncGrpcRetryThrottler(unittest.IsolatedAsyncioTestCase):
    async def test_pushback_resets_async_backoff(self) -> None:
        """Await the exact pushback delay and restart the next ordinary retry at the initial jitter window."""
        server = GrpcThrottler()
        clock = _FakeClock()
        sleep_async = AsyncMock(side_effect=clock.sleep)
        timing = clock.timing.copy(sleep_async=sleep_async)
        policy = RetryPolicy(max_attempts=4, initial_max_delay_secs=0.05, max_delay_secs=0.2, timing=timing)
        send = AsyncMock(side_effect=[RetryableError(), RetryableError(attachment=250), RetryableError(), "ok"])
        self.assertEqual("ok", await server.call_with_retries_async(send, policy))
        self.assertEqual(3, sleep_async.await_count)
        self.assertEqual([50_000_000, 250_000_000, 50_000_000], clock.sleeps)
        self.assertEqual(7100, server._millitokens)  # three failures and one success

    async def test_throttling_precedes_async_veto(self) -> None:
        """At half capacity gRPC skips the caller's veto. Both reasons reach the async fallback with the original context."""
        server = GrpcThrottler(max_tokens=4)
        policy = RetryPolicy(max_attempts=2, max_delay_secs=0)
        giveup = AsyncMock(return_value=False)  # Any non-None reason stops retries
        cached = object()
        outcomes: list[AttemptOutcome] = []

        async def fallback(outcome: AttemptOutcome) -> object:
            self.assertIs(outcome, outcomes[-1])
            return outcome.attempt.call_context

        send = AsyncMock(side_effect=RetryableError("unavailable"))
        for reason in (False, "gRPC retry throttled"):
            result = await server.call_with_retries_async(
                send, policy, giveup=giveup, after_attempt=outcomes.append, on_exhaustion=fallback, call_context=cached
            )
            self.assertIs(cached, result)
            self.assertEqual(reason, outcomes[-1].giveup_reason)
        giveup.assert_awaited_once()
        self.assertEqual(2, send.await_count)

    async def test_interleaved_sync_failure_preserves_async_retry(self) -> None:
        """A synchronous RPC reaches half capacity during backoff calculation. The async RPC already earned its retry."""
        server = GrpcThrottler(max_tokens=4)
        clock = _FakeClock()

        def interleaved_rng() -> random.Random:
            with self.assertRaises(RetryExhaustedError):
                server.call_with_retries(_unavailable, RetryPolicy.no_retries())
            return clock.timing.rng()

        policy = RetryPolicy(max_attempts=2, max_delay_secs=0, timing=clock.timing.copy(rng=interleaved_rng))
        send = AsyncMock(side_effect=[RetryableError(), "ok"])
        self.assertEqual("ok", await server.call_with_retries_async(send, policy))
        self.assertEqual(2100, server._millitokens)

    async def test_only_server_pushback_costs_a_token_on_permanent_exit(self) -> None:
        """A server veto costs one token. Cancellation and local errors leave the balance unchanged."""
        server = GrpcThrottler(max_tokens=4)
        policy = RetryPolicy(max_attempts=2, max_delay_secs=0)
        for error in (GrpcPushbackError(), asyncio.CancelledError(), ValueError()):
            with self.subTest(error=error), self.assertRaises(type(error)):
                await server.call_with_retries_async(AsyncMock(side_effect=error), policy)
            self.assertEqual(3000, server._millitokens)

    async def test_cancelled_backoff_keeps_one_debit(self) -> None:
        """Cancelling the backoff leaves the failed send charged once, affecting the next synchronous retry."""
        server = GrpcThrottler(max_tokens=4)
        timing = RetryTiming(sleep_async=AsyncMock(side_effect=asyncio.CancelledError()))
        policy = RetryPolicy(max_attempts=2, max_delay_secs=0, timing=timing)
        after_attempt = AsyncMock(return_value=None)
        send = AsyncMock(side_effect=RetryableError("unavailable"))
        with self.assertRaises(asyncio.CancelledError):
            await server.call_with_retries_async(send, policy, after_attempt=after_attempt)
        send.assert_awaited_once()
        after_attempt.assert_awaited_once()
        self.assertEqual(3000, server._millitokens)
        with self.assertRaises(RetryExhaustedError) as cm:
            server.call_with_retries(_succeed_on_retry, policy)
        self.assertEqual("gRPC retry throttled", cm.exception.outcome.giveup_reason)


#############################################################################
@final
class _FakeClock:
    """Drive unit tests with exact nanosecond times and scripted random draws, without wall-clock sleeps."""

    def __init__(self, *draws: float) -> None:
        self.current_time_nanos: int = 0
        self.sleeps: Final[list[int]] = []
        rng = Mock(spec=random.Random)
        rng.random.side_effect = draws
        rng.randint.side_effect = lambda low, high: high  # expose each full-jitter window
        self.timing: Final[RetryTiming] = RetryTiming(
            monotonic_ns=lambda: self.current_time_nanos, sleep=self.sleep, rng=lambda: rng
        )

    def sleep(self, nanos: int, attempt: Attempt) -> None:
        """Advance the clock and preserve each requested delay for assertions about ordering."""
        self.sleeps.append(nanos)
        self.current_time_nanos += nanos


def _unavailable(attempt: Attempt) -> NoReturn:
    raise RetryableError("unavailable")


def _succeed_on_retry(attempt: Attempt) -> int:
    if attempt.number == 1:
        raise RetryableError("unavailable")
    return attempt.number
