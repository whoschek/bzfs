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
"""AwsAdaptiveThrottler.call_with_retries[_async]() implements retries with AWS adaptive retry mode.

Use one AwsAdaptiveThrottler per independently throttled resource (e.g., a DynamoDB table) to pace all sends.

Each attempt carries call_context by reference. A custom after_attempt receives outcomes even for attempts rejected before fn
runs. When a RetryableError ends the call, on_exhaustion can raise (the default) or return a fallback.

See https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html
and https://github.com/boto/botocore/blob/develop/botocore/retries/adaptive.py
"""

from __future__ import (
    annotations,
)
import asyncio
import logging
import math
import random
import threading
import unittest
from collections.abc import (
    Awaitable,
    Callable,
)
from typing import (
    Final,
    NoReturn,
    TypeVar,
    final,
)
from unittest.mock import (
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
    no_giveup,
    on_exhaustion_raise,
)

_T = TypeVar("_T")
_SECOND: Final = 1_000_000_000  # nanoseconds
# Check for shutdown even when the caller replaces the policy's on_before_attempt hook
_check_termination: Final = RetryTiming().on_before_attempt


#############################################################################
@final
class ServerThrottledError(Exception):
    """The server throttled the request and a retry is unsafe or forbidden."""


@final
class _AwsCubicRateLimiter:
    """Measure the response rate before throttling starts so the first limit reflects actual traffic.

    After the first throttled response, CUBIC adjusts the token refill rate as requests finish. Rate measurements, refills
    and deadlines all use the retry policy's monotonic clock. To notice faster refills, each waiter requests at most
    100 ms of sleep before checking the bucket again.
    """

    _BETA: Final[float] = 0.7
    _SCALE: Final[float] = 0.4
    _MAX_TOKEN_SLEEP_NANOS: Final[int] = 100_000_000  # 100ms

    def __init__(self, timing: RetryTiming) -> None:
        self._timing: Final[RetryTiming] = timing
        self._monotonic_ns: Final[Callable[[], int]] = timing.monotonic_ns
        self._lock: Final[threading.Lock] = threading.Lock()
        self._is_rate_limiting_active: bool = False
        self._tokens: float = 0
        self._refill_rate: float = 1
        current_time_nanos: int = self._monotonic_ns()
        self._last_refill_nanos: int = current_time_nanos
        # anchor the first sample at the start of this second:
        self._last_sample_nanos: int = current_time_nanos - current_time_nanos % _SECOND
        self._responses: int = 0
        self._response_rate: float = 0
        self._last_throttle_nanos: int = current_time_nanos
        self._cubic_peak_rate: float = 0
        self._k_secs: float = 0

    def _refill(self, current_time_nanos: int) -> None:
        elapsed_nanos: float = (current_time_nanos - self._last_refill_nanos) / _SECOND
        self._tokens = min(self._tokens + self._refill_rate * elapsed_nanos, max(1.0, self._refill_rate))
        self._last_refill_nanos = current_time_nanos

    def _delay_nanos(self, current_time_nanos: int) -> int:
        if (not self._is_rate_limiting_active) or self._tokens >= 1:
            return 0
        # Keep the due time fixed across early wakeups. Repeated fractional refills would accumulate rounding error
        ready_at: int = self._last_refill_nanos + math.ceil((1 - self._tokens) * _SECOND / self._refill_rate)
        return max(0, ready_at - current_time_nanos)

    def giveup(self, outcome: AttemptOutcome) -> object | None:
        """Return None if the retry can start before its deadline, otherwise the reason to stop.

        The wait for a send token overlaps the backoff. Only the longer wait needs to fit.
        """
        attempt: Attempt = outcome.attempt
        with self._lock:
            # Computing the backoff may itself have consumed part of the remaining time
            current_time_nanos: int = self._monotonic_ns()
            remaining_nanos: int = attempt.call_start_time_nanos + attempt.policy.timeout_nanos - current_time_nanos
            if outcome.sleep_nanos >= remaining_nanos:
                return "backoff exceeds deadline"
            if self._delay_nanos(current_time_nanos) >= remaining_nanos:
                return "AWS send delay exceeds deadline"
        return None

    def _acquire_or_delay_nanos(self, attempt: Attempt) -> int:
        """Return zero on admission or a positive delay before trying again, without reserving a future token."""
        _check_termination(attempt)
        with self._lock:
            current_time_nanos: int = self._monotonic_ns()
            delay_nanos: int = self._delay_nanos(current_time_nanos)
            _check_termination(attempt)
            if (
                attempt.number > 1
                and current_time_nanos + delay_nanos >= attempt.call_start_time_nanos + attempt.policy.timeout_nanos
            ):
                raise TimeoutError("AWS retry missed its send deadline")
            if delay_nanos > 0:
                # Bound only the sleep. The full token delay determines whether the retry can meet its deadline.
                return min(delay_nanos, self._MAX_TOKEN_SLEEP_NANOS)
            if self._is_rate_limiting_active:
                # A later failure in timing.on_before_attempt does not restore this send token
                self._refill(current_time_nanos)
                self._tokens = max(0.0, self._tokens - 1)  # roundoff cannot create debt
            return 0

    def before_attempt(self, attempt: Attempt) -> int:
        """Wait for a send token if rate limiting is active. Raise TimeoutError if a retry cannot start before its deadline,
        even when rate limiting is inactive. The deadline never blocks the first attempt.

        Return zero nanos because the wait is complete. The retry loop includes the wait in attempt.idle_nanos.
        """
        while delay_nanos := self._acquire_or_delay_nanos(attempt):
            # Sleep outside the lock. Another caller may take the token or change the rate, so recheck on wakeup
            self._timing.sleep(delay_nanos, attempt)
        return 0

    async def before_attempt_async(self, attempt: Attempt) -> int:
        """Wait cooperatively for admission, rechecking after each wakeup just like before_attempt()."""
        while delay_nanos := self._acquire_or_delay_nanos(attempt):
            await self._timing.sleep_async(delay_nanos, attempt)
        return 0

    def record(self, *, throttled: bool) -> None:
        """Update the send rate for one completed request. A throttled response activates rate limiting even when the request
        cannot be retried."""
        with self._lock:
            # Concurrent fn exits can arrive out of order. Sample under the lock so refill time never goes backwards
            current_time_nanos: int = self._monotonic_ns()
            # Credit the elapsed time at the rate that applied during that interval
            self._refill(current_time_nanos)

            # Include the response that crosses a half-second boundary in the completed sample
            self._responses += 1
            sample_nanos: int = current_time_nanos - current_time_nanos % (_SECOND // 2)
            if sample_nanos > self._last_sample_nanos:
                rate: float = self._responses * _SECOND / (sample_nanos - self._last_sample_nanos)
                self._response_rate = 0.8 * rate + 0.2 * self._response_rate
                self._responses = 0
                self._last_sample_nanos = sample_nanos

            # The CUBIC curve starts at 70% of the peak and reaches the peak again after _k_secs
            if throttled:
                if self._is_rate_limiting_active:
                    self._cubic_peak_rate = min(self._response_rate, self._refill_rate)
                else:
                    self._cubic_peak_rate = self._response_rate
                self._k_secs = (self._cubic_peak_rate * (1 - self._BETA) / self._SCALE) ** (1 / 3)
                self._last_throttle_nanos = current_time_nanos
                self._is_rate_limiting_active = True
                candidate: float = self._BETA * self._cubic_peak_rate
            else:
                elapsed_secs: float = (current_time_nanos - self._last_throttle_nanos) / _SECOND
                candidate = self._cubic_peak_rate + self._SCALE * (elapsed_secs - self._k_secs) ** 3
            # Limit recovery to twice the measured rate, with a floor of one request every two seconds
            self._refill_rate = max(0.5, min(candidate, 2 * self._response_rate))
            # Keep at most one second of traffic, with room for at least one request
            self._tokens = min(self._tokens, max(1.0, self._refill_rate))


#############################################################################
_AWS_RETRY_POLICY: Final[RetryPolicy] = RetryPolicy(max_attempts=3, initial_max_delay_secs=0.05, max_delay_secs=20)


@final
class AwsAdaptiveThrottler:
    """Share a send rate and retry quota across requests to one AWS resource.

    After the service throttles a request, every send requires a token. Send tokens replenish over time. Only successful
    requests replenish the retry quota.

    The first attempt of each call can wait indefinitely for a token. That wait counts toward the retry deadline set by
    RetryPolicy.timeout_secs. Use RetryTiming.make_from(event) to interrupt synchronous waits or
    RetryTiming.make_from_asyncio(event) for asyncio waits. The default policy allows up to three attempts per call.
    """

    _CAPACITY: Final[int] = 500

    def __init__(self, *, policy: RetryPolicy = _AWS_RETRY_POLICY) -> None:
        self._policy: Final[RetryPolicy] = policy
        self._limiter: Final[_AwsCubicRateLimiter] = _AwsCubicRateLimiter(policy.timing)
        self._lock: Final[threading.Lock] = threading.Lock()
        self._quota: int = self._CAPACITY

    @staticmethod
    def _is_throttle(error: object) -> bool:
        return isinstance(error, ServerThrottledError) or (
            isinstance(error, RetryableError) and error.category == "THROTTLING"
        )

    @staticmethod
    def _backoff(context: BackoffContext) -> tuple[int, int]:
        """Apply full jitter using the current error's base delay and the total number of attempts.

        The base is one second for throttling and policy.initial_max_delay_nanos otherwise (50 ms by default). Sample from
        zero up to min(policy.max_delay_nanos, base * 2**(attempt.number - 1)). An integer attachment supplies
        x-amz-retry-after in milliseconds. It can extend the sampled delay by at most five seconds, even beyond the policy
        cap (20 seconds by default).
        """
        policy: RetryPolicy = context.attempt.policy
        error: RetryableError = context.retryable_error
        base: int = _SECOND if AwsAdaptiveThrottler._is_throttle(error) else policy.initial_max_delay_nanos
        cap: int = policy.max_delay_nanos
        # An immediate retry still advances the exponent. Bound it even when the policy allows unlimited attempts.
        # A base as small as 1 ns reaches the cap by the time the exponent equals cap.bit_length().
        retry: int = min(context.attempt.number - 1, cap.bit_length())
        window: int = min(cap, base * 2**retry)
        delay_nanos: int = int(context.rng.random() * window) if window else 0
        if isinstance(error.attachment, int):
            delay_nanos = max(delay_nanos, min(error.attachment * 1_000_000, delay_nanos + 5 * _SECOND))
        return delay_nanos, context.curr_max_delay_nanos

    @final
    class _AwsCall:
        """Call state."""

        def __init__(self, client: AwsAdaptiveThrottler) -> None:
            self._client: Final[AwsAdaptiveThrottler] = client
            self._last_send_number: int = 0
            self._refund: int = 1  # A successful first send earns one token. A successful retry restores its cost.

        def record_response(self, outcome: AttemptOutcome) -> None:
            self._last_send_number = outcome.attempt.number
            # Even permanent failures count toward the measured response rate
            client = self._client
            client._limiter.record(throttled=not outcome.is_success and client._is_throttle(outcome.result))
            if outcome.is_success:
                with client._lock:
                    client._quota = min(client._CAPACITY, client._quota + self._refund)

        def acquire_retry_quota(self, outcome: AttemptOutcome) -> object | None:
            # Spend quota only if both backoff and rate limiting leave time for another send
            limiter_giveup_reason: object | None = self._client._limiter.giveup(outcome)
            if limiter_giveup_reason is not None:
                return limiter_giveup_reason
            if outcome.attempt.number != self._last_send_number:
                return None  # fn did not run on this attempt. Preserve the quota and any pending refund.
            client = self._client
            cost: int = 5 if client._is_throttle(outcome.result) else 14
            with client._lock:
                if client._quota < cost:
                    return "AWS retry quota exhausted"
                client._quota -= cost
            self._refund = cost
            return None

    def call_with_retries(
        self,
        fn: Callable[[Attempt], _T],
        *,
        giveup: Callable[[AttemptOutcome], object | None] = no_giveup,
        after_attempt: Callable[[AttemptOutcome], None] = after_attempt_log_failure,
        on_exhaustion: Callable[[AttemptOutcome], _T] = on_exhaustion_raise,
        log: logging.Logger | None = None,
        call_context: object = None,
    ) -> _T:
        """Return the response from fn(attempt), which sends one request per invocation.

        For transient failures, fn should raise RetryableError only if the request is safe to repeat. If the service
        throttles a request, raise RetryableError(category="THROTTLING") when a retry is safe or ServerThrottledError when it
        is unsafe.

        Any non-None reason from the user-supplied giveup function stops retries before the send deadline and quota checks.
        If the quota or deadline prevents scheduling a retry, on_exhaustion runs. If a scheduled retry can no longer start
        before the deadline, the rate limiter raises TimeoutError without calling on_exhaustion.
        """
        call = self._AwsCall(self)
        return call_with_retries(
            fn,
            self._policy,
            before_attempt=self._limiter.before_attempt,
            on_fn_exit=FnExitObserver(callback=call.record_response),
            backoff=self._backoff,
            giveup=any_giveup((giveup, call.acquire_retry_quota)),
            after_attempt=after_attempt,
            on_exhaustion=on_exhaustion,
            log=log,
            call_context=call_context,
        )

    async def call_with_retries_async(
        self,
        fn: Callable[[Attempt], Awaitable[_T]],
        *,
        giveup: Callable[[AttemptOutcome], object | Awaitable[object]] = no_giveup,
        after_attempt: Callable[[AttemptOutcome], Awaitable[None] | None] = after_attempt_log_failure,
        on_exhaustion: Callable[[AttemptOutcome], _T | Awaitable[_T]] = on_exhaustion_raise,
        log: logging.Logger | None = None,
        call_context: object = None,
    ) -> _T:
        """Async version of call_with_retries()."""
        call = self._AwsCall(self)
        return await call_with_retries_async(
            fn,
            self._policy,
            before_attempt=self._limiter.before_attempt_async,
            on_fn_exit=FnExitObserver(callback=call.record_response),
            backoff=self._backoff,
            giveup=any_giveup_async((giveup, call.acquire_retry_quota)),
            after_attempt=after_attempt,
            on_exhaustion=on_exhaustion,
            log=log,
            call_context=call_context,
        )


#############################################################################
def suite() -> unittest.TestSuite:
    """Collect all AWS adaptive retry mode tests for the project test runner."""
    test_cases = [
        TestAwsAdaptiveThrottler,
        TestAsyncAwsAdaptiveThrottler,
    ]
    return unittest.TestSuite(unittest.TestLoader().loadTestsFromTestCase(test_case) for test_case in test_cases)


@final
class TestAwsAdaptiveThrottler(unittest.TestCase):
    def test_after_attempt(self) -> None:
        """A successful send reports its result to the caller's callback exactly once."""
        outcomes: list[AttemptOutcome] = []
        AwsAdaptiveThrottler().call_with_retries(lambda _: "ok", after_attempt=outcomes.append)
        self.assertEqual(["ok"], [outcome.result for outcome in outcomes])

    def test_caller_giveup_precedes_deadline_and_quota(self) -> None:
        """A veto after a throttled retry preserves pacing and the first retry's cost, even with a fallback."""

        def send(attempt: Attempt) -> NoReturn:
            if attempt.number == 1:
                raise RetryableError("unavailable")
            raise RetryableError(category="THROTTLING")

        for timeout in (2, 3):  # The next send token is due at 2 s. Only the longer deadline permits a retry
            with self.subTest(timeout=timeout):
                clock = _FakeClock()
                policy = _AWS_RETRY_POLICY.copy(max_delay_secs=0, timeout_secs=timeout, timing=clock.timing)
                client = AwsAdaptiveThrottler(policy=policy)
                reason = client.call_with_retries(
                    send, giveup=Mock(side_effect=[None, "stop"]), on_exhaustion=lambda outcome: outcome.giveup_reason
                )
                self.assertEqual("stop", reason)
                self.assertEqual([0], clock.sleeps)
                self.assertEqual(500 - 14, client._quota)
                self.assertEqual(2 * _SECOND, client.call_with_retries(lambda attempt: attempt.before_attempt_sleep_nanos()))

    def test_giveup_exception_preserves_quota(self) -> None:
        """Even a RetryableError raised by giveup propagates immediately, before any retry charge or notification."""
        clock = _FakeClock()
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(max_delay_secs=0, timing=clock.timing))
        error = RetryableError("callback failed")
        with self.assertRaises(RetryableError) as cm:
            client.call_with_retries(
                _unavailable,
                giveup=Mock(side_effect=error),
                after_attempt=lambda _: self.fail("unexpected after_attempt"),
                on_exhaustion=lambda _: self.fail("unexpected on_exhaustion"),
            )
        self.assertIs(error, cm.exception)
        self.assertEqual([], clock.sleeps)
        self.assertEqual(500, client._quota)

    def test_fallback_does_not_refund_retry_quota(self) -> None:
        """Returning a cached response after a failed retry must not refund the retry cost."""
        policy = _AWS_RETRY_POLICY.copy(max_attempts=2, max_delay_secs=0, timing=_FakeClock().timing)
        client = AwsAdaptiveThrottler(policy=policy)
        cached = object()
        result = client.call_with_retries(
            _unavailable, on_exhaustion=lambda outcome: outcome.attempt.call_context, call_context=cached
        )
        self.assertIs(cached, result)
        self.assertEqual(500 - 14, client._quota)

    def test_returned_throttling_error_is_a_success(self) -> None:
        """Only a raised throttling error enables pacing. A normal return may carry any Python object."""
        clock = _FakeClock()
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=clock.timing))
        retryable = RetryableError(category="THROTTLING")
        terminal = ServerThrottledError()
        self.assertIs(retryable, client.call_with_retries(lambda attempt: retryable))
        self.assertIs(terminal, client.call_with_retries(lambda attempt: terminal))
        client.call_with_retries(lambda attempt: None)
        self.assertEqual([], clock.sleeps)

    def test_non_retryable_throttle_paces_the_next_call(self) -> None:
        """ServerThrottledError delays the next call without consuming retry quota or retrying the failed request."""
        clock = _FakeClock()
        clock.current_time_nanos = 750_000_000  # botocore starts the first sample at the preceding whole second.
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=clock.timing, reraise=False))
        error = ServerThrottledError("too many requests")

        def write(attempt: Attempt) -> NoReturn:
            raise error

        with self.assertRaises(ServerThrottledError) as cm:
            client.call_with_retries(write)
        self.assertIs(error, cm.exception)
        self.assertEqual([], clock.sleeps)
        self.assertEqual(500, client._quota)
        # The response at 750 ms closes a 500 ms sample, giving 0.8 * (1 / 0.5) * 0.7 = 1.12 sends/s
        self.assertEqual(892_857_143, client.call_with_retries(lambda attempt: attempt.before_attempt_sleep_nanos()))

    def test_backoff_then_send_token_then_next_call(self) -> None:
        """The 500 ms backoff overlaps the two-second wait for a send token, so the retry meets the 2.25 s deadline."""
        clock = _FakeClock(0.5)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=clock.timing, timeout_secs=2.25))

        def send(attempt: Attempt) -> Attempt:
            if attempt.number == 1:
                raise RetryableError(category="THROTTLING")
            return attempt

        retry = client.call_with_retries(send)
        self.assertEqual([500_000_000] + [100_000_000] * 15, clock.sleeps)
        self.assertEqual(1_500_000_000, retry.before_attempt_sleep_nanos())
        self.assertEqual(2_000_000_000, retry.idle_nanos)
        # Two responses in two seconds yield a smoothed rate of 0.8/s, capping recovery at 1.6/s
        first = client.call_with_retries(lambda attempt: attempt)
        self.assertEqual(1, first.number)
        self.assertEqual(625_000_000, first.before_attempt_sleep_nanos())

    def test_terminal_throttle_and_competing_waiters(self) -> None:
        """Even with retries disabled, the next caller must wait again if another request takes the first token."""
        clock = _FakeClock()

        def wait(nanos: int, attempt: Attempt) -> None:
            self.assertFalse(client._limiter._lock.locked())  # prevent a deadlock on re-entry
            clock.sleep(nanos, attempt)
            if clock.current_time_nanos == 2 * _SECOND:
                self.assertEqual(2 * _SECOND, client.call_with_retries(lambda other: other.attempt_start_time_nanos))

        policy = _AWS_RETRY_POLICY.copy(max_attempts=1, timing=clock.timing.copy(sleep=wait))
        client = AwsAdaptiveThrottler(policy=policy)
        with self.assertRaises(RetryExhaustedError):
            client.call_with_retries(_throttled)
        self.assertEqual(500, client._quota)
        self.assertEqual(2_625_000_000, client.call_with_retries(lambda attempt: attempt.attempt_start_time_nanos))
        self.assertEqual([100_000_000] * 26 + [25_000_000], clock.sleeps)
        self.assertEqual(500, client._quota)

    def test_bursty_responses_and_cubic_recovery(self) -> None:
        """A second throttle interrupts recovery during a burst. After a lull, the response rate caps the refill rate."""
        clock = _FakeClock()
        limiter = _AwsCubicRateLimiter(clock.timing)
        # The raw samples are 1, 4, 4, 4, 2, 2 and 1/2 responses/s. Each contributes 80% of the new smoothed rate.
        # For peak P and t seconds since throttling, the uncapped rate is P + 0.4 * (t - cbrt(0.75 * P))**3.
        for millis, throttled, response_rate, refill_rate in (
            (1250, False, 0.8, 0.78125),
            (1350, False, 0.8, 0.98415),
            (1550, True, 3.36, 2.352),  # First peak is the measured response rate.
            (1850, False, 3.36, 2.88248925142),
            (2150, False, 3.872, 3.18384172343),
            (2450, True, 3.872, 2.22868920640),  # Second peak is the lower refill rate from 2150 ms.
            (2750, False, 3.9744, 2.73828357771),
            (3450, False, 2.39488, 3.16858590421),
            (3950, False, 2.078976, 3.18558653181),
            (5550, False, 0.8157952, 1.6315904),  # Capped at twice the smoothed response rate.
        ):
            with self.subTest(millis=millis):
                clock.current_time_nanos = millis * 1_000_000
                limiter.record(throttled=throttled)
                self.assertAlmostEqual(response_rate, limiter._response_rate)
                self.assertAlmostEqual(refill_rate, limiter._refill_rate)

    def test_refill_at_old_rate_and_clamp_on_shrink(self) -> None:
        """The bucket refills at the old rate, then discards any tokens above its new capacity."""
        clock = _FakeClock()
        # Rate samples align to clock boundaries, token accrual starts at construction
        clock.current_time_nanos = 250_000_000
        limiter = _AwsCubicRateLimiter(clock.timing)
        for _ in range(9):
            limiter.record(throttled=False)
        clock.current_time_nanos = 2_000_000_000
        limiter.record(throttled=True)
        self.assertAlmostEqual(2.8, limiter._refill_rate)
        self.assertAlmostEqual(0.875, limiter._tokens)  # 1.75 seconds at 0.5/s
        clock.current_time_nanos += 1_000_000_000
        limiter.record(throttled=True)
        self.assertAlmostEqual(1.12, limiter._refill_rate)
        self.assertAlmostEqual(1.12, limiter._tokens)

    def test_failed_admission_does_not_spend_retry_quota(self) -> None:
        """A RetryableError from timing.on_before_attempt counts toward max_attempts without consuming retry quota."""
        timing = _FakeClock().timing.copy(on_before_attempt=_unavailable)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(max_delay_secs=0, timing=timing))
        proposals: list[AttemptOutcome] = []
        with self.assertRaises(RetryExhaustedError) as cm:
            client.call_with_retries(lambda attempt: self.fail("sent despite failed admission"), giveup=proposals.append)
        self.assertEqual([1, 2], [outcome.attempt.number for outcome in proposals])
        self.assertEqual(3, cm.exception.outcome.attempt.number)
        self.assertEqual(500, client._quota)

    def test_failed_admission_preserves_pending_refund(self) -> None:
        """If fn never runs on attempt two, success on attempt three still restores the 14 tokens spent after attempt one."""
        balances: list[int] = []

        def admit(attempt: Attempt) -> None:
            balances.append(client._quota)
            if attempt.number == 2:
                raise RetryableError(category="THROTTLING")

        timing = _FakeClock(0.5, 0.5).timing.copy(on_before_attempt=admit)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=timing))
        self.assertEqual(3, client.call_with_retries(_succeed_on_retry))
        self.assertEqual([500, 486, 486], balances)
        self.assertEqual(500, client._quota)

    def test_quota_exhaustion_and_replenishment(self) -> None:
        """After 35 retries at 14 tokens each, 10 of 500 tokens remain. Four first-attempt successes allow another retry."""
        clock = _FakeClock()
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(max_delay_secs=0, timing=clock.timing))
        for attempts in [3] * 17 + [2, 1]:
            with self.assertRaises(RetryExhaustedError) as cm:
                client.call_with_retries(_unavailable)
            self.assertEqual(attempts, cm.exception.outcome.attempt.number)
            expected_reason = None if attempts == 3 else "AWS retry quota exhausted"
            self.assertEqual(expected_reason, cm.exception.outcome.giveup_reason)
        self.assertEqual([0] * 35, clock.sleeps)
        for _ in range(4):
            self.assertEqual(1, client.call_with_retries(lambda attempt: attempt.number))
        self.assertEqual(2, client.call_with_retries(_succeed_on_retry))
        self.assertEqual(2, client.call_with_retries(_succeed_on_retry))  # refunded the full cost

    def test_only_the_successful_retry_is_refunded(self) -> None:
        """A nested first-try success earns one token without changing the outer retry's five-token refund."""
        clock = _FakeClock(0.5, 0.5)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=clock.timing))
        balances: list[int] = []

        def send(attempt: Attempt) -> str:
            balances.append(client._quota)
            if attempt.number == 1:
                raise RetryableError(category="TRANSIENT")
            if attempt.number == 2:
                raise RetryableError(category="THROTTLING")
            client.call_with_retries(lambda other: None)
            balances.append(client._quota)
            return "ok"

        self.assertEqual("ok", client.call_with_retries(send))
        self.assertEqual([500, 486, 481, 482], balances)
        self.assertEqual(487, client._quota)

    def test_deadline_precedes_quota(self) -> None:
        """Computing the 25 ms backoff takes 10 ms. Reaching the 35 ms deadline leaves the retry quota untouched."""
        clock = _FakeClock(0.5)

        def delayed_rng() -> random.Random:
            clock.current_time_nanos += 10_000_000
            return clock.timing.rng()

        timing = clock.timing.copy(rng=delayed_rng)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=timing, timeout_secs=0.035))
        with self.assertRaises(RetryExhaustedError) as cm:
            client.call_with_retries(_unavailable)
        self.assertEqual("backoff exceeds deadline", cm.exception.outcome.giveup_reason)
        self.assertEqual([], clock.sleeps)
        self.assertEqual(500, client._quota)

    def test_deadline_includes_time_spent_in_giveup(self) -> None:
        """The proposed 25 ms backoff reaches the 35 ms deadline after giveup takes 10 ms."""
        clock = _FakeClock(0.5)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=clock.timing, timeout_secs=0.035))

        def giveup(outcome: AttemptOutcome) -> None:
            self.assertEqual(25_000_000, outcome.sleep_nanos)
            clock.current_time_nanos += 10_000_000

        with self.assertRaises(RetryExhaustedError) as cm:
            client.call_with_retries(_unavailable, giveup=giveup)
        self.assertEqual("backoff exceeds deadline", cm.exception.outcome.giveup_reason)
        self.assertEqual([], clock.sleeps)
        self.assertEqual(500, client._quota)

    def test_nested_throttle_during_giveup(self) -> None:
        """A nested call can activate pacing during giveup, making the outer retry miss its send deadline."""
        clock = _FakeClock()
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(max_delay_secs=0, timeout_secs=2, timing=clock.timing))

        def giveup(outcome: AttemptOutcome) -> None:
            self.assertFalse(client._lock.locked())
            self.assertFalse(client._limiter._lock.locked())
            with self.assertRaises(ServerThrottledError):
                client.call_with_retries(Mock(side_effect=ServerThrottledError()))

        with self.assertRaises(RetryExhaustedError) as cm:
            client.call_with_retries(_unavailable, giveup=giveup)
        self.assertEqual("AWS send delay exceeds deadline", cm.exception.outcome.giveup_reason)
        self.assertEqual([], clock.sleeps)
        self.assertEqual(500, client._quota)

    def test_deadline_includes_send_token(self) -> None:
        """A send token due exactly at the deadline rules out the retry before it consumes quota."""
        clock = _FakeClock(0.5)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=clock.timing, timeout_secs=2))
        with self.assertRaises(RetryExhaustedError) as cm:
            client.call_with_retries(_throttled)
        self.assertEqual("AWS send delay exceeds deadline", cm.exception.outcome.giveup_reason)
        self.assertEqual(1, cm.exception.outcome.attempt.number)
        self.assertEqual([], clock.sleeps)
        self.assertEqual(500, client._quota)

    def test_early_wakeups_do_not_shift_token_availability(self) -> None:
        """At 0.5 sends/s the first token is due at 2 s, one nanosecond before the deadline, however often we wake."""
        clock = _FakeClock(0.2)

        def wake_early(nanos: int, attempt: Attempt) -> None:
            clock.sleep(min(nanos, 50_000_000), attempt)

        def send(attempt: Attempt) -> int:
            if attempt.number == 1:
                raise RetryableError(category="THROTTLING")
            return attempt.attempt_start_time_nanos

        timing = clock.timing.copy(sleep=wake_early)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=timing, timeout_secs=2.000000001))
        self.assertEqual(2 * _SECOND, client.call_with_retries(send))
        self.assertEqual([50_000_000] * 40, clock.sleeps)

    def test_deadline_rechecked_after_wakeup(self) -> None:
        """Waking up at the deadline raises TimeoutError even when a send token is available."""
        clock = _FakeClock(0.5)

        def oversleep(nanos: int, attempt: Attempt) -> None:
            clock.sleep(nanos, attempt)
            if attempt.number == 2:
                clock.current_time_nanos = attempt.call_start_time_nanos + attempt.policy.timeout_nanos

        timing = clock.timing.copy(sleep=oversleep)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=timing, timeout_secs=3))
        with self.assertRaisesRegex(TimeoutError, "deadline"):
            client.call_with_retries(_throttled)
        self.assertEqual([500_000_000, 100_000_000], clock.sleeps)
        self.assertEqual(495, client._quota)  # Scheduling the retry consumed five tokens. Only success restores them.

    def test_competing_send_pushes_retry_to_deadline(self) -> None:
        """A competing sender takes the token at 2 s. The next token arrives at the deadline, so skip the extra wait."""
        clock = _FakeClock(0.5)

        def wait(nanos: int, attempt: Attempt) -> None:
            clock.sleep(nanos, attempt)
            if clock.current_time_nanos == 2 * _SECOND:
                self.assertFalse(client._limiter._lock.locked())
                client.call_with_retries(lambda other: None)

        timing = clock.timing.copy(sleep=wait)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=timing, timeout_secs=2.625))
        with self.assertRaisesRegex(TimeoutError, "deadline"):
            client.call_with_retries(_throttled)
        self.assertEqual(2 * _SECOND, clock.current_time_nanos)
        self.assertEqual(496, client._quota)  # 500 - 5 for retry approval + 1 for the competing success

    def test_termination_during_send_admission_preserves_token(self) -> None:
        """Cancellation while checking for a send token must leave that token available to the next caller."""
        clock = _FakeClock()
        stop = threading.Event()
        interrupt = False

        def current_time_nanos() -> int:
            if interrupt and client._limiter._lock.locked():
                stop.set()
            return clock.current_time_nanos

        timing = clock.timing.copy(
            monotonic_ns=current_time_nanos,
            is_terminated=lambda attempt: stop.is_set(),
            on_before_attempt=lambda attempt: None,
        )
        client = AwsAdaptiveThrottler(policy=RetryPolicy.no_retries().copy(timing=timing))
        with self.assertRaises(RetryExhaustedError):
            client.call_with_retries(_throttled)
        clock.current_time_nanos += 2 * _SECOND  # One send token is available.
        interrupt = True
        with self.assertRaises(RetryTerminationError):
            client.call_with_retries(lambda attempt: self.fail("sent after shutdown"))
        interrupt = False
        stop.clear()
        client.call_with_retries(lambda attempt: None)
        self.assertEqual([], clock.sleeps)

    def test_termination_while_waiting_does_not_count_as_response(self) -> None:
        """An attempt cancelled while waiting for a send token must not count toward the response rate."""
        clock = _FakeClock()
        timing = clock.timing.copy(
            is_terminated=lambda attempt: clock.current_time_nanos >= _SECOND, on_before_attempt=lambda attempt: None
        )
        client = AwsAdaptiveThrottler(policy=RetryPolicy.no_retries().copy(timing=timing))
        with self.assertRaises(RetryExhaustedError):
            client.call_with_retries(_throttled)
        with self.assertRaises(RetryTerminationError):
            client.call_with_retries(lambda attempt: self.fail())
        self.assertEqual(_SECOND, clock.current_time_nanos)
        self.assertEqual(0, client._limiter._response_rate)

    def test_permanent_response_affects_pacing_but_is_never_retried(self) -> None:
        """PermissionError counts toward the response rate and ends the call without refunding the retry cost."""
        clock = _FakeClock(0.5)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=clock.timing))

        def denied(attempt: Attempt) -> NoReturn:
            if attempt.number == 1:
                raise RetryableError(category="THROTTLING")
            raise PermissionError("access denied")

        with self.assertRaisesRegex(PermissionError, "access denied"):
            client.call_with_retries(denied)
        self.assertEqual(495, client._quota)
        self.assertEqual(2 * _SECOND, clock.current_time_nanos)
        self.assertEqual(625_000_000, client.call_with_retries(lambda attempt: attempt.before_attempt_sleep_nanos()))

    def test_full_jitter_uses_current_error_and_total_retries(self) -> None:
        """Changing the error category selects a new base delay without resetting the backoff exponent."""

        def send(attempt: Attempt) -> int:
            if attempt.number <= 10:
                category = "THROTTLING" if attempt.number in (2, 6) else "TRANSIENT"
                raise RetryableError(category=category)
            return attempt.number

        # Sample each window at its midpoint. Before capping, the sixth window is 32 s and the tenth is 25.6 s.
        for base_policy, sixth_ms, tenth_ms in (
            (_AWS_RETRY_POLICY.copy(max_delay_secs=16), 8000, 8000),
            (_AWS_RETRY_POLICY, 10000, 10000),
            (_AWS_RETRY_POLICY.copy(max_delay_secs=24), 12000, 12000),
            (_AWS_RETRY_POLICY.copy(max_delay_secs=60), 16000, 12800),
        ):
            with self.subTest(max_delay_secs=base_policy.max_delay_secs):
                clock = _FakeClock(*([0.5] * 10))
                policy = base_policy.copy(max_attempts=11, timing=clock.timing, timeout_secs=100)
                self.assertEqual(11, call_with_retries(send, policy, backoff=AwsAdaptiveThrottler._backoff))
                expected_ms = [25, 1000, 100, 200, 400, sixth_ms, 1600, 3200, 6400, tenth_ms]
                self.assertEqual([ms * 1_000_000 for ms in expected_ms], clock.sleeps)

    def test_custom_cap_can_prevent_retry_without_charging_quota(self) -> None:
        """A 16-second backoff on the sixth failure exceeds the deadline. Only the five transient retries cost tokens."""
        clock = _FakeClock(*([0.5] * 6))
        policy = _AWS_RETRY_POLICY.copy(max_attempts=7, timing=clock.timing, timeout_secs=15, max_delay_secs=60)
        client = AwsAdaptiveThrottler(policy=policy)

        def send(attempt: Attempt) -> int:
            if attempt.number <= 5:
                raise RetryableError(category="TRANSIENT")
            if attempt.number == 6:
                raise RetryableError(category="THROTTLING")
            return attempt.number

        with self.assertRaises(RetryExhaustedError) as cm:
            client.call_with_retries(send)
        self.assertEqual(6, cm.exception.outcome.attempt.number)
        self.assertEqual("backoff exceeds deadline", cm.exception.outcome.giveup_reason)
        self.assertEqual(775_000_000, clock.current_time_nanos)
        self.assertEqual(500 - 5 * 14, client._quota)

    def test_immediate_first_retry_still_advances_exponent(self) -> None:
        """After an immediate first retry, the second retry still uses the doubled 100 ms window."""
        clock = _FakeClock(0.0, 0.5)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=clock.timing))

        def send(attempt: Attempt) -> int:
            if attempt.number < 3:
                raise RetryableError()
            return attempt.number

        self.assertEqual(3, client.call_with_retries(send))
        self.assertEqual([0, 50_000_000], clock.sleeps)
        self.assertEqual(486, client._quota)

    def test_transient_base_is_independent_of_throttle_base(self) -> None:
        """Setting the transient base to 25 ms leaves the one-second throttling base unchanged."""
        clock = _FakeClock(0.5, 0.5)
        policy = _AWS_RETRY_POLICY.copy(initial_max_delay_secs=0.025, timing=clock.timing)

        def send(attempt: Attempt) -> NoReturn:
            raise RetryableError(category="THROTTLING" if attempt.number == 1 else "TRANSIENT")

        with self.assertRaises(RetryExhaustedError):
            call_with_retries(send, policy, backoff=AwsAdaptiveThrottler._backoff)
        self.assertEqual([500_000_000, 25_000_000], clock.sleeps)

    def test_retry_after_is_bounded_relative_to_jitter(self) -> None:
        """An x-amz-retry-after hint cannot shorten the sampled delay and can extend it by at most five seconds."""
        clock = _FakeClock(0.5, 0.5, 0.5)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(max_attempts=4, max_delay_secs=0.2, timing=clock.timing))

        def send(attempt: Attempt) -> NoReturn:
            raise RetryableError(attachment=(5, 60, 99999, None)[attempt.number - 1])

        with self.assertRaises(RetryExhaustedError):
            client.call_with_retries(send)
        self.assertEqual([25_000_000, 60_000_000, 5_100_000_000], clock.sleeps)


#############################################################################
@final
class TestAsyncAwsAdaptiveThrottler(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        """Start with a 500 ms backoff and a token due at 2 s. Fail immediately on any blocking sleep."""
        self.clock = _FakeClock(0.5)

        async def sleep_async(nanos: int, attempt: Attempt) -> None:
            self.clock.sleep(nanos, attempt)

        def unexpected_sleep(nanos: int, attempt: Attempt) -> None:
            self.fail("unexpected synchronous sleep")

        self.timing = self.clock.timing.copy(sleep=unexpected_sleep, sleep_async=sleep_async)
        self.policy = _AWS_RETRY_POLICY.copy(max_attempts=2, timeout_secs=2.25, timing=self.timing)

    @staticmethod
    async def _throttle_once(attempt: Attempt) -> Attempt:
        if attempt.number == 1:
            raise RetryableError(category="THROTTLING")
        return attempt

    async def test_backoff_then_send_token(self) -> None:
        """Only the remaining token wait belongs to the second attempt. Success restores its retry charge."""
        client = AwsAdaptiveThrottler(policy=self.policy)
        outcomes: list[AttemptOutcome] = []
        context = object()
        retry = await client.call_with_retries_async(
            self._throttle_once, after_attempt=outcomes.append, call_context=context
        )
        self.assertIs(context, retry.call_context)
        self.assertEqual([1, 2], [outcome.attempt.number for outcome in outcomes])
        self.assertEqual([500_000_000] + [100_000_000] * 15, self.clock.sleeps)
        self.assertEqual([500_000_000, 0], [outcome.sleep_nanos for outcome in outcomes])
        self.assertEqual(1_500_000_000, retry.before_attempt_sleep_nanos())
        self.assertEqual(2 * _SECOND, retry.idle_nanos)
        self.assertEqual(500, client._quota)

        async def send(attempt: Attempt) -> Attempt:
            return attempt

        first = await client.call_with_retries_async(send)
        self.assertEqual(1, first.number)
        self.assertEqual(625_000_000, first.before_attempt_sleep_nanos())

    async def test_waiter_tracks_faster_refill(self) -> None:
        """A request sent before throttling succeeds during the token wait, moving the retry from 2 s to 1.73 s."""
        response_nanos = 1_250_000_000

        async def wait(nanos: int, attempt: Attempt) -> None:
            wakeup = self.clock.current_time_nanos + nanos
            if self.clock.current_time_nanos < response_nanos <= wakeup:
                self.assertFalse(client._limiter._lock.locked())
                self.clock.current_time_nanos = response_nanos
                client._limiter.record(throttled=False)
            self.clock.current_time_nanos = wakeup

        client = AwsAdaptiveThrottler(policy=self.policy.copy(timing=self.timing.copy(sleep_async=wait)))
        retry = await client.call_with_retries_async(self._throttle_once)
        # At 1.25 s the bucket holds 0.625 tokens. The remaining 0.375 take 480 ms at 0.4 * 1.25**3 tokens/s.
        self.assertEqual(1_730_000_000, retry.attempt_start_time_nanos)

    async def test_immediate_retry_still_waits_for_a_token(self) -> None:
        """Even with zero backoff, a retry requires both quota and a send token."""
        client = AwsAdaptiveThrottler(policy=self.policy.copy(max_delay_secs=0))

        async def send(attempt: Attempt) -> int:
            if attempt.number == 1:
                raise RetryableError(category="THROTTLING")
            return client._quota

        self.assertEqual(495, await client.call_with_retries_async(send))
        self.assertEqual([0] + [100_000_000] * 20, self.clock.sleeps)

    async def test_early_wakeups_preserve_token_time(self) -> None:
        """An early backoff wakeup changes measured admission time. Repeated wakes must leave the token due at 2 s."""

        async def wake_early(nanos: int, attempt: Attempt) -> None:
            self.clock.sleep(min(nanos, 50_000_000), attempt)

        timing = self.timing.copy(sleep_async=wake_early)
        client = AwsAdaptiveThrottler(policy=self.policy.copy(timing=timing, timeout_secs=2.000000001))
        retry = await client.call_with_retries_async(self._throttle_once)
        self.assertEqual([50_000_000] * 40, self.clock.sleeps)
        self.assertEqual(2 * _SECOND, retry.attempt_start_time_nanos)
        self.assertEqual(1_950_000_000, retry.before_attempt_sleep_nanos())
        self.assertEqual(2_450_000_000, retry.idle_nanos)  # requested backoff plus actual admission time

    async def test_competing_sync_send_pushes_retry_to_deadline(self) -> None:
        """A synchronous caller can take the token while the async retry sleeps. The next token is due too late."""

        async def wait(nanos: int, attempt: Attempt) -> None:
            self.assertFalse(client._limiter._lock.locked())
            self.clock.sleep(nanos, attempt)
            if self.clock.current_time_nanos == 2 * _SECOND:
                client.call_with_retries(lambda other: None)

        timing = self.timing.copy(sleep_async=wait)
        client = AwsAdaptiveThrottler(policy=self.policy.copy(timing=timing, timeout_secs=2.625))
        with self.assertRaisesRegex(TimeoutError, "deadline"):
            await client.call_with_retries_async(self._throttle_once)
        self.assertEqual(2 * _SECOND, self.clock.current_time_nanos)
        self.assertEqual(496, client._quota)  # 500 - 5 for retry approval + 1 for the competing success

    async def test_cancellation_during_token_wait(self) -> None:
        """Cancelling a suspended waiter leaves its token available and its approved retry charged."""

        async def wait(nanos: int, attempt: Attempt) -> None:
            if attempt.number == 1:
                self.clock.sleep(nanos, attempt)
                return
            self.assertEqual(100_000_000, nanos)
            task = asyncio.current_task()
            assert task is not None
            asyncio.get_running_loop().call_soon(task.cancel)
            await asyncio.sleep(0)

        client = AwsAdaptiveThrottler(policy=self.policy.copy(timing=self.timing.copy(sleep_async=wait)))
        outcomes: list[AttemptOutcome] = []
        task = asyncio.create_task(client.call_with_retries_async(self._throttle_once, after_attempt=outcomes.append))
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual([1], [outcome.attempt.number for outcome in outcomes])
        self.assertEqual(0, client._limiter._response_rate)  # no response at the half-second sample boundary
        self.assertEqual(495, client._quota)
        self.clock.current_time_nanos = 2 * _SECOND
        client.call_with_retries(lambda attempt: None)  # synchronous sleep would fail

    async def test_shutdown_at_deadline_preserves_token(self) -> None:
        """Shutdown wins over timeout on wakeup, even with a custom policy hook. The unsent attempt exhausts."""
        stop = asyncio.Event()

        async def wait(nanos: int, attempt: Attempt) -> None:
            self.clock.sleep(nanos, attempt)
            if attempt.number == 2:
                self.clock.current_time_nanos = self.policy.timeout_nanos
                stop.set()

        timing = self.timing.copy(sleep_async=wait, is_terminated=lambda _: stop.is_set(), on_before_attempt=lambda _: None)
        client = AwsAdaptiveThrottler(policy=self.policy.copy(timing=timing))
        outcomes: list[AttemptOutcome] = []
        with self.assertRaises(RetryTerminationError):
            await client.call_with_retries_async(self._throttle_once, after_attempt=outcomes.append)
        self.assertEqual([1, 2], [outcome.attempt.number for outcome in outcomes])
        self.assertTrue(outcomes[-1].is_exhausted)
        self.assertTrue(outcomes[-1].is_terminated)
        self.assertEqual(0, client._limiter._response_rate)
        self.assertEqual(495, client._quota)
        stop.clear()
        client.call_with_retries(lambda attempt: None)

    async def test_giveup_time_precedes_quota_charge(self) -> None:
        """Await the caller's giveup before checking the deadline. The backoff then exactly consumes the budget."""

        async def giveup(outcome: AttemptOutcome) -> None:
            self.clock.current_time_nanos += 1_750_000_000

        async def fallback(outcome: AttemptOutcome) -> Attempt:
            self.assertEqual("backoff exceeds deadline", outcome.giveup_reason)
            return outcome.attempt

        client = AwsAdaptiveThrottler(policy=self.policy)
        result = await client.call_with_retries_async(self._throttle_once, giveup=giveup, on_exhaustion=fallback)
        self.assertEqual(1, result.number)
        self.assertEqual([], self.clock.sleeps)
        self.assertEqual(500, client._quota)

    async def test_after_attempt_time_follows_quota_charge(self) -> None:
        """Spending 1.75 s after approval makes admission time out without refunding the retry charge."""

        async def after_attempt(outcome: AttemptOutcome) -> None:
            if outcome.attempt.number == 1:
                self.clock.current_time_nanos += 1_750_000_000

        client = AwsAdaptiveThrottler(policy=self.policy)
        with self.assertRaisesRegex(TimeoutError, "deadline"):
            await client.call_with_retries_async(self._throttle_once, after_attempt=after_attempt)
        self.assertEqual([500_000_000], self.clock.sleeps)
        self.assertEqual(495, client._quota)


#############################################################################
@final
class _FakeClock:
    """Drive unit tests with exact nanosecond times and scripted random draws, without wall-clock sleeps."""

    def __init__(self, *draws: float) -> None:
        self.current_time_nanos: int = 0
        self.sleeps: Final[list[int]] = []
        rng = Mock(spec=random.Random)
        rng.random.side_effect = draws
        self.timing: Final[RetryTiming] = RetryTiming(
            monotonic_ns=lambda: self.current_time_nanos, sleep=self.sleep, rng=lambda: rng
        )

    def sleep(self, nanos: int, attempt: Attempt) -> None:
        """Advance the clock and preserve each requested delay for assertions about ordering."""
        self.sleeps.append(nanos)
        self.current_time_nanos += nanos


def _unavailable(attempt: Attempt) -> NoReturn:
    raise RetryableError("unavailable")


def _throttled(attempt: Attempt) -> NoReturn:
    raise RetryableError(category="THROTTLING")


def _succeed_on_retry(attempt: Attempt) -> int:
    if attempt.number == 1:
        raise RetryableError("unavailable")
    return attempt.number
