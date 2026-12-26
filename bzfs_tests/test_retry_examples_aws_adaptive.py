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
"""Synchronous retries with AWS adaptive retry mode.

Use one AwsAdaptiveThrottler per independently throttled resource (e.g., a DynamoDB table) to pace all sends.

Each attempt carries call_context by reference. A custom after_attempt receives outcomes even for attempts rejected before
fn runs. When a RetryableError ends the call, on_exhaustion can raise (the default) or return a fallback.
"""

from __future__ import (
    annotations,
)
import logging
import math
import random
import threading
import unittest
from collections.abc import (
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
    call_with_retries,
    on_exhaustion_raise,
)

_T = TypeVar("_T")
_SECOND: Final = 1_000_000_000  # nanoseconds
# Check for shutdown even when the caller replaces the policy's on_before_attempt hook.
_check_termination: Final = RetryTiming().on_before_attempt


#############################################################################
def suite() -> unittest.TestSuite:
    """Collect all AWS adaptive retry mode tests for the project test runner."""
    return unittest.TestLoader().loadTestsFromTestCase(TestAwsAdaptiveThrottler)


#############################################################################
@final
class ServerThrottledError(Exception):
    """The server throttled the request and a retry is unsafe or forbidden."""


@final
class _AwsCubicRateLimiter:
    """Measure the response rate before throttling starts so the first limit reflects actual traffic.

    After the first throttled response, CUBIC adjusts the token refill rate as requests finish.
    Rate measurements, refills and deadlines all use the retry policy's monotonic clock.

    See https://github.com/boto/botocore/blob/1.44.0/botocore/retries/adaptive.py
    """

    _BETA: Final[float] = 0.7
    _SCALE: Final[float] = 0.4

    def __init__(self, timing: RetryTiming) -> None:
        self._timing: Final[RetryTiming] = timing
        self._monotonic_ns: Final[Callable[[], int]] = timing.monotonic_ns
        self._lock: Final[threading.Lock] = threading.Lock()
        self._enabled: bool = False
        self._tokens: float = 0
        self._fill_rate: float = 1
        now: int = self._monotonic_ns()
        self._last_refill: int = now
        self._last_sample: int = now - now % _SECOND  # Anchor the first sample at the start of this second.
        self._responses: int = 0
        self._measured_rate: float = 0
        self._last_throttle: int = now
        self._peak_rate: float = 0
        self._k_secs: float = 0

    def _refill(self, now: int) -> None:
        elapsed: float = (now - self._last_refill) / _SECOND
        self._tokens = min(max(1.0, self._fill_rate), self._tokens + elapsed * self._fill_rate)
        self._last_refill = now

    def _delay_nanos(self, now: int) -> int:
        if not self._enabled or self._tokens >= 1:
            return 0
        # Keep the due time fixed across early wakeups. Repeated fractional refills would accumulate rounding error.
        ready_at: int = self._last_refill + math.ceil((1 - self._tokens) * _SECOND / self._fill_rate)
        return max(0, ready_at - now)

    def giveup(self, outcome: AttemptOutcome) -> object | None:
        """Return None if the retry can start before its deadline, otherwise the reason to stop.

        The wait for a send token overlaps the backoff. Only the longer wait needs to fit.
        """
        attempt: Attempt = outcome.attempt
        with self._lock:
            # Computing the backoff may itself have consumed part of the remaining time.
            now: int = self._monotonic_ns()
            remaining_nanos: int = attempt.call_start_time_nanos + attempt.policy.timeout_nanos - now
            if outcome.sleep_nanos >= remaining_nanos:
                return "backoff exceeds deadline"
            if self._delay_nanos(now) >= remaining_nanos:
                return "AWS send delay exceeds deadline"
        return None

    def before_attempt(self, attempt: Attempt) -> int:
        """Wait for a send token if rate limiting is active. Raise TimeoutError if a retry cannot start before
        its deadline, even when rate limiting is inactive. The deadline never blocks the first attempt.

        Return zero because the wait is complete. The retry loop includes the wait in attempt.idle_nanos.
        """
        while True:
            _check_termination(attempt)
            with self._lock:
                now: int = self._monotonic_ns()
                delay: int = self._delay_nanos(now)
                _check_termination(attempt)
                if attempt.number > 1 and now + delay >= attempt.call_start_time_nanos + attempt.policy.timeout_nanos:
                    raise TimeoutError("AWS retry missed its send deadline")
                if delay == 0:
                    if self._enabled:
                        # A later failure in timing.on_before_attempt does not restore this send token.
                        self._refill(now)
                        self._tokens = max(0.0, self._tokens - 1)  # roundoff cannot create debt
                    return 0
            # Sleep outside the lock. Another caller may take the token or change the rate, so recheck on wakeup.
            self._timing.sleep(delay, attempt)

    def record(self, *, throttled: bool) -> None:
        """Update the send rate for one completed request. A throttled response activates rate limiting even
        when the request cannot be retried."""
        with self._lock:
            # Concurrent fn exits can arrive out of order. Sample under the lock so refill time never goes backwards.
            now: int = self._monotonic_ns()
            # Credit the elapsed time at the rate that applied during that interval.
            self._refill(now)

            # Include the response that crosses a half-second boundary in the completed sample.
            self._responses += 1
            sample: int = now - now % (_SECOND // 2)
            if sample > self._last_sample:
                rate: float = self._responses * _SECOND / (sample - self._last_sample)
                self._measured_rate = 0.8 * rate + 0.2 * self._measured_rate
                self._responses = 0
                self._last_sample = sample

            # The CUBIC curve starts at 70% of the peak and reaches the peak again after _k_secs.
            if throttled:
                self._peak_rate = min(self._measured_rate, self._fill_rate) if self._enabled else self._measured_rate
                self._k_secs = (self._peak_rate * (1 - self._BETA) / self._SCALE) ** (1 / 3)
                self._last_throttle = now
                self._enabled = True
                candidate: float = self._BETA * self._peak_rate
            else:
                elapsed_secs: float = (now - self._last_throttle) / _SECOND
                candidate = self._SCALE * (elapsed_secs - self._k_secs) ** 3 + self._peak_rate
            # Limit recovery to twice the measured rate, with a floor of one request every two seconds.
            self._fill_rate = max(0.5, min(candidate, 2 * self._measured_rate))
            # Keep at most one second of traffic, with room for at least one request.
            self._tokens = min(self._tokens, max(1.0, self._fill_rate))


_AWS_RETRY_POLICY: Final[RetryPolicy] = RetryPolicy(max_attempts=3, initial_max_delay_secs=0.05, max_delay_secs=20)


@final
class AwsAdaptiveThrottler:
    """Share a send rate and retry quota across requests to one AWS resource.

    After the service throttles a request, every send requires a token. Send tokens replenish over time.
    Only successful requests replenish the retry quota.

    The first attempt of each call can wait indefinitely for a token. That wait counts toward the retry
    deadline set by RetryPolicy.timeout_secs. Use RetryTiming.make_from(event) to interrupt waits.
    The default policy allows up to three attempts per call.

    See https://docs.aws.amazon.com/sdkref/latest/guide/feature-retry-behavior.html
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

        The base is one second for throttling and policy.initial_max_delay_nanos otherwise (50 ms by default).
        Sample from zero up to min(policy.max_delay_nanos, base * 2**(attempt.number - 1)). An integer
        attachment supplies x-amz-retry-after in milliseconds. It can extend the sampled delay by at most
        five seconds, even beyond the policy cap (20 seconds by default).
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

    def call_with_retries(
        self,
        fn: Callable[[Attempt], _T],
        *,
        after_attempt: Callable[[AttemptOutcome], None] = after_attempt_log_failure,
        on_exhaustion: Callable[[AttemptOutcome], _T] = on_exhaustion_raise,
        log: logging.Logger | None = None,
        call_context: object = None,
    ) -> _T:
        """Return the response from fn(attempt), which sends one request per invocation.

        For transient failures, fn should raise RetryableError only if the request is safe to repeat.
        If the service throttles a request, raise RetryableError(category="THROTTLING") when a retry is
        safe or ServerThrottledError when it is unsafe.

        If the quota or deadline prevents scheduling a retry, on_exhaustion runs. If a scheduled retry can
        no longer start before the deadline, the rate limiter raises TimeoutError without calling on_exhaustion.
        """
        last_send_number: int = 0
        refund: int = 1  # A successful first send earns one token. A successful retry restores its cost.

        def _record_response(outcome: AttemptOutcome) -> None:
            nonlocal last_send_number
            last_send_number = outcome.attempt.number
            # Even permanent failures count toward the measured response rate.
            self._limiter.record(throttled=not outcome.is_success and self._is_throttle(outcome.result))
            if outcome.is_success:
                with self._lock:
                    self._quota = min(self._CAPACITY, self._quota + refund)

        def _acquire_retry_quota(outcome: AttemptOutcome) -> object | None:
            # Spend quota only if both backoff and rate limiting leave time for another send.
            limiter_giveup: object | None = self._limiter.giveup(outcome)
            if limiter_giveup is not None:
                return limiter_giveup
            if outcome.attempt.number != last_send_number:
                return None  # fn did not run on this attempt. Preserve the quota and any pending refund.
            cost = 5 if self._is_throttle(outcome.result) else 14
            with self._lock:
                if self._quota < cost:
                    return "AWS retry quota exhausted"
                self._quota -= cost
            nonlocal refund
            refund = cost
            return None

        return call_with_retries(
            fn,
            self._policy,
            before_attempt=self._limiter.before_attempt,
            on_fn_exit=FnExitObserver(callback=_record_response),
            backoff=self._backoff,
            giveup=_acquire_retry_quota,
            after_attempt=after_attempt,
            on_exhaustion=on_exhaustion,
            log=log,
            call_context=call_context,
        )


#############################################################################
@final
class _FakeClock:
    """Drive unit tests with exact nanosecond times and scripted random draws, without wall-clock sleeps."""

    def __init__(self, *draws: float) -> None:
        self.now: int = 0
        self.sleeps: Final[list[int]] = []
        rng = Mock(spec=random.Random)
        rng.random.side_effect = draws
        self.timing: Final[RetryTiming] = RetryTiming(monotonic_ns=lambda: self.now, sleep=self.sleep, rng=lambda: rng)

    def sleep(self, nanos: int, attempt: Attempt) -> None:
        """Advance the clock and preserve each requested delay for assertions about ordering."""
        self.sleeps.append(nanos)
        self.now += nanos


#############################################################################
def _unavailable(attempt: Attempt) -> NoReturn:
    raise RetryableError("unavailable")


def _throttled(attempt: Attempt) -> NoReturn:
    raise RetryableError(category="THROTTLING")


def _succeed_on_retry(attempt: Attempt) -> int:
    if attempt.number == 1:
        raise RetryableError("unavailable")
    return attempt.number


@final
class TestAwsAdaptiveThrottler(unittest.TestCase):
    def test_after_attempt(self) -> None:
        """A successful send reports its result to the caller's callback exactly once."""
        outcomes: list[AttemptOutcome] = []
        AwsAdaptiveThrottler().call_with_retries(lambda _: "ok", after_attempt=outcomes.append)
        self.assertEqual(["ok"], [outcome.result for outcome in outcomes])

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
        clock.now = 750_000_000  # botocore starts the first sample at the preceding whole second.
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=clock.timing, reraise=False))
        error = ServerThrottledError("too many requests")

        def write(attempt: Attempt) -> NoReturn:
            raise error

        with self.assertRaises(ServerThrottledError) as cm:
            client.call_with_retries(write)
        self.assertIs(error, cm.exception)
        self.assertEqual([], clock.sleeps)
        self.assertEqual(500, client._quota)
        # The response at 750 ms closes a 500 ms sample, giving 0.8 * (1 / 0.5) * 0.7 = 1.12 sends/s.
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
        self.assertEqual(1_500_000_000, retry.before_attempt_sleep_nanos())
        self.assertEqual(2_000_000_000, retry.idle_nanos)
        # Two responses in two seconds yield a smoothed rate of 0.8/s, capping recovery at 1.6/s.
        first = client.call_with_retries(lambda attempt: attempt)
        self.assertEqual(1, first.number)
        self.assertEqual(625_000_000, first.before_attempt_sleep_nanos())
        self.assertEqual([500_000_000, 1_500_000_000, 625_000_000], clock.sleeps)

    def test_terminal_throttle_and_competing_waiters(self) -> None:
        """Even with retries disabled, the next caller must wait again if another request takes the first token."""
        clock = _FakeClock()

        def wait(nanos: int, attempt: Attempt) -> None:
            self.assertFalse(client._limiter._lock.locked())  # prevent a deadlock on re-entry
            clock.sleeps.append(nanos)
            clock.now += 500_000_000 if len(clock.sleeps) == 1 else nanos
            if len(clock.sleeps) == 2:
                self.assertEqual(2 * _SECOND, client.call_with_retries(lambda other: other.attempt_start_time_nanos))

        policy = _AWS_RETRY_POLICY.copy(max_attempts=1, timing=clock.timing.copy(sleep=wait))
        client = AwsAdaptiveThrottler(policy=policy)
        with self.assertRaises(RetryExhaustedError):
            client.call_with_retries(_throttled)
        self.assertEqual(500, client._quota)
        self.assertEqual(2_625_000_000, client.call_with_retries(lambda attempt: attempt.attempt_start_time_nanos))
        self.assertEqual([2_000_000_000, 1_500_000_000, 625_000_000], clock.sleeps)
        self.assertEqual(500, client._quota)

    def test_sdk_rate_measurement_and_cubic_recovery(self) -> None:
        """Replay the AWS Go SDK's independent 200 ms response trace with throttles at 2.0 and 3.2 seconds.

        https://github.com/aws/aws-sdk-go-v2/blob/v1.41.0/aws/retry/adaptive_ratelimit_test.go#L116-L210
        """
        clock = _FakeClock()
        limiter = _AwsCubicRateLimiter(clock.timing)
        checkpoints = {
            3: (4.8, 0.5),
            9: (5.632, 2.3328),
            10: (4.3264, 3.02848),
            11: (4.3264, 3.48663917347),
            15: (4.333056, 4.28203655835),
            16: (4.333056, 2.99742559084),
            17: (4.333056, 3.45222639439),
        }
        for i in range(1, 18):
            clock.now += 200_000_000
            limiter.record(throttled=i in (10, 16))
            if i in checkpoints:
                measured, fill = checkpoints[i]
                self.assertAlmostEqual(measured, limiter._measured_rate)
                self.assertAlmostEqual(fill, limiter._fill_rate)

    def test_refill_at_old_rate_and_clamp_on_shrink(self) -> None:
        """The bucket refills at the old rate, then discards any tokens above its new capacity."""
        clock = _FakeClock()
        clock.now = 250_000_000  # rate samples align to clock boundaries, token accrual starts at construction
        limiter = _AwsCubicRateLimiter(clock.timing)
        for _ in range(9):
            limiter.record(throttled=False)
        clock.now = 2_000_000_000
        limiter.record(throttled=True)
        self.assertAlmostEqual(2.8, limiter._fill_rate)
        self.assertAlmostEqual(0.875, limiter._tokens)  # 1.75 seconds at 0.5/s
        clock.now += 1_000_000_000
        limiter.record(throttled=True)
        self.assertAlmostEqual(1.12, limiter._fill_rate)
        self.assertAlmostEqual(1.12, limiter._tokens)

    def test_failed_admission_does_not_spend_retry_quota(self) -> None:
        """A RetryableError from timing.on_before_attempt counts toward max_attempts without consuming retry quota."""
        timing = _FakeClock().timing.copy(on_before_attempt=_unavailable)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(max_delay_secs=0, timing=timing))
        with self.assertRaises(RetryExhaustedError) as cm:
            client.call_with_retries(lambda attempt: self.fail("sent despite failed admission"))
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
            clock.now += 10_000_000
            return clock.timing.rng()

        timing = clock.timing.copy(rng=delayed_rng)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=timing, timeout_secs=0.035))
        with self.assertRaises(RetryExhaustedError) as cm:
            client.call_with_retries(_unavailable)
        self.assertEqual("backoff exceeds deadline", cm.exception.outcome.giveup_reason)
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
            clock.sleep(min(nanos, 200_000_000), attempt)

        def send(attempt: Attempt) -> int:
            if attempt.number == 1:
                raise RetryableError(category="THROTTLING")
            return attempt.attempt_start_time_nanos

        timing = clock.timing.copy(sleep=wake_early)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=timing, timeout_secs=2.000000001))
        self.assertEqual(2 * _SECOND, client.call_with_retries(send))
        self.assertEqual([200_000_000] * 10, clock.sleeps)

    def test_deadline_rechecked_after_wakeup(self) -> None:
        """Waking up at the deadline raises TimeoutError even when a send token is available."""
        clock = _FakeClock(0.5)

        def oversleep(nanos: int, attempt: Attempt) -> None:
            clock.sleep(nanos, attempt)
            if len(clock.sleeps) == 2:
                clock.now += _SECOND

        timing = clock.timing.copy(sleep=oversleep)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=timing, timeout_secs=3))
        with self.assertRaisesRegex(TimeoutError, "deadline"):
            client.call_with_retries(_throttled)
        self.assertEqual([500_000_000, 1_500_000_000], clock.sleeps)
        self.assertEqual(495, client._quota)  # Scheduling the retry consumed five tokens. Only success restores them.

    def test_competing_send_pushes_retry_to_deadline(self) -> None:
        """A competing sender takes the token at 2 s. The next token arrives at the deadline, so skip the extra wait."""
        clock = _FakeClock(0.5)

        def wait(nanos: int, attempt: Attempt) -> None:
            clock.sleep(nanos, attempt)
            if clock.now == 2 * _SECOND:
                self.assertFalse(client._limiter._lock.locked())
                client.call_with_retries(lambda other: None)

        timing = clock.timing.copy(sleep=wait)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=timing, timeout_secs=2.625))
        with self.assertRaisesRegex(TimeoutError, "deadline"):
            client.call_with_retries(_throttled)
        self.assertEqual([500_000_000, 1_500_000_000], clock.sleeps)
        self.assertEqual(496, client._quota)  # 500 - 5 for retry approval + 1 for the competing success

    def test_termination_during_send_admission_preserves_token(self) -> None:
        """Cancellation while checking for a send token must leave that token available to the next caller."""
        clock = _FakeClock()
        stop = threading.Event()
        interrupt = False

        def now() -> int:
            if interrupt and client._limiter._lock.locked():
                stop.set()
            return clock.now

        timing = clock.timing.copy(
            monotonic_ns=now, is_terminated=lambda attempt: stop.is_set(), on_before_attempt=lambda attempt: None
        )
        client = AwsAdaptiveThrottler(policy=RetryPolicy.no_retries().copy(timing=timing))
        with self.assertRaises(RetryExhaustedError):
            client.call_with_retries(_throttled)
        clock.now += 2 * _SECOND  # One send token is available.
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
        timing = clock.timing.copy(is_terminated=lambda attempt: bool(clock.sleeps), on_before_attempt=lambda attempt: None)
        client = AwsAdaptiveThrottler(policy=RetryPolicy.no_retries().copy(timing=timing))
        with self.assertRaises(RetryExhaustedError):
            client.call_with_retries(_throttled)
        with self.assertRaises(RetryTerminationError):
            client.call_with_retries(lambda attempt: self.fail())
        self.assertEqual([2 * _SECOND], clock.sleeps)
        self.assertEqual(0, client._limiter._measured_rate)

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
        client.call_with_retries(lambda attempt: None)
        self.assertEqual([500_000_000, 1_500_000_000, 625_000_000], clock.sleeps)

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
        self.assertEqual(775_000_000, clock.now)
        self.assertEqual(500 - 5 * 14, client._quota)

    def test_immediate_first_retry_still_advances_exponent(self) -> None:
        """After an immediate first retry, the second retry still uses the doubled 100 ms window."""
        clock = _FakeClock(0.5)
        client = AwsAdaptiveThrottler(policy=_AWS_RETRY_POLICY.copy(timing=clock.timing))

        def send(attempt: Attempt) -> int:
            if attempt.number < 3:
                raise RetryableError(retry_immediately_once=attempt.number == 1)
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
