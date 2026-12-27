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
"""GoogleSreAdaptiveThrottler.call_with_retries[_async]() implements retries with Google SRE Client-Side Adaptive Throttling.

Reuse one GoogleSreAdaptiveThrottler per backend service to reject requests during overload.

Each attempt carries call_context by reference. A custom after_attempt receives outcomes even for attempts rejected before fn
runs. When a RetryableError ends the call, on_exhaustion can raise (the default) or return a fallback.

See https://sre.google/sre-book/handling-overload/ and the response accounting in
https://github.com/grpc/grpc-go/blob/master/balancer/rls/internal/adaptive/adaptive.go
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
from collections import (
    deque,
)
from collections.abc import (
    Awaitable,
    Callable,
)
from dataclasses import (
    dataclass,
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
    FnExitObserver,
    RetryableError,
    RetryExhaustedError,
    RetryPolicy,
    RetryTerminationError,
    RetryTiming,
    after_attempt_log_failure,
    call_with_retries,
    call_with_retries_async,
    giveup_if_backoff_exceeds_deadline,
    no_giveup,
    on_exhaustion_raise,
)

_T = TypeVar("_T")
_SECOND: Final = 1_000_000_000  # nanoseconds
# Check for shutdown even when the caller replaces the policy's on_before_attempt hook.
_check_termination: Final = RetryTiming().on_before_attempt


#############################################################################
@final
class ClientThrottledError(Exception):
    """The client rejected this attempt before sending a request to the backend."""


@final
class ServerThrottledError(Exception):
    """The server throttled the request and a retry is unsafe or forbidden."""


@final
@dataclass
class _Traffic:
    """Group requests that started in the same second so their counts expire together."""

    second: int
    num_requests: int = 0
    num_accepts: int = 0


@final
class GoogleSreAdaptiveThrottler:
    """Reduce traffic to a backend when its acceptance rate falls.

    The client tracks two minutes of requests by start time, including those it rejects. Only a normal return from fn counts
    as success. With k=2 (the default), the client can reject requests when fewer than half succeeded. Lowering k (minimum 1)
    makes rejection more likely. All calls must share a monotonic clock.
    """

    def __init__(self, *, k: float = 2) -> None:
        if not math.isfinite(k) or k < 1:
            raise ValueError("k must be finite and at least 1")
        self._k: Final[float] = k
        self._history: Final[deque[_Traffic]] = deque()
        self._lock: Final[threading.Lock] = threading.Lock()
        self._num_requests: int = 0
        self._num_accepts: int = 0

    def _admit(self, attempt: Attempt) -> _Traffic:
        _check_termination(attempt)
        timing: RetryTiming = attempt.policy.timing
        draw: float = timing.rng().random()
        history: deque[_Traffic] = self._history
        with self._lock:
            second = timing.monotonic_ns() // _SECOND
            num_requests: int = self._num_requests
            num_accepts: int = self._num_accepts
            while len(history) > 0 and history[0].second <= second - 120:
                expired = history.popleft()
                num_requests -= expired.num_requests
                num_accepts -= expired.num_accepts
            self._num_requests = num_requests
            self._num_accepts = num_accepts
            if len(history) == 0 or history[-1].second != second:
                history.append(_Traffic(second=second))

            _check_termination(attempt)  # avoid counting a shutdown during the draw or lock wait as a rejection

            # With n failures and no successes in the window, the next request still has a 1/(n + 1) chance of being sent.
            p: float = (num_requests - num_accepts * self._k) / (1 + num_requests)
            bucket: _Traffic = history[-1]
            if draw < max(0, p):
                self._record(bucket, accepted=False)
                raise ClientThrottledError("client-side adaptive throttling")
            return bucket

    def _record(self, bucket: _Traffic, *, accepted: bool) -> None:
        """Update the counts for the request's start time and the whole window while the caller holds the lock."""
        if bucket.second < self._history[0].second:
            return  # the request aged out while in flight
        self._num_requests += 1
        bucket.num_requests += 1
        if accepted:
            self._num_accepts += 1
            bucket.num_accepts += 1

    @final
    class _GoogleSreCall:
        """Call state."""

        def __init__(self, client: GoogleSreAdaptiveThrottler) -> None:
            self._client: Final[GoogleSreAdaptiveThrottler] = client
            # Count each response in the second the request started. In-flight requests must not look like failures.
            self._bucket: _Traffic  # Set by before_attempt before fn can run

        def before_attempt(self, attempt: Attempt) -> int:
            self._bucket = self._client._admit(attempt)
            return 0

        def record_response(self, outcome: AttemptOutcome) -> None:
            with self._client._lock:
                self._client._record(self._bucket, accepted=outcome.is_success)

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
        """Return the response from fn(attempt). The throttler can reject the initial request or any retry by raising
        ClientThrottledError before fn runs.

        If the backend throttles a request, fn should raise RetryableError only if the request is safe to repeat and the
        backend permits retries. Otherwise raise ServerThrottledError. Both count as refusals. Only RetryableError can
        trigger a retry or on_exhaustion. Other exceptions from fn propagate without changing the counts. Any non-None reason
        from the user-supplied giveup function stops retries before the next admission check.
        """
        call = self._GoogleSreCall(self)
        # _admit already counts attempts it rejects. FnExitObserver sees only attempts that reached fn
        return call_with_retries(
            fn,
            policy,
            before_attempt=call.before_attempt,
            on_fn_exit=FnExitObserver(callback=call.record_response, exceptions=(ServerThrottledError,)),
            giveup=giveup,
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
        call = self._GoogleSreCall(self)
        return await call_with_retries_async(
            fn,
            policy,
            before_attempt=call.before_attempt,
            on_fn_exit=FnExitObserver(callback=call.record_response, exceptions=(ServerThrottledError,)),
            giveup=giveup,
            after_attempt=after_attempt,
            on_exhaustion=on_exhaustion,
            log=log,
            call_context=call_context,
        )


#############################################################################
def suite() -> unittest.TestSuite:
    """Collect all Google SRE adaptive throttling tests for the project test runner."""
    test_cases = [
        TestGoogleSreThrottler,
        TestAsyncGoogleSreThrottler,
    ]
    return unittest.TestSuite(unittest.TestLoader().loadTestsFromTestCase(test_case) for test_case in test_cases)


@final
class TestGoogleSreThrottler(unittest.TestCase):
    def test_after_attempt(self) -> None:
        """A successful send reports its result to the caller's callback exactly once."""
        outcomes: list[AttemptOutcome] = []
        server = GoogleSreAdaptiveThrottler()
        server.call_with_retries(lambda _: "ok", RetryPolicy.no_retries(), after_attempt=outcomes.append)
        self.assertEqual(["ok"], [outcome.result for outcome in outcomes])

    def test_giveup_skips_retry_admission(self) -> None:
        """A backoff reaching the deadline stops the call after one backend refusal and one admission draw."""
        server = GoogleSreAdaptiveThrottler()
        clock = _FakeClock(0)
        policy = RetryPolicy(max_attempts=2, min_delay_secs=1, max_delay_secs=1, timeout_secs=1, timing=clock.timing)
        outcomes: list[AttemptOutcome] = []
        with self.assertRaises(RetryExhaustedError) as cm:
            server.call_with_retries(
                _unavailable, policy, giveup=giveup_if_backoff_exceeds_deadline, after_attempt=outcomes.append
            )
        self.assertEqual([cm.exception.outcome], outcomes)
        self.assertEqual("backoff exceeds deadline", outcomes[0].giveup_reason)
        self.assertEqual(0, outcomes[0].sleep_nanos)
        self.assertEqual([], clock.sleeps)
        self.assertEqual((1, 0), (server._num_requests, server._num_accepts))

    def test_fallback_does_not_count_as_backend_acceptance(self) -> None:
        """The caller gets cached data, but the throttler and after_attempt both see the failed send."""
        server = GoogleSreAdaptiveThrottler()
        context = object()
        outcomes: list[AttemptOutcome] = []

        def send(attempt: Attempt) -> str:
            self.assertIs(context, attempt.call_context)
            raise RetryableError("unavailable")

        def fallback(outcome: AttemptOutcome) -> str:
            self.assertEqual([outcome], outcomes)
            self.assertIs(context, outcome.attempt.call_context)
            return "cached"

        result = server.call_with_retries(
            send, RetryPolicy.no_retries(), after_attempt=outcomes.append, on_exhaustion=fallback, call_context=context
        )
        self.assertEqual("cached", result)
        self.assertEqual((1, 0), (server._num_requests, server._num_accepts))

    def test_after_attempt_reports_rejected_retry(self) -> None:
        """When the client rejects a retry, after_attempt receives the final outcome and on_exhaustion never runs."""
        server = GoogleSreAdaptiveThrottler()
        clock = _FakeClock(0, 0.49)  # One failed send gives the next attempt a 1/2 chance of rejection.
        policy = RetryPolicy(max_attempts=2, max_delay_secs=0, timing=clock.timing)
        proposals: list[AttemptOutcome] = []
        outcomes: list[AttemptOutcome] = []
        context = object()
        with self.assertRaises(ClientThrottledError) as cm:
            server.call_with_retries(
                _succeed_on_retry,
                policy,
                giveup=proposals.append,
                after_attempt=outcomes.append,
                on_exhaustion=lambda _: self.fail("ClientThrottledError must bypass on_exhaustion"),
                call_context=context,
            )
        self.assertEqual([1], [outcome.attempt.number for outcome in proposals])
        self.assertEqual([False, True], [outcome.is_final for outcome in outcomes])
        self.assertIs(cm.exception, outcomes[-1].result)
        self.assertIs(context, outcomes[-1].attempt.call_context)

    def test_in_flight_requests_are_not_rejections(self) -> None:
        """A request still awaiting a response must not make the client more likely to reject another request."""
        server = GoogleSreAdaptiveThrottler()
        clock = _FakeClock(0, 0.49)
        policy = RetryPolicy(max_attempts=1, timing=clock.timing)

        def first(attempt: Attempt) -> str:
            return server.call_with_retries(lambda other: "accepted", policy)

        self.assertEqual("accepted", server.call_with_retries(first, policy))

    def test_expired_acceptance_cannot_mask_recent_rejection(self) -> None:
        """At 120 seconds the first success expires. The failure at 119 seconds still counts."""
        server = GoogleSreAdaptiveThrottler()
        clock = _FakeClock(0, 0, 0.49)
        policy = RetryPolicy(max_attempts=1, timing=clock.timing)
        server.call_with_retries(lambda attempt: None, policy)
        clock.current_time_nanos = 119 * _SECOND
        with self.assertRaises(RetryExhaustedError):
            server.call_with_retries(_unavailable, policy)
        clock.current_time_nanos += _SECOND
        with self.assertRaises(ClientThrottledError):
            server.call_with_retries(lambda attempt: None, policy)

    def test_local_error_does_not_count_as_backend_rejection(self) -> None:
        """Failure before contacting the backend provides no evidence about its capacity."""
        server = GoogleSreAdaptiveThrottler()
        clock = _FakeClock(0, 0.49, 0.49)
        policy = RetryPolicy(max_attempts=1, timing=clock.timing)

        def local_failure(attempt: Attempt) -> NoReturn:
            raise FileNotFoundError("missing local command")

        with self.assertRaises(FileNotFoundError):
            server.call_with_retries(local_failure, policy)
        timing = clock.timing.copy(on_before_attempt=_unavailable)
        with self.assertRaises(RetryExhaustedError):
            server.call_with_retries(lambda attempt: self.fail(), policy.copy(timing=timing))
        server.call_with_retries(lambda attempt: None, policy)

    def test_server_refusal_without_retry_counts_once(self) -> None:
        """A server refusal raises the rejection probability to 1/2, a client rejection to 2/3. Success lowers it to 1/4."""
        server = GoogleSreAdaptiveThrottler()
        clock = _FakeClock(0, 0.49, 2 / 3, 0.25)
        policy = RetryPolicy(max_attempts=3, timing=clock.timing)
        error = ServerThrottledError("overloaded, do not retry")

        def refuse(attempt: Attempt) -> NoReturn:
            raise error

        with self.assertRaises(ServerThrottledError) as cm:
            server.call_with_retries(refuse, policy, giveup=lambda _: self.fail("a server refusal must bypass giveup"))
        self.assertIs(error, cm.exception)
        with self.assertRaises(ClientThrottledError):
            server.call_with_retries(lambda attempt: self.fail("sent despite local throttling"), policy)
        self.assertIs(error, server.call_with_retries(lambda attempt: error, policy))  # normal return counts as acceptance
        self.assertEqual(1, server.call_with_retries(lambda attempt: attempt.number, policy))
        self.assertEqual([], clock.sleeps)

    def test_local_rejections_count_and_probes_recover(self) -> None:
        """The client sends the request when the random draw equals the rejection probability."""
        server = GoogleSreAdaptiveThrottler()
        # Rejection probabilities before the six draws are 0, 1/2, 2/3, 3/4, 2/5 and 1/2.
        clock = _FakeClock(0, 0.49, 0.60, 0.75, 0.399, 0.50)
        policy = RetryPolicy(max_attempts=3, max_delay_secs=0, timing=clock.timing)
        sent: list[int] = []

        def send(attempt: Attempt) -> str:
            sent.append(attempt.number)
            if len(sent) == 1:
                raise RetryableError("overloaded")
            return "accepted"

        with self.assertRaises(ClientThrottledError):
            server.call_with_retries(send, policy)  # backend rejects, then client rejects the retry
        with self.assertRaises(ClientThrottledError):
            server.call_with_retries(send, policy)  # The client also rejects the next call's first attempt.
        self.assertEqual("accepted", server.call_with_retries(send, policy))
        with self.assertRaises(ClientThrottledError):
            server.call_with_retries(send, policy)
        self.assertEqual("accepted", server.call_with_retries(send, policy))
        self.assertEqual([1, 1, 1], sent)
        self.assertEqual([0], clock.sleeps)  # Only the failure reported by the backend triggered a retry.

    def test_window_expires_incrementally(self) -> None:
        """At two minutes only the oldest request expires. The attempt the client just rejected still counts."""
        server = GoogleSreAdaptiveThrottler()
        clock = _FakeClock(0, 0.49, 0.49, 0.70, 0)
        policy = RetryPolicy(max_attempts=1, timing=clock.timing)
        with self.assertRaises(RetryExhaustedError):
            server.call_with_retries(_unavailable, policy)
        clock.current_time_nanos = 120_000_000_000 - 1
        with self.assertRaises(ClientThrottledError):
            server.call_with_retries(lambda attempt: None, policy)
        clock.current_time_nanos += 1
        with self.assertRaises(ClientThrottledError):
            server.call_with_retries(lambda attempt: None, policy)
        server.call_with_retries(lambda attempt: None, policy)  # 2/3 with expiry, 3/4 without
        clock.current_time_nanos += 120_000_000_000
        self.assertEqual(1, server.call_with_retries(lambda attempt: attempt.number, policy))

    def test_late_acceptance_expires_with_its_request(self) -> None:
        """A success that arrives after its request has aged out cannot lower the rejection probability."""
        server = GoogleSreAdaptiveThrottler()
        clock = _FakeClock(0, 0, 0.49)
        policy = RetryPolicy(max_attempts=1, timing=clock.timing)

        def slow_request(attempt: Attempt) -> None:
            clock.current_time_nanos += 120_000_000_000
            with self.assertRaises(RetryExhaustedError):
                server.call_with_retries(_unavailable, policy)

        server.call_with_retries(slow_request, policy)
        with self.assertRaises(ClientThrottledError):
            server.call_with_retries(lambda attempt: None, policy)

    def test_retry_earns_credit_in_its_own_window(self) -> None:
        """A long backoff ages out the first rejection. The successful retry offsets a new rejection at k=2."""
        server = GoogleSreAdaptiveThrottler()
        clock = _FakeClock(0, 0, 0, 0)
        policy = RetryPolicy(max_attempts=2, min_delay_secs=120, max_delay_secs=120, timeout_secs=121, timing=clock.timing)
        self.assertEqual(2, server.call_with_retries(_succeed_on_retry, policy))
        self.assertEqual([120 * _SECOND], clock.sleeps)
        with self.assertRaises(RetryExhaustedError):
            server.call_with_retries(_unavailable, policy.copy(max_attempts=1))
        self.assertEqual(1, server.call_with_retries(lambda attempt: attempt.number, policy))

    def test_termination_before_admission(self) -> None:
        """An already stopped client must skip the admission draw. The clock has no draws available."""
        timing = _FakeClock().timing.copy(is_terminated=lambda attempt: True, on_before_attempt=lambda attempt: None)
        policy = RetryPolicy(max_attempts=1, timing=timing)
        with self.assertRaises(RetryTerminationError):
            GoogleSreAdaptiveThrottler().call_with_retries(lambda attempt: self.fail(), policy)

    def test_termination_during_admission(self) -> None:
        """If shutdown begins during the random draw, the client must neither send the request nor count a rejection."""
        server = GoogleSreAdaptiveThrottler()
        clock = _FakeClock(0, 0.75, 0.25, 0.75, 0.25)
        with self.assertRaises(RetryExhaustedError):
            server.call_with_retries(_unavailable, RetryPolicy(max_attempts=1, timing=clock.timing))
        stop = threading.Event()

        def terminate_during_admission() -> random.Random:
            stop.set()
            return clock.timing.rng()

        timing = clock.timing.copy(rng=terminate_during_admission, is_terminated=lambda attempt: stop.is_set())
        for hooks in (timing, timing.copy(on_before_attempt=lambda attempt: None)):
            policy = RetryPolicy(max_attempts=1, timing=hooks)
            for _ in range(2):  # At 1/2 drop probability, 0.75 would admit and 0.25 would reject
                stop.clear()
                with self.assertRaises(RetryTerminationError):
                    server.call_with_retries(lambda attempt: self.fail("sent after shutdown"), policy)
                self.assertEqual(1, server._num_requests)

    def test_custom_multiplier(self) -> None:
        """With one success in two requests and k=1.1, the rejection probability is (2 - 1.1) / 3."""
        server = GoogleSreAdaptiveThrottler(k=1.1)
        clock = _FakeClock(0, 0, 0.29)
        policy = RetryPolicy(max_attempts=1, timing=clock.timing)
        server.call_with_retries(lambda attempt: None, policy)
        with self.assertRaises(RetryExhaustedError):
            server.call_with_retries(_unavailable, policy)
        with self.assertRaises(ClientThrottledError):
            server.call_with_retries(lambda attempt: None, policy)

    def test_invalid_configuration(self) -> None:
        """Reject non-finite k and values below one. With k below one, the client could reject even healthy traffic."""
        for k in (0.9, float("nan"), float("inf")):
            with self.assertRaises(ValueError):
                GoogleSreAdaptiveThrottler(k=k)


#############################################################################
@final
class TestAsyncGoogleSreThrottler(unittest.IsolatedAsyncioTestCase):
    async def test_retry_earns_credit_in_its_own_window(self) -> None:
        """A two-minute async backoff expires the refusal. Only the successful retry remains in the window."""
        server = GoogleSreAdaptiveThrottler()
        clock = _FakeClock(0, 0)
        sleep_async = AsyncMock(side_effect=clock.sleep)
        timing = clock.timing.copy(sleep_async=sleep_async)
        policy = RetryPolicy(max_attempts=2, min_delay_secs=120, max_delay_secs=120, timeout_secs=121, timing=timing)

        async def send(attempt: Attempt) -> int:
            return _succeed_on_retry(attempt)

        self.assertEqual(2, await server.call_with_retries_async(send, policy))
        sleep_async.assert_awaited_once()
        self.assertEqual([120 * _SECOND], clock.sleeps)
        self.assertEqual((1, 1), (server._num_requests, server._num_accepts))

    async def test_overlapping_calls_keep_their_start_times(self) -> None:
        """A late success belongs to its expired bucket. A recent server refusal still throttles synchronous traffic."""
        server = GoogleSreAdaptiveThrottler()
        clock = _FakeClock(0, 0, 0.49)
        policy = RetryPolicy.no_retries().copy(timing=clock.timing)

        async def slow_request(attempt: Attempt) -> str:
            self.assertFalse(server._lock.locked())
            clock.current_time_nanos += 120 * _SECOND
            refuse = AsyncMock(side_effect=ServerThrottledError())
            with self.assertRaises(ServerThrottledError):
                await asyncio.create_task(server.call_with_retries_async(refuse, policy))
            return "accepted"

        self.assertEqual("accepted", await server.call_with_retries_async(slow_request, policy))
        self.assertEqual((1, 0), (server._num_requests, server._num_accepts))
        with self.assertRaises(ClientThrottledError):
            server.call_with_retries(lambda _: self.fail("sent despite local throttling"), policy)

    async def test_client_rejection_counts_once(self) -> None:
        """An async observer sees both refusals, though only the first attempt reached the backend."""
        server = GoogleSreAdaptiveThrottler()
        clock = _FakeClock(0, 0.49)
        policy = RetryPolicy(max_attempts=2, max_delay_secs=0, timing=clock.timing)
        send = AsyncMock(side_effect=RetryableError("unavailable"))
        outcomes: list[AttemptOutcome] = []

        async def after_attempt(outcome: AttemptOutcome) -> None:
            outcomes.append(outcome)

        with self.assertRaises(ClientThrottledError) as cm:
            await server.call_with_retries_async(send, policy, after_attempt=after_attempt)
        send.assert_awaited_once()
        self.assertEqual([False, True], [outcome.is_final for outcome in outcomes])
        self.assertIs(cm.exception, outcomes[-1].result)
        self.assertEqual((2, 0), (server._num_requests, server._num_accepts))

    async def test_async_veto_and_fallback(self) -> None:
        """A veto skips the next admission draw. Returning cached data must leave the backend refusal on record."""
        server = GoogleSreAdaptiveThrottler()
        policy = RetryPolicy(max_attempts=2, max_delay_secs=0, timing=_FakeClock(0).timing)
        cached = object()

        async def giveup(outcome: AttemptOutcome) -> str:
            return "use cache"

        async def fallback(outcome: AttemptOutcome) -> object:
            self.assertEqual("use cache", outcome.giveup_reason)
            return outcome.attempt.call_context

        send = AsyncMock(side_effect=RetryableError("unavailable"))
        result = await server.call_with_retries_async(
            send, policy, giveup=giveup, on_exhaustion=fallback, call_context=cached
        )
        self.assertIs(cached, result)
        self.assertEqual((1, 0), (server._num_requests, server._num_accepts))

    async def test_cancellation_and_local_errors_leave_counts_unchanged(self) -> None:
        """Cancellation and local failures convey no information about backend capacity."""
        server = GoogleSreAdaptiveThrottler()
        policy = RetryPolicy.no_retries().copy(timing=_FakeClock(0, 0).timing)
        for error in (asyncio.CancelledError(), FileNotFoundError()):
            with self.subTest(error=error), self.assertRaises(type(error)):
                await server.call_with_retries_async(AsyncMock(side_effect=error), policy)
        self.assertEqual((0, 0), (server._num_requests, server._num_accepts))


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


def _succeed_on_retry(attempt: Attempt) -> int:
    if attempt.number == 1:
        raise RetryableError("unavailable")
    return attempt.number
