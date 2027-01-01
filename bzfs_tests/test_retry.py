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
"""Unit tests for call_with_retries() and related helpers."""

from __future__ import (
    annotations,
)
import argparse
import functools
import logging
import pickle
import random
import sys
import threading
import traceback
import unittest
from collections.abc import (
    Callable,
)
from dataclasses import (
    dataclass,
)
from logging import (
    Logger,
)
from unittest.mock import (
    MagicMock,
    call,
    patch,
)

from bzfs_main.util.retry import (
    _THREAD_LOCAL_RNG,
    INFINITY_MAX_ATTEMPTS,
    Attempt,
    AttemptOutcome,
    BackoffContext,
    FnExitObserver,
    RetryableError,
    RetryExhaustedError,
    RetryLogConfig,
    RetryPolicy,
    RetryTemplate,
    RetryTerminationError,
    RetryTiming,
    _format_duration,
    after_attempt_log_failure,
    all_giveup,
    any_giveup,
    before_attempt_noop,
    call_with_retries,
    giveup_if_backoff_exceeds_deadline,
    multi_after_attempt,
    no_giveup,
    on_exhaustion_raise,
    raise_retryable_error_from,
    retry_immediately_once_backoff_strategy,
)


#############################################################################
def suite() -> unittest.TestSuite:
    test_cases = [
        TestSleep,
        TestRetryTiming,
        TestCallWithRetries,
        TestRetryPolicyCopy,
        TestRetryLogConfigCopy,
        TestRetryTemplateCopy,
        TestRetryTemplateCall,
        TestRetryTemplateWraps,
        TestAttemptOutcomeCopy,
    ]
    return unittest.TestSuite(unittest.TestLoader().loadTestsFromTestCase(test_case) for test_case in test_cases)


#############################################################################
class TestSleep(unittest.TestCase):
    def test_sleep_calls_time_sleep_when_termination_event_is_none(self) -> None:
        sleep_nanos = 123_000_000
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
        with (
            patch("bzfs_main.util.retry.time.sleep") as mock_sleep,
            patch("bzfs_main.util.retry.threading.Event.wait") as mock_wait,
        ):
            timing.sleep(sleep_nanos, attempt)
        mock_sleep.assert_called_once()
        mock_wait.assert_not_called()
        self.assertAlmostEqual(expected_secs, mock_sleep.call_args[0][0])

    def test_sleep_calls_event_wait_when_termination_event_is_not_none(self) -> None:
        sleep_nanos = 123_000_000
        expected_secs = sleep_nanos / 1_000_000_000
        termination_event = threading.Event()
        timing = RetryTiming.make_from(termination_event)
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
        with patch("bzfs_main.util.retry.time.sleep") as mock_sleep:
            with patch.object(termination_event, "wait") as mock_wait:
                timing.sleep(sleep_nanos, attempt)
        mock_sleep.assert_not_called()
        mock_wait.assert_called_once()
        self.assertAlmostEqual(expected_secs, mock_wait.call_args[0][0])


#############################################################################
class TestRetryTiming(unittest.TestCase):
    def test_make_from_none_returns_default_timing(self) -> None:
        sleep_nanos = 123_000_000
        expected_secs = sleep_nanos / 1_000_000_000
        timing = RetryTiming.make_from(None)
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
            patch("bzfs_main.util.retry.time.sleep") as mock_sleep,
            patch("bzfs_main.util.retry.threading.Event.wait") as mock_wait,
        ):
            timing.sleep(sleep_nanos, attempt)
        mock_sleep.assert_called_once()
        mock_wait.assert_not_called()
        self.assertAlmostEqual(expected_secs, mock_sleep.call_args.args[0])
        self.assertFalse(timing.is_terminated(attempt))

    def test_make_from_event_is_terminated_delegates_to_is_set(self) -> None:
        termination_event = MagicMock(spec=threading.Event)
        termination_event.is_set.return_value = True
        timing = RetryTiming.make_from(termination_event)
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

    def test_on_before_attempt_default_noop_when_not_terminated(self) -> None:
        """Ensures on_before_attempt returns normally when termination is not requested."""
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
        timing.on_before_attempt(attempt)

    def test_on_before_attempt_default_raises_retryable_error_with_termination_cause(self) -> None:
        """Ensures on_before_attempt raises RetryableError caused by RetryTerminationError."""
        timing = RetryTiming(is_terminated=lambda _attempt: True)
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
        with self.assertRaises(RetryableError) as cm:
            timing.on_before_attempt(attempt)
        self.assertEqual("terminated before attempt", cm.exception.display_msg_str())
        self.assertIsInstance(cm.exception.__cause__, RetryTerminationError)

    def test_default_retry_timing_is_pickleable(self) -> None:
        """Default RetryTiming must be pickleable for cross-process use-cases."""
        timing = pickle.loads(pickle.dumps(RetryTiming()))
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
        self.assertFalse(timing.is_terminated(attempt))

    def test_make_from_none_result_is_pickleable(self) -> None:
        """RetryTiming.make_from(None) must remain pickleable."""
        timing = RetryTiming.make_from(None)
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

    def test_default_retry_policy_is_pickleable(self) -> None:
        """Default RetryPolicy must remain pickleable."""
        retry_policy = pickle.loads(pickle.dumps(RetryPolicy()))
        self.assertEqual(RetryPolicy(), retry_policy)

    def test_retry_policy_with_non_default_logconfig_is_pickleable(self) -> None:
        """RetryPolicy pickling should preserve RetryLogConfig payload fields."""
        original = RetryPolicy(logconfig=RetryLogConfig(display_msg="pickle-me", enable_logging=False))
        roundtripped = pickle.loads(pickle.dumps(original))
        self.assertEqual("pickle-me", roundtripped.logconfig.display_msg)
        self.assertEqual(False, roundtripped.logconfig.enable_logging)


#############################################################################
@dataclass(frozen=True)
class _FrozenTimeoutError(Exception):
    """An exception that is a frozen dataclass."""

    status: int


class TestCallWithRetries(unittest.TestCase):
    def test_retry_policy_namespace_attempt_limit(self) -> None:
        """Only retry_max_attempts specifies a total limit. The CLI's retry count is a separate setting."""
        args = argparse.Namespace(max_retries=0)
        self.assertEqual(INFINITY_MAX_ATTEMPTS, RetryPolicy.from_namespace(args).max_attempts)
        args.retry_max_attempts = 2
        self.assertEqual(2, RetryPolicy.from_namespace(args).max_attempts)

    def test_retry_policy_repr(self) -> None:
        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=2,
            initial_max_delay_secs=3,
            max_delay_secs=4,
            timeout_secs=5,
            exponential_base=6,
        )
        expected = (
            "RetryPolicy(max_attempts=2, min_delay_secs=2, initial_max_delay_secs=3, "
            "max_delay_secs=4, timeout_secs=5, exponential_base=6, reraise=True)"
        )
        self.assertEqual(expected, repr(retry_policy))

        logconfig = RetryLogConfig(display_msg="custom")
        args = argparse.Namespace(
            retry_max_attempts=2,
            retry_min_delay_secs=2,
            retry_initial_max_delay_secs=3,
            retry_max_delay_secs=4,
            retry_timeout_secs=5,
            retry_exponential_base=6,
            retry_logconfig=logconfig,
        )
        retry_policy = RetryPolicy.from_namespace(args)
        self.assertIs(logconfig, retry_policy.logconfig)
        self.assertEqual(expected, repr(retry_policy))

    def test_call_with_retries_success(self) -> None:
        calls: list[int] = []
        retry_policy = RetryPolicy(
            max_attempts=3,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )

        def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            if attempt.number <= 2:
                raise RetryableError(
                    "fail", display_msg="connect", retry_immediately_once=(attempt.number == 1)
                ) from ValueError("boom")
            return "ok"

        mock_log = MagicMock(spec=Logger)
        self.assertEqual(
            "ok", call_with_retries(fn, policy=retry_policy.copy(logconfig=RetryLogConfig(display_msg="foo")), log=mock_log)
        )
        self.assertEqual([1, 2, 3], calls)
        self.assertEqual(2, len(mock_log.log.call_args_list))

        calls.clear()
        mock_log = MagicMock(spec=Logger)
        mock_log.isEnabledFor = lambda level: level >= logging.ERROR
        self.assertEqual(
            "ok", call_with_retries(fn, policy=retry_policy.copy(logconfig=RetryLogConfig(display_msg="foo")), log=mock_log)
        )
        self.assertEqual([1, 2, 3], calls)
        self.assertEqual(0, len(mock_log.log.call_args_list))

    def test_call_with_retries_ignores_immediate_retry_by_default(self) -> None:
        """A request for an immediate retry must preserve the configured backoff by default."""
        fn = MagicMock(side_effect=[RetryableError(retry_immediately_once=True), "ok"])
        sleep = MagicMock()
        policy = RetryPolicy(max_attempts=2, min_delay_secs=1, timing=RetryTiming(sleep=sleep))
        self.assertEqual("ok", call_with_retries(fn, policy))
        sleep.assert_called_once_with(1_000_000_000, fn.call_args_list[0].args[0])

    def test_call_with_retries_retry_immediately_once_skips_backoff_and_sleeps_zero(self) -> None:
        """Ensures retry_immediately_once skips backoff and invokes sleep() with zero nanos once."""
        backoff_strategy = MagicMock(return_value=(11, 0))
        mock_sleep = MagicMock()
        retry_policy = RetryPolicy(max_attempts=3, timing=RetryTiming(sleep=mock_sleep))
        calls: list[int] = []
        events: list[AttemptOutcome] = []

        def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            if len(calls) <= 2:
                raise RetryableError("fail", retry_immediately_once=True) from ValueError("boom")
            return "ok"

        actual = call_with_retries(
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
        self.assertEqual([call(0, events[0].attempt), call(11, events[1].attempt)], mock_sleep.call_args_list)
        backoff_strategy.assert_called_once()
        self.assertIs(events[1].attempt, backoff_strategy.call_args.args[0].attempt)
        self.assertEqual(retry_policy.initial_max_delay_nanos, backoff_strategy.call_args.args[0].curr_max_delay_nanos)

    def test_call_with_retries_log_none(self) -> None:
        """Ensures call_with_retries works when log is None."""
        retry_policy = RetryPolicy(
            max_attempts=3,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )
        calls: list[int] = []

        def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            if attempt.number == 1:
                raise RetryableError("fail", display_msg="connect", retry_immediately_once=True) from ValueError("boom")
            return "ok"

        # log=None should skip all logging but still perform retries and return successfully
        self.assertEqual(
            "ok", call_with_retries(fn, policy=retry_policy.copy(logconfig=RetryLogConfig(display_msg="foo")), log=None)
        )
        self.assertEqual([1, 2], calls)

    def test_call_with_retries_gives_up(self) -> None:
        """Ensures retries are attempted until max retries are exhausted when giveup() is not used."""
        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )

        def fn(attempt: Attempt) -> None:
            raise RetryableError("fail", retry_immediately_once=True) from ValueError("boom")

        with self.assertRaises(ValueError):
            call_with_retries(fn, policy=retry_policy, log=MagicMock(spec=Logger))

    def test_raise_retryable_error_from(self) -> None:
        """Preserve the cause and use its type name as the default display message."""
        err = KeyError("x")
        with self.assertRaises(RetryableError) as cm:
            raise_retryable_error_from(err)
        self.assertIs(err, cm.exception.__cause__)
        self.assertEqual((), cm.exception.args)
        self.assertEqual("KeyError", cm.exception.display_msg_str())

    def test_call_with_retries_retryable_without_cause_raises_retry_error(self) -> None:
        """Ensures that if RetryableError has no __cause__, exhaustion raises RetryExhaustedError with the RetryableError as the
        chained cause."""
        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )

        def fn(attempt: Attempt) -> None:
            # Intentionally do not use 'from exc' so __cause__ stays None.
            raise RetryableError("fail", retry_immediately_once=True)

        with self.assertRaises(RetryExhaustedError) as cm:
            call_with_retries(fn, policy=retry_policy, log=None)
        retry_error = cm.exception
        cause = retry_error.__cause__
        self.assertIsNotNone(cause)
        assert cause is not None
        self.assertIsInstance(cause, RetryableError)
        assert isinstance(cause, RetryableError)
        self.assertIsNone(cause.__cause__)
        self.assertEqual("fail", str(cause))

    def test_call_with_retries_reraise_disabled_raises_retry_error_with_cause(self) -> None:
        """Ensures reraise=False raises RetryExhaustedError even when RetryableError preserves __cause__."""
        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
            reraise=False,
        )

        def fn(attempt: Attempt) -> None:
            raise RetryableError("fail", retry_immediately_once=True) from ValueError("boom")

        with self.assertRaises(RetryExhaustedError) as cm:
            call_with_retries(fn, policy=retry_policy, log=None)
        retry_error = cm.exception
        self.assertIsInstance(retry_error.__cause__, RetryableError)
        assert isinstance(retry_error.__cause__, RetryableError)
        self.assertIsInstance(retry_error.__cause__.__cause__, ValueError)
        self.assertEqual("boom", str(retry_error.__cause__.__cause__))

    def test_call_with_retries_after_attempt_retryable_error_on_failure_aborts(self) -> None:
        """Ensures raising RetryableError from after_attempt() on failure aborts without additional retries."""
        retry_policy = RetryPolicy(max_attempts=4, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=0)
        fn_calls: list[int] = []
        after_attempt_calls: list[int] = []

        def fn(attempt: Attempt) -> None:
            fn_calls.append(attempt.number)
            raise RetryableError("attempt failed")

        def after_attempt(outcome: AttemptOutcome) -> None:
            after_attempt_calls.append(outcome.attempt.number)
            if not outcome.is_final:
                raise RetryableError("after_attempt abort")

        mock_sleep = MagicMock()
        retry_policy = retry_policy.copy(timing=RetryTiming(sleep=mock_sleep))
        with self.assertRaises(RetryableError):
            call_with_retries(fn, policy=retry_policy, after_attempt=after_attempt, log=None)

        self.assertEqual([1], fn_calls)
        self.assertEqual([1], after_attempt_calls)
        mock_sleep.assert_not_called()

    def test_call_with_retries_giveup_stops_retries(self) -> None:
        """Ensures giveup() stops retries immediately and custom after_attempt disables default logging."""
        retry_policy = RetryPolicy(
            max_attempts=6,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )
        mock_log = MagicMock(spec=Logger)
        calls: list[int] = []

        def fn(attempt: Attempt) -> None:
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
            call_with_retries(fn, policy=retry_policy, giveup=giveup, after_attempt=after_attempt, log=mock_log)

        # giveup() must prevent additional retries
        self.assertEqual([1], calls)
        mock_log.log.assert_not_called()
        self.assertEqual(1, len(after_attempt_events))
        self.assertFalse(after_attempt_events[0].is_success)
        self.assertTrue(after_attempt_events[0].is_final)
        self.assertTrue(after_attempt_events[0].is_exhausted)
        self.assertFalse(after_attempt_events[0].is_terminated)
        self.assertEqual("circuit breaker triggered", after_attempt_events[0].giveup_reason)

    def test_giveup_if_backoff_exceeds_deadline_stops_before_sleep(self) -> None:
        """Ensures giveup_if_backoff_exceeds_deadline() avoids sleeping past the elapsed-time budget."""
        now_nanos = 10_000
        sleeps: list[int] = []
        after_attempt_events: list[AttemptOutcome] = []

        def sleep(nanos: int, _attempt: Attempt) -> None:
            nonlocal now_nanos
            sleeps.append(nanos)
            now_nanos += nanos

        def fn(attempt: Attempt) -> str:
            raise RetryableError("fail") from ValueError(f"boom {attempt.number}")

        def backoff(_context: BackoffContext) -> tuple[int, int]:
            nonlocal now_nanos
            now_nanos += 100
            return 400, 0

        def on_exhaustion(outcome: AttemptOutcome) -> str:
            self.assertEqual("backoff exceeds deadline", outcome.giveup_reason)
            return "fallback"

        timing = RetryTiming(monotonic_ns=lambda: now_nanos, sleep=sleep)
        actual = call_with_retries(
            fn=fn,
            policy=RetryPolicy(max_attempts=3, timeout_secs=1e-6, timing=timing),
            backoff=backoff,
            giveup=giveup_if_backoff_exceeds_deadline,
            after_attempt=after_attempt_events.append,
            on_exhaustion=on_exhaustion,
        )

        self.assertEqual("fallback", actual)
        self.assertEqual([0, 500], [outcome.elapsed_nanos for outcome in after_attempt_events])
        self.assertFalse(after_attempt_events[0].is_exhausted)
        self.assertIsNone(after_attempt_events[0].giveup_reason)
        self.assertEqual(400, after_attempt_events[0].sleep_nanos)
        self.assertTrue(after_attempt_events[1].is_exhausted)
        self.assertEqual("backoff exceeds deadline", after_attempt_events[1].giveup_reason)
        self.assertEqual(0, after_attempt_events[1].sleep_nanos)
        self.assertEqual([400], sleeps)

    def test_call_with_retries_giveup_reason_in_retry_error(self) -> None:
        """Ensures giveup_reason is surfaced via RetryExhaustedError when reraise is disabled."""
        mock_log = MagicMock(spec=Logger)

        monotonic_ns = MagicMock(side_effect=[0, 1234])
        retry_policy = RetryPolicy(
            max_attempts=6,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
            reraise=False,
            timing=RetryTiming(monotonic_ns=monotonic_ns),
        )

        def fn(attempt: Attempt) -> None:
            raise RetryableError("fail") from ValueError("boom")

        def giveup(outcome: AttemptOutcome) -> object | None:
            self.assertEqual(1, outcome.attempt.number)
            self.assertEqual(1234, outcome.elapsed_nanos)
            self.assertGreaterEqual(outcome.sleep_nanos, 0)
            self.assertIs(retry_policy, outcome.attempt.policy)
            self.assertIsInstance(outcome.result, RetryableError)
            return "circuit breaker triggered"

        with self.assertRaises(RetryExhaustedError) as cm:
            call_with_retries(fn, policy=retry_policy, giveup=giveup, log=mock_log)

        err = cm.exception
        self.assertEqual("circuit breaker triggered", err.outcome.giveup_reason)
        self.assertFalse(err.outcome.is_terminated)
        self.assertEqual(1, err.outcome.attempt.number)
        self.assertEqual(1234, err.outcome.elapsed_nanos)

    def test_on_exhaustion_delegated_reraise_preserves_context(self) -> None:
        """A fresh cause's ``__context__`` must not change even when the caller is handling another exception."""
        for original_context in [None, OSError("ooops")]:
            with self.subTest(original_context=original_context):
                cause = TimeoutError()
                if original_context is not None:
                    cause.__context__ = original_context
                self.assertIs(original_context, cause.__context__)

                def _fn(_attempt: Attempt, cause: Exception = cause) -> None:
                    raise RetryableError() from cause

                try:
                    raise KeyError()
                except KeyError:
                    caught: Exception | None = None  # use plain try/except because assertRaises() would strip the traceback
                    try:
                        call_with_retries(_fn, RetryPolicy.no_retries(), on_exhaustion=lambda out: on_exhaustion_raise(out))
                    except TimeoutError as exc:
                        caught = exc
                self.assertIs(cause, caught)
                self.assertIs(original_context, cause.__context__)
                self.assertFalse(cause.__suppress_context__)
                self.assertIsNotNone(cause.__traceback__)
                frames: traceback.StackSummary = traceback.extract_tb(cause.__traceback__)
                self.assertEqual(_fn.__name__, frames[-1].name)

    def test_on_exhaustion_preserves_implicit_context(self) -> None:
        """The re-raised ``TimeoutError`` must retain the nested ``KeyError`` as its implicit context."""
        for raise_from_none in [False, True]:
            with self.subTest(raise_from_none=raise_from_none):
                self._test_on_exhaustion_preserves_implicit_context(raise_from_none)

    def _test_on_exhaustion_preserves_implicit_context(self, raise_from_none: bool) -> None:
        key_error = KeyError()
        timeout = TimeoutError()
        self.assertIsNone(timeout.__context__)
        self.assertIsNone(key_error.__traceback__)
        self.assertIsNone(timeout.__traceback__)

        def _validate_state() -> None:
            self.assertIsNone(key_error.__cause__)
            self.assertIsNone(key_error.__context__)
            self.assertFalse(key_error.__suppress_context__)
            self.assertIsNotNone(key_error.__traceback__)

            self.assertIsNone(timeout.__cause__)
            self.assertIs(key_error, timeout.__context__)
            self.assertIs(raise_from_none, timeout.__suppress_context__)
            self.assertIsNotNone(timeout.__traceback__)

            frames: traceback.StackSummary = traceback.extract_tb(timeout.__traceback__)
            self.assertEqual([_fn.__name__, _raise_timeout.__name__], [frame.name for frame in frames[-2:]])

        def _raise_timeout() -> None:
            if raise_from_none:
                raise timeout from None
            else:
                raise timeout

        def _fn(_attempt: Attempt) -> None:
            try:
                raise key_error
            except KeyError:
                try:
                    _raise_timeout()
                except TimeoutError as exc:
                    self.assertIs(timeout, exc)
                    _validate_state()
                    raise RetryableError() from exc

        caught: Exception | None = None  # use plain try/except because assertRaises() would strip the traceback
        try:
            call_with_retries(_fn, RetryPolicy.no_retries())
        except TimeoutError as exc:
            caught = exc
        self.assertIs(timeout, caught)
        _validate_state()

    def test_on_exhaustion_reraises_frozen_exception(self) -> None:
        """Restoring exception context must succeed with a frozen exception without discarding its explicit cause
        or traceback."""
        key_error = KeyError()
        timeout = _FrozenTimeoutError(504)

        def _validate_state() -> None:
            self.assertIsNone(key_error.__cause__)
            self.assertIsNone(key_error.__context__)
            self.assertFalse(key_error.__suppress_context__)
            self.assertIsNone(key_error.__traceback__)

            self.assertIs(key_error, timeout.__cause__)
            self.assertIsNone(timeout.__context__)

            # Python automatically sets __suppress_context__ = True when ``raise <X> from <Y>`` is executed
            self.assertTrue(timeout.__suppress_context__)

            self.assertIsNotNone(timeout.__traceback__)

            frames: traceback.StackSummary = traceback.extract_tb(timeout.__traceback__)
            self.assertEqual([_fn.__name__, _raise_timeout.__name__], [frame.name for frame in frames[-2:]])

        def _raise_timeout() -> None:
            raise timeout from key_error

        def _fn(_attempt: Attempt) -> None:
            try:
                _raise_timeout()
            except _FrozenTimeoutError as exc:
                self.assertIs(timeout, exc)
                _validate_state()
                raise RetryableError() from exc

        caught: Exception | None = None  # use plain try/except because assertRaises() would strip the traceback
        try:
            call_with_retries(_fn, RetryPolicy.no_retries())
        except Exception as exc:
            caught = exc
        self.assertIs(timeout, caught)
        _validate_state()

    def test_on_exhaustion_borrows_traceback_for_frozen_exception(self) -> None:
        """A frozen exception with no traceback inherits the final attempt's call path as traceback without chaining
        ``RetryableError``."""
        timeout = _FrozenTimeoutError(504)
        max_attempts = 3
        attempts: int = 0

        def _validate_state() -> None:
            self.assertIsNone(timeout.__cause__)
            self.assertIsNone(timeout.__context__)
            self.assertFalse(timeout.__suppress_context__)

        def _raise_retryable_timeout() -> None:
            raise RetryableError() from timeout

        def _fn(attempt: Attempt) -> None:
            _validate_state()
            self.assertIsNone(timeout.__traceback__)
            nonlocal attempts
            attempts += 1
            if attempt.number < max_attempts:
                raise RetryableError() from ConnectionError("disconnected")
            _raise_retryable_timeout()

        caught: Exception | None = None  # use plain try/except because assertRaises() would strip the traceback
        try:
            call_with_retries(_fn, RetryPolicy(max_attempts=max_attempts, max_delay_secs=0))
        except Exception as exc:
            caught = exc
        self.assertIs(timeout, caught)
        self.assertEqual(max_attempts, attempts)
        _validate_state()
        self.assertIsNotNone(timeout.__traceback__)
        frames: traceback.StackSummary = traceback.extract_tb(timeout.__traceback__)
        self.assertEqual([_fn.__name__, _raise_retryable_timeout.__name__], [frame.name for frame in frames[-2:]])

    def test_call_with_retries_on_exhaustion_returns_fallback_and_overrides_reraise(self) -> None:
        """Report the original error once before the retry loop marks it exhausted and returns a fallback."""
        error = RetryableError("fail")
        events: list[tuple[str, bool]] = []

        def fn(attempt: Attempt) -> str:
            self.assertEqual(1, attempt.number)
            raise error from ValueError("boom")

        def observe(outcome: AttemptOutcome) -> None:
            self.assertIs(error, outcome.result)
            events.append(("on_fn_exit", outcome.is_exhausted))

        def on_exhaustion(outcome: AttemptOutcome) -> str:
            self.assertIs(error, outcome.result)
            self.assertIs(error, sys.exc_info()[1])
            events.append(("on_exhaustion", outcome.is_exhausted))
            return "fallback"

        actual = call_with_retries(
            fn,
            policy=RetryPolicy.no_retries(),
            on_fn_exit=FnExitObserver(callback=observe),
            after_attempt=lambda outcome: events.append(("after_attempt", outcome.is_exhausted)),
            on_exhaustion=on_exhaustion,
        )
        self.assertEqual("fallback", actual)
        self.assertEqual([("on_fn_exit", False), ("after_attempt", True), ("on_exhaustion", True)], events)

    def test_call_with_retries_on_exhaustion_called_exactly_once(self) -> None:
        """Ensures on_exhaustion() is called once (only) on the exhaustion path."""
        retry_policy = RetryPolicy(
            max_attempts=3, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=0, timeout_secs=1
        )
        calls: list[int] = []
        after_attempt_calls: list[int] = []
        on_exhaustion_calls: list[int] = []

        def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            raise RetryableError("fail") from ValueError("boom")

        def after_attempt(outcome: AttemptOutcome) -> None:
            after_attempt_calls.append(outcome.attempt.number)

        def on_exhaustion(outcome: AttemptOutcome) -> str:
            on_exhaustion_calls.append(outcome.attempt.number)
            return "fallback"

        actual = call_with_retries(
            fn,
            policy=retry_policy,
            after_attempt=after_attempt,
            on_exhaustion=on_exhaustion,
            log=None,
        )
        self.assertEqual("fallback", actual)
        self.assertEqual([1, 2, 3], calls)
        self.assertEqual([1, 2, 3], after_attempt_calls)
        self.assertEqual([3], on_exhaustion_calls)

    def test_call_with_retries_on_exhaustion_called_on_giveup(self) -> None:
        """Ensures on_exhaustion() runs when giveup() stops retries early."""
        retry_policy = RetryPolicy(
            max_attempts=6, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=0, timeout_secs=1
        )

        def fn(attempt: Attempt) -> str:
            raise RetryableError("fail") from ValueError("boom")

        def giveup(outcome: AttemptOutcome) -> object | None:
            return "circuit breaker triggered"

        def on_exhaustion(outcome: AttemptOutcome) -> str:
            self.assertTrue(outcome.is_exhausted)
            self.assertEqual("circuit breaker triggered", outcome.giveup_reason)
            return "fallback"

        actual = call_with_retries(
            fn,
            policy=retry_policy,
            giveup=giveup,
            on_exhaustion=on_exhaustion,
            log=None,
        )
        self.assertEqual("fallback", actual)

    def test_call_with_retries_on_exhaustion_not_called_on_success(self) -> None:
        """Ensures on_exhaustion() is not called if a later attempt succeeds."""
        retry_policy = RetryPolicy(
            max_attempts=3, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=0, timeout_secs=1
        )
        calls: list[int] = []
        on_exhaustion_calls: list[AttemptOutcome] = []

        def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            if attempt.number == 1:
                raise RetryableError("fail", retry_immediately_once=True) from ValueError("boom")
            return "ok"

        def on_exhaustion(outcome: AttemptOutcome) -> str:
            on_exhaustion_calls.append(outcome)
            return "fallback"

        actual = call_with_retries(fn, policy=retry_policy, on_exhaustion=on_exhaustion, log=None)
        self.assertEqual("ok", actual)
        self.assertEqual([1, 2], calls)
        self.assertEqual([], on_exhaustion_calls)

    def test_call_with_retries_no_retries(self) -> None:
        """Ensures no retries or warning logs are emitted when retries are disabled."""
        retry_policy = RetryPolicy.no_retries()
        self.assertEqual(1, retry_policy.max_attempts)
        mock_log = MagicMock(spec=Logger)

        def fn(attempt: Attempt) -> None:
            self.assertEqual(1, attempt.number)
            raise RetryableError("fail") from ValueError("boom")

        with self.assertRaises(ValueError):
            call_with_retries(fn, policy=retry_policy, log=mock_log)
        mock_log.log.assert_not_called()

    def test_call_with_retries_elapsed_time(self) -> None:
        """Ensures retries stop and a warning log is emitted when the max elapsed time is exceeded."""
        retry_policy = RetryPolicy(
            max_attempts=6,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=0,
        )
        mock_log = MagicMock(spec=Logger)
        max_elapsed = retry_policy.timeout_nanos

        monotonic_ns = MagicMock(side_effect=[0, max_elapsed + 1])
        timing = RetryTiming.make_from(threading.Event()).copy(monotonic_ns=monotonic_ns)
        retry_policy = retry_policy.copy(timing=timing)

        def fn(attempt: Attempt) -> None:
            raise RetryableError("fail", retry_immediately_once=True) from ValueError("boom")

        with self.assertRaises(ValueError):
            call_with_retries(fn, policy=retry_policy, log=mock_log)
        mock_log.log.assert_called_once()
        warning_call_args = mock_log.log.call_args[0]
        self.assertEqual(logging.WARNING, warning_call_args[0])
        self.assertIn("[0/5] retries", warning_call_args[2])

    def test_call_with_retries_empty_display_msg_uses_default(self) -> None:
        """Ensures default 'Retrying ' message is used when display_msg is empty."""
        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )
        mock_log = MagicMock(spec=Logger)

        def fn(attempt: Attempt) -> None:
            raise RetryableError("fail", retry_immediately_once=True) from ValueError("boom")

        with self.assertRaises(ValueError):
            call_with_retries(fn, policy=retry_policy.copy(logconfig=RetryLogConfig(display_msg="")), log=mock_log)

        self.assertEqual(mock_log.log.call_count, 2)
        warning_call_args = mock_log.log.call_args_list[-1][0]
        self.assertEqual(logging.WARNING, warning_call_args[0])
        warning_msg = warning_call_args[2]
        self.assertTrue(warning_msg.startswith("Retrying exhausted; giving up because the last [1/1] retries"))

    def test_after_attempt_log_failure_ignores_non_retryable_error(self) -> None:
        """A non-retryable OSError must not produce a retry log message."""
        log = MagicMock(spec=Logger)
        attempt = Attempt(1, 0, 0, 0, 0, RetryPolicy(), log, None)
        outcome = AttemptOutcome(attempt, False, False, False, None, 0, 0, OSError())
        after_attempt_log_failure(outcome)
        log.log.assert_not_called()

    def test_default_format_msg(self) -> None:
        """Checks that the default formatter leaves a space before the retry count."""
        logconfig = RetryLogConfig()
        attempt = Attempt(1, 0, 0, 0, 0, RetryPolicy(logconfig=logconfig), None, None)
        outcome = AttemptOutcome(attempt, False, False, False, None, 0, 0, RetryableError(display_msg="connect"))
        self.assertEqual("Retrying connect ", logconfig.format_msg(outcome))

    def test_default_format_msg_with_os_error(self) -> None:
        """The default formatter omits the OSError message and keeps the prefix."""
        logconfig = RetryLogConfig()
        attempt = Attempt(1, 0, 0, 0, 0, RetryPolicy(logconfig=logconfig), None, None)
        outcome = AttemptOutcome(attempt, False, False, False, None, 0, 0, OSError("denied"))
        self.assertEqual("Retrying ", logconfig.format_msg(outcome))

    def test_default_format_duration(self) -> None:
        """Check duration formatting and rounding for retry log messages."""
        format_duration = RetryLogConfig().format_duration
        self.assertEqual("0ns", format_duration(0))
        self.assertEqual("1ns", format_duration(1))
        self.assertEqual("999ns", format_duration(999))
        self.assertEqual("-999ns", _format_duration(-999))
        self.assertEqual("1μs", format_duration(1_000))
        self.assertEqual("5μs", format_duration(5_000))
        self.assertEqual("9.9μs", format_duration(9_940))
        self.assertEqual("10μs", format_duration(9_990))
        self.assertEqual("10μs", format_duration(10_140))
        self.assertEqual("-10μs", format_duration(-10_440))
        self.assertEqual("-11μs", format_duration(-10_540))
        self.assertEqual("789μs", format_duration(789_000))
        self.assertEqual("1000μs", format_duration(999_999))
        self.assertEqual("1ms", format_duration(1_000_000))
        self.assertEqual("1s", format_duration(1_000_000_000))
        self.assertEqual("1s", format_duration(1_000_100_000))
        self.assertEqual("1.1s", format_duration(1_100_100_000))
        self.assertEqual("11s", format_duration(11_100_100_000))
        self.assertEqual("1m", format_duration(60 * 1_000_000_000))
        self.assertEqual("1h", format_duration(60 * 60 * 1_000_000_000))
        self.assertEqual("1d", format_duration(86400 * 1_000_000_000))
        self.assertEqual("1.5 ms", _format_duration(1_490_000, separator=" "))
        self.assertEqual("-999 ns", _format_duration(-999, separator=" "))

    def test_call_with_retries_format_msg_receives_outcome(self) -> None:
        """Uses one retry to check that format_msg can distinguish retrying from exhaustion."""
        logconfig = RetryLogConfig(format_msg=lambda outcome: "Budget " if outcome.is_exhausted else "Retry ")
        policy = RetryPolicy(max_attempts=2, max_delay_secs=0, logconfig=logconfig)
        log = MagicMock(spec=Logger)
        with self.assertRaises(RetryExhaustedError):
            call_with_retries(MagicMock(side_effect=RetryableError("fail")), policy=policy, log=log)
        retry, exhausted = log.log.call_args_list
        self.assertTrue(retry.args[2].startswith("Retry "))
        self.assertTrue(exhausted.args[2].startswith("Budget exhausted"))

    def test_call_with_retries_custom_log_levels(self) -> None:
        """Ensures call_with_retries uses provided info and warning log levels."""
        retry_policy = RetryPolicy(
            max_attempts=3,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )
        mock_log = MagicMock(spec=Logger)

        def fn(attempt: Attempt) -> None:
            raise RetryableError("fail", retry_immediately_once=(attempt.number == 1)) from ValueError("boom")

        with self.assertRaises(ValueError):
            call_with_retries(
                fn,
                policy=retry_policy.copy(
                    logconfig=RetryLogConfig(info_loglevel=logging.DEBUG, warning_loglevel=logging.ERROR)
                ),
                log=mock_log,
            )

        info_call_args = mock_log.log.call_args_list[0][0]
        warning_call_args = mock_log.log.call_args_list[-1][0]
        self.assertEqual(logging.DEBUG, info_call_args[0])
        self.assertEqual("Retrying [1/2] in 0ns ...", info_call_args[2])
        info_call_args = mock_log.log.call_args_list[1][0]
        self.assertEqual("Retrying [2/2] in 0ns ...", info_call_args[2])
        self.assertEqual(logging.ERROR, warning_call_args[0])
        self.assertTrue(warning_call_args[2].startswith("Retrying exhausted; giving up because the last [2/2] retries"))

    def test_call_with_retries_infinity_max_attempts_log_display(self) -> None:
        """Ensures INFINITY_MAX_ATTEMPTS displays as '∞' in after_attempt_log_failure log output."""
        retry_policy = RetryPolicy(
            max_attempts=INFINITY_MAX_ATTEMPTS,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )
        mock_log = MagicMock(spec=Logger)
        mock_log.isEnabledFor.return_value = True

        def fn(attempt: Attempt) -> str:
            if attempt.number == 1:
                raise RetryableError("fail", retry_immediately_once=True) from ValueError("boom")
            return "ok"

        self.assertEqual("ok", call_with_retries(fn, policy=retry_policy, log=mock_log))
        self.assertEqual(1, mock_log.log.call_count)
        info_call_args = mock_log.log.call_args_list[0][0]
        self.assertEqual(logging.INFO, info_call_args[0])
        self.assertEqual("Retrying [1/∞] in 0ns ...", info_call_args[2])

    def test_call_with_retries_before_attempt_can_delay_without_consuming_retry_count(self) -> None:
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

        def sleep(sleep_nanos: int, attempt: Attempt) -> None:
            sleeps.append((sleep_nanos, attempt.number))

        def fn(attempt: Attempt) -> str:
            fn_calls.append(attempt.number)
            return "ok"

        retry_policy = retry_policy.copy(timing=RetryTiming(sleep=sleep))
        self.assertEqual("ok", call_with_retries(fn, policy=retry_policy, before_attempt=before_attempt, log=None))
        self.assertEqual([1], before_attempt_calls)
        self.assertEqual([1], fn_calls)
        self.assertEqual([(123, 1)], sleeps)

    def test_call_with_retries_before_attempt_is_invoked_for_each_attempt(self) -> None:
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

        def sleep(sleep_nanos: int, _attempt: Attempt) -> None:
            sleeps.append(sleep_nanos)

        def fn(attempt: Attempt) -> str:
            fn_calls.append(attempt.number)
            if attempt.number == 1:
                raise RetryableError("fail", retry_immediately_once=False)
            return "ok"

        retry_policy = retry_policy.copy(timing=RetryTiming(sleep=sleep))
        self.assertEqual(
            "ok",
            call_with_retries(
                fn,
                policy=retry_policy,
                before_attempt=before_attempt,
                backoff=lambda ctx: (0, ctx.curr_max_delay_nanos),
                log=None,
            ),
        )
        self.assertEqual([1, 2], before_attempt_calls)
        self.assertEqual([1, 2], fn_calls)
        self.assertEqual([0, 7], sleeps)

    def test_call_with_retries_before_attempt_wrapper_around_noop_reaches_before_attempt_path(self) -> None:
        """Ensures wrapping before_attempt_noop still executes the before_attempt callback path."""
        retry_policy = RetryPolicy.no_retries()
        wrapper_calls: list[int] = []
        sleeps: list[int] = []

        def before_attempt_wrapper(attempt: Attempt) -> int:
            wrapper_calls.append(attempt.number)
            return before_attempt_noop(attempt)

        monotonic_ns = MagicMock(side_effect=[1_000, 1_234])
        retry_policy = retry_policy.copy(
            timing=RetryTiming(monotonic_ns=monotonic_ns, sleep=lambda sleep_nanos, _attempt: sleeps.append(sleep_nanos))
        )

        def fn(attempt: Attempt) -> str:
            self.assertEqual(1_000, attempt.call_start_time_nanos)
            self.assertEqual(1_000, attempt.before_attempt_start_time_nanos)
            self.assertEqual(1_234, attempt.attempt_start_time_nanos)
            self.assertEqual(234, attempt.before_attempt_sleep_nanos())
            self.assertEqual(234, attempt.idle_nanos)
            return "ok"

        self.assertEqual(
            "ok",
            call_with_retries(
                fn,
                policy=retry_policy,
                before_attempt=before_attempt_wrapper,
                log=None,
            ),
        )
        self.assertEqual([1], wrapper_calls)
        self.assertEqual([], sleeps)
        self.assertEqual(2, monotonic_ns.call_count)

    def test_call_with_retries_before_attempt_negative_sleep_is_an_error(self) -> None:
        """Ensures before_attempt returning a negative duration raises an error."""
        retry_policy = RetryPolicy.no_retries()
        sleeps: list[int] = []

        def before_attempt(_attempt: Attempt) -> int:
            return -1

        def sleep(sleep_nanos: int, _attempt: Attempt) -> None:
            sleeps.append(sleep_nanos)

        retry_policy = retry_policy.copy(timing=RetryTiming(sleep=sleep))
        with self.assertRaises(AssertionError):
            call_with_retries(lambda _attempt: "ok", policy=retry_policy, before_attempt=before_attempt, log=None)
        self.assertEqual([], sleeps)

    def test_attempt_before_attempt_time_nanos_matches_attempt_start_without_sleep(self) -> None:
        """Ensures Attempt captures before_attempt_time_nanos when before_attempt returns 0."""
        retry_policy = RetryPolicy.no_retries()

        def before_attempt(_attempt: Attempt) -> int:
            return 0

        monotonic_ns = MagicMock(side_effect=[1_000, 1_000])
        retry_policy = retry_policy.copy(timing=RetryTiming(monotonic_ns=monotonic_ns, sleep=lambda _nanos, _attempt: None))

        def fn(attempt: Attempt) -> int:
            self.assertEqual(1_000, attempt.call_start_time_nanos)
            self.assertEqual(1_000, attempt.before_attempt_start_time_nanos)
            self.assertEqual(1_000, attempt.attempt_start_time_nanos)
            self.assertEqual(0, attempt.before_attempt_sleep_nanos())
            self.assertEqual(0, attempt.idle_nanos)
            return 123

        self.assertEqual(
            123,
            call_with_retries(fn, policy=retry_policy, before_attempt=before_attempt, log=None),
        )
        self.assertEqual(2, monotonic_ns.call_count)

    def test_attempt_before_attempt_sleep_nanos_reflects_time_elapsed_until_fn(self) -> None:
        """Ensures before_attempt_sleep_nanos is attempt_start_time - before_attempt_time."""
        retry_policy = RetryPolicy.no_retries()

        def before_attempt(_attempt: Attempt) -> int:
            return 123

        monotonic_ns = MagicMock(side_effect=[1_000, 2_000])
        retry_policy = retry_policy.copy(timing=RetryTiming(monotonic_ns=monotonic_ns, sleep=lambda _nanos, _attempt: None))

        def fn(attempt: Attempt) -> int:
            self.assertEqual(1_000, attempt.call_start_time_nanos)
            self.assertEqual(1_000, attempt.before_attempt_start_time_nanos)
            self.assertEqual(2_000, attempt.attempt_start_time_nanos)
            self.assertEqual(1_000, attempt.before_attempt_sleep_nanos())
            self.assertEqual(1_000, attempt.idle_nanos)
            return 456

        self.assertEqual(
            456,
            call_with_retries(fn, policy=retry_policy, before_attempt=before_attempt, log=None),
        )

    def test_attempt_idle_nanos_includes_retry_sleep_nanos(self) -> None:
        """Ensures Attempt.idle_nanos includes retry-loop sleep_nanos on subsequent attempts."""
        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=10,
        )
        sleeps: list[tuple[int, int]] = []
        attempt_idle_nanos: list[tuple[int, int]] = []

        def sleep(sleep_nanos: int, attempt: Attempt) -> None:
            sleeps.append((sleep_nanos, attempt.number))

        retry_policy = retry_policy.copy(timing=RetryTiming(monotonic_ns=lambda: 0, sleep=sleep))

        def fn(attempt: Attempt) -> str:
            attempt_idle_nanos.append((attempt.number, attempt.idle_nanos))
            if attempt.number == 1:
                raise RetryableError("fail") from ValueError("boom")
            return "ok"

        self.assertEqual(
            "ok",
            call_with_retries(
                fn,
                policy=retry_policy,
                backoff=lambda ctx: (11, ctx.curr_max_delay_nanos),
                log=None,
            ),
        )
        self.assertEqual([(11, 1)], sleeps)
        self.assertEqual([(1, 0), (2, 11)], attempt_idle_nanos)

    def test_call_with_retries_after_attempt_success(self) -> None:
        """Ensures after_attempt is invoked for both retries and final success with correct flags."""
        retry_policy = RetryPolicy(
            max_attempts=4,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=10,
        )
        events: list[AttemptOutcome] = []

        def fn(attempt: Attempt) -> str:
            # Fail twice, then succeed.
            if attempt.number <= 2:
                raise RetryableError("fail", retry_immediately_once=True) from ValueError("boom")
            return "ok"

        def after_attempt(outcome: AttemptOutcome) -> None:
            events.append(outcome)
            self.assertFalse(outcome.is_terminated)
            self.assertIsNone(outcome.giveup_reason)
            self.assertIsNone(outcome.attempt.log)

        final_result = call_with_retries(fn, policy=retry_policy, after_attempt=after_attempt, log=None)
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

    def test_call_with_retries_after_attempt_exhausted(self) -> None:
        """Ensures after_attempt is invoked with is_exhausted when retries are exhausted."""
        retry_policy = RetryPolicy(max_attempts=2, max_delay_secs=0, timing=RetryTiming(monotonic_ns=lambda: 0))
        events: list[AttemptOutcome] = []

        def fn(_attempt: Attempt) -> None:
            raise RetryableError("fail", retry_immediately_once=True) from ValueError("boom")

        def after_attempt(outcome: AttemptOutcome) -> None:
            events.append(outcome)
            self.assertIsNone(outcome.giveup_reason)
            self.assertIsNone(outcome.attempt.log)

        with self.assertRaises(ValueError):
            call_with_retries(fn, policy=retry_policy, after_attempt=after_attempt, log=None)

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

    def test_retry_policy_invalid_max_attempts_raises_value_error(self) -> None:
        """The policy always allows the initial attempt, so zero and negative limits are invalid."""
        for max_attempts in [0, -1]:
            with self.subTest(max_attempts=max_attempts):
                with self.assertRaises(ValueError) as cm:
                    RetryPolicy(max_attempts=max_attempts)
                self.assertIn("Invalid RetryPolicy.max_attempts", str(cm.exception))

    def test_retry_policy_rejects_non_finite_durations(self) -> None:
        """Ensures RetryPolicy rejects NaN/inf values for duration fields."""
        with self.assertRaises(OverflowError):
            RetryPolicy(timeout_secs=float("inf"))
        with self.assertRaises(ValueError):
            RetryPolicy(max_delay_secs=float("nan"))

    def test_retry_policy_invalid_reraise_raises_type_error(self) -> None:
        """Ensures RetryPolicy rejects a non-bool reraise value."""
        with self.assertRaises(TypeError) as cm:
            RetryPolicy(reraise="no")  # type: ignore[arg-type]
        self.assertIn("reraise", str(cm.exception))

    def test_after_attempt_reports_permanent_failure_without_fn_observer(self) -> None:
        """A direct exception ends the retry loop without invoking the exhaustion handler."""
        error = PermissionError("denied")
        fn = MagicMock(side_effect=[RetryableError("busy"), error])
        events: list[AttemptOutcome] = []
        fallback = MagicMock()
        policy = RetryPolicy(max_attempts=3, max_delay_secs=0)
        with self.assertRaises(PermissionError) as cm:
            call_with_retries(fn, policy, after_attempt=events.append, on_exhaustion=fallback)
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

    def test_after_attempt_reports_failed_admission(self) -> None:
        """A rejected attempt has a final outcome even though fn never ran."""
        error = PermissionError("denied")
        fn = MagicMock()
        exits: list[AttemptOutcome] = []
        events: list[AttemptOutcome] = []
        with self.assertRaises(PermissionError):
            call_with_retries(
                fn,
                RetryPolicy(),
                before_attempt=MagicMock(side_effect=error),
                on_fn_exit=FnExitObserver(callback=exits.append),
                after_attempt=events.append,
            )
        fn.assert_not_called()
        self.assertEqual([], exits)
        self.assertEqual([error], [event.result for event in events])
        self.assertTrue(events[0].is_final)

    def test_on_fn_exit_precedes_retry_decisions_and_after_attempt(self) -> None:
        """Distinguish raising an exception from returning it, before any retry decisions or logging."""
        error = RetryableError("busy")
        events: list[str] = []

        def fn(attempt: Attempt) -> RetryableError:
            if attempt.number == 1:
                raise error
            return error

        def observe(outcome: AttemptOutcome) -> None:
            self.assertIs(error, outcome.result)
            self.assertEqual(0, outcome.sleep_nanos)
            self.assertEqual(outcome.is_success, outcome.is_final)
            events.append("returned" if outcome.is_success else "raised")

        def backoff(context: BackoffContext) -> tuple[int, int]:
            events.append("backoff")
            return 1, 1

        call_with_retries(
            fn,
            RetryPolicy(max_attempts=2, timing=RetryTiming(sleep=MagicMock())),
            on_fn_exit=FnExitObserver(callback=observe, exceptions=()),
            backoff=backoff,
            giveup=lambda outcome: events.append("giveup"),
            after_attempt=lambda outcome: events.append("after"),
        )
        self.assertEqual(["raised", "backoff", "giveup", "after", "returned", "after"], events)

    def test_on_fn_exit_skips_failed_admission(self) -> None:
        """Neither pre-call hook should report an exit when it prevents fn from running."""
        exits: list[AttemptOutcome] = []
        before = MagicMock(side_effect=[0, RetryableError("before_attempt"), 0, 0])
        check = MagicMock(side_effect=[None, RetryableError("on_before_attempt"), None])
        policy = RetryPolicy(max_attempts=4, max_delay_secs=0, timing=RetryTiming(on_before_attempt=check))

        def fn(attempt: Attempt) -> None:
            raise RetryableError("busy") from ValueError("cause")

        with self.assertRaises(ValueError):
            call_with_retries(fn, policy, before_attempt=before, on_fn_exit=FnExitObserver(callback=exits.append))
        self.assertEqual([1, 4], [outcome.attempt.number for outcome in exits])
        self.assertIsInstance(exits[-1].result, RetryableError)
        self.assertFalse(exits[-1].is_exhausted)
        self.assertFalse(exits[-1].is_final)

    def test_on_fn_exit_failure_never_retries_fn(self) -> None:
        """A RetryableError from the observer must propagate without repeating fn, even after success."""
        for error in (None, RetryableError(), ValueError()):
            with self.subTest(error=error):
                fn = MagicMock(side_effect=error)
                failure = RetryableError("observer failed")
                observer = FnExitObserver(callback=MagicMock(side_effect=failure))
                with self.assertRaises(RetryableError) as cm:
                    call_with_retries(fn, RetryPolicy(max_attempts=2, max_delay_secs=0), on_fn_exit=observer)
                self.assertIs(failure, cm.exception)
                fn.assert_called_once()

    def test_call_with_retries_does_not_swallow_keyboard_interrupt(self) -> None:
        """An interrupt bypasses retry handling and reaches only observers that explicitly opt in."""
        interrupt = KeyboardInterrupt()
        fn = MagicMock(side_effect=interrupt)
        exits: list[AttemptOutcome] = []
        backoff = MagicMock()
        sleep = MagicMock()
        after_attempt = MagicMock()

        template = RetryTemplate(
            policy=RetryPolicy(max_attempts=2, timing=RetryTiming(sleep=sleep)),
            on_fn_exit=FnExitObserver(callback=exits.append),
            backoff=backoff,
            after_attempt=after_attempt,
        )
        with self.assertRaises(KeyboardInterrupt):
            template.call_with_retries(fn)
        self.assertEqual([], exits)

        observer = FnExitObserver(callback=exits.append, exceptions=(KeyboardInterrupt,))
        with self.assertRaises(KeyboardInterrupt) as cm:
            template.call_with_retries(fn, on_fn_exit=observer)
        self.assertIs(interrupt, cm.exception)
        self.assertEqual([interrupt], [outcome.result for outcome in exits])
        self.assertEqual(2, fn.call_count)
        backoff.assert_not_called()
        sleep.assert_not_called()
        after_attempt.assert_not_called()

    def test_call_with_retries_termination_event_can_flip_between_checks(self) -> None:
        """Ensures termination_event can become set between two consecutive is_set() checks."""
        termination_event = MagicMock(spec=threading.Event)
        retry_policy = RetryPolicy(
            max_attempts=4,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=10,
            timing=RetryTiming.make_from(termination_event),
        )
        is_set_returns: list[bool] = []
        is_set_call_count: int = 0

        def is_set() -> bool:
            nonlocal is_set_call_count
            is_set_call_count += 1
            value = is_set_call_count >= 2
            is_set_returns.append(value)
            return value

        termination_event.is_set.side_effect = is_set
        calls: list[int] = []
        events: list[AttemptOutcome] = []

        def fn(attempt: Attempt) -> None:
            calls.append(attempt.number)
            raise RetryableError("fail") from ValueError("boom")

        def after_attempt(outcome: AttemptOutcome) -> None:
            events.append(outcome)

        with self.assertRaises(ValueError):
            call_with_retries(
                fn,
                policy=retry_policy,
                after_attempt=after_attempt,
                log=None,
            )

        self.assertEqual([1], calls)
        self.assertGreaterEqual(len(is_set_returns), 2)
        self.assertEqual([False, True], is_set_returns[:2])
        self.assertEqual(1, len(events))
        self.assertFalse(events[0].is_success)
        self.assertTrue(events[0].is_exhausted)
        self.assertTrue(events[0].is_terminated)

    def test_call_with_retries_can_terminate_after_after_attempt_before_continue(self) -> None:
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

        def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            raise RetryableError("fail") from ValueError("boom")

        def after_attempt(outcome: AttemptOutcome) -> None:
            nonlocal terminated
            events.append(outcome)
            if not outcome.is_final:
                terminated = True

        exits: list[AttemptOutcome] = []
        actual = call_with_retries(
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

    def test_full_jitter_backoff_uses_curr_max_when_min_equals_curr_max(self) -> None:
        """Ensures full-jitter uses curr_max_delay_nanos directly when min==curr (perf path)."""
        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0.001,
            initial_max_delay_secs=0.001,
            max_delay_secs=1,
            timeout_secs=10,
        )
        rng = MagicMock(spec=random.Random)
        rng.randint.side_effect = AssertionError("randint must not be called")
        calls: list[int] = []
        events: list[AttemptOutcome] = []

        def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            if attempt.number == 1:
                raise RetryableError("fail") from ValueError("boom")
            return "ok"

        def after_attempt(outcome: AttemptOutcome) -> None:
            events.append(outcome)

        mock_sleep = MagicMock()
        retry_policy = retry_policy.copy(timing=RetryTiming(sleep=mock_sleep, rng=lambda: rng))
        logconfig = RetryLogConfig()
        actual = call_with_retries(
            fn,
            policy=retry_policy.copy(logconfig=logconfig),
            after_attempt=after_attempt,
            log=None,
        )

        self.assertEqual("ok", actual)
        self.assertEqual([1, 2], calls)
        self.assertEqual(2, len(events))
        self.assertEqual(retry_policy.min_delay_nanos, retry_policy.initial_max_delay_nanos)
        self.assertFalse(events[0].is_success)
        self.assertEqual(1, events[0].attempt.number)
        self.assertEqual(retry_policy.initial_max_delay_nanos, events[0].sleep_nanos)
        self.assertTrue(events[1].is_success)
        self.assertEqual(2, events[1].attempt.number)
        self.assertEqual(0, events[1].sleep_nanos)
        mock_sleep.assert_called_once()
        self.assertEqual(retry_policy.initial_max_delay_nanos, mock_sleep.call_args.args[0])
        self.assertIs(events[0].attempt, mock_sleep.call_args.args[1])
        self.assertIs(logconfig, mock_sleep.call_args.args[1].policy.logconfig)
        rng.randint.assert_not_called()

    def test_thread_local_rng_is_cached_after_first_initialization(self) -> None:
        """Ensures _thread_local_rng caches its RNG so random.Random() is not called again in the same thread."""
        threadlocal = _THREAD_LOCAL_RNG
        original_rng = threadlocal.rng
        threadlocal.rng = None
        try:
            seen_rngs: list[random.Random] = []

            def backoff_strategy(context: BackoffContext) -> tuple[int, int]:
                seen_rngs.append(context.rng)
                return 0, context.curr_max_delay_nanos

            retry_policy = RetryPolicy(
                max_attempts=2,
                min_delay_secs=0,
                initial_max_delay_secs=1e-9,
                max_delay_secs=1e-9,
                timeout_secs=10,
            )

            sentinel_rng = MagicMock(spec=random.Random)

            def run_once() -> str:
                calls: list[int] = []

                def fn(attempt: Attempt) -> str:
                    calls.append(attempt.number)
                    if attempt.number == 1:
                        raise RetryableError("fail") from ValueError("boom")
                    return "ok"

                result = call_with_retries(fn, policy=retry_policy, backoff=backoff_strategy, log=None)
                self.assertEqual([1, 2], calls)
                return result

            with patch("bzfs_main.util.retry.random.Random", return_value=sentinel_rng) as mock_random:
                self.assertEqual("ok", run_once())
                self.assertEqual("ok", run_once())
            self.assertEqual(1, mock_random.call_count)
            self.assertEqual([sentinel_rng, sentinel_rng], seen_rngs)
        finally:
            threadlocal.rng = original_rng

    def test_repr_eq_hash(self) -> None:
        """Validates Attempt/AttemptOutcome semantics for __repr__, __eq__, __ne__  and __hash__."""
        attempt_a = Attempt(
            number=1,
            call_start_time_nanos=123,
            before_attempt_start_time_nanos=123,
            attempt_start_time_nanos=123,
            idle_nanos=0,
            policy=RetryPolicy(max_attempts=2),
            log=None,
            call_context=None,
        )
        attempt_b = Attempt(
            number=1,
            call_start_time_nanos=123,
            before_attempt_start_time_nanos=123,
            attempt_start_time_nanos=123,
            idle_nanos=0,
            policy=RetryPolicy(max_attempts=1000),
            log=MagicMock(spec=Logger),
            call_context=None,
        )
        attempt_c = Attempt(
            number=2,
            call_start_time_nanos=123,
            before_attempt_start_time_nanos=123,
            attempt_start_time_nanos=123,
            idle_nanos=0,
            policy=RetryPolicy(max_attempts=2),
            log=None,
            call_context=None,
        )

        attempt_repr = repr(attempt_a)
        self.assertIn("Attempt(", attempt_repr)
        self.assertNotIn("policy", attempt_repr)
        self.assertNotIn("logconfig", attempt_repr)
        self.assertEqual(attempt_a, attempt_a)
        self.assertFalse(attempt_a != attempt_a)
        attempt_copy = attempt_a.copy()
        self.assertFalse(attempt_a == attempt_copy)
        self.assertNotEqual(attempt_a, attempt_copy)
        self.assertNotEqual(attempt_copy, attempt_a)
        self.assertNotEqual(attempt_a, attempt_b)
        self.assertNotEqual(attempt_a, attempt_c)
        self.assertEqual(3, len({attempt_a, attempt_b, attempt_c}))
        self.assertNotEqual(attempt_a, object())
        self.assertFalse(attempt_a == (attempt_a.number, attempt_a.call_start_time_nanos))

        outcome_a = AttemptOutcome(
            attempt=attempt_a,
            is_success=False,
            is_exhausted=False,
            is_terminated=False,
            giveup_reason=None,
            elapsed_nanos=5,
            sleep_nanos=7,
            result="boom",
        )
        outcome_b = outcome_a.copy(result="different")
        outcome_c = outcome_a.copy(sleep_nanos=8)
        outcome_d = outcome_a.copy(attempt=attempt_b)

        outcome_repr = repr(outcome_a)
        self.assertIn("AttemptOutcome(attempt=Attempt(", outcome_repr)
        self.assertNotIn("result", outcome_repr)
        self.assertNotIn("log", outcome_repr)
        self.assertEqual(outcome_a, outcome_a)
        self.assertFalse(outcome_a != outcome_a)
        outcome_copy = outcome_a.copy()
        self.assertFalse(outcome_a == outcome_copy)
        self.assertNotEqual(outcome_a, outcome_copy)
        self.assertNotEqual(outcome_copy, outcome_a)
        self.assertNotEqual(outcome_a, outcome_b)
        self.assertNotEqual(outcome_a, outcome_c)
        self.assertNotEqual(outcome_a, outcome_d)
        self.assertEqual(4, len({outcome_a, outcome_b, outcome_c, outcome_d}))
        self.assertNotEqual(outcome_a, object())
        self.assertFalse(outcome_a == (outcome_a.attempt, outcome_a.elapsed_nanos, outcome_a.sleep_nanos))

    def test_multi_after_attempt_can_be_passed_as_after_attempt(self) -> None:
        """Ensures multi_after_attempt() composes multiple after_attempt handlers for call_with_retries()."""
        retry_policy = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
        )
        after_attempt1: list[bool] = []
        after_attempt2: list[bool] = []
        calls: list[int] = []

        def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            if attempt.number == 1:
                raise RetryableError("fail", retry_immediately_once=True) from ValueError("boom")
            return "ok"

        def handler1(outcome: AttemptOutcome) -> None:
            after_attempt1.append(outcome.is_success)

        def handler2(outcome: AttemptOutcome) -> None:
            after_attempt2.append(outcome.is_success)

        self.assertEqual(
            "ok",
            call_with_retries(
                fn,
                policy=retry_policy,
                after_attempt=multi_after_attempt([handler1, handler2]),
                log=None,
            ),
        )
        self.assertEqual([1, 2], calls)
        self.assertEqual([False, True], after_attempt1)
        self.assertEqual([False, True], after_attempt2)

    def test_multi_after_attempt_returns_default_handler(self) -> None:
        """Ensures multi_after_attempt() returns after_attempt_log_failure without wrapper overhead."""
        self.assertIs(after_attempt_log_failure, multi_after_attempt([after_attempt_log_failure]))

    def test_any_giveup(self) -> None:
        attempt = Attempt(
            number=1,
            call_start_time_nanos=1,
            before_attempt_start_time_nanos=1,
            attempt_start_time_nanos=1,
            idle_nanos=0,
            policy=RetryPolicy(max_attempts=1),
            log=None,
            call_context=None,
        )
        outcome = AttemptOutcome(
            attempt=attempt,
            is_success=False,
            is_exhausted=False,
            is_terminated=False,
            giveup_reason=None,
            elapsed_nanos=0,
            sleep_nanos=0,
            result=RetryableError("boom"),
        )

        self.assertIs(no_giveup, any_giveup([no_giveup]))

        handler1 = MagicMock(return_value="first reason")
        handler2 = MagicMock(side_effect=AssertionError("Must short-circuit"))
        giveup = any_giveup([handler1, handler2])
        self.assertEqual("first reason", giveup(outcome))
        handler1.assert_called_once_with(outcome)
        handler2.assert_not_called()

        handler3 = MagicMock(return_value=None)
        handler4 = MagicMock(return_value="second reason")
        giveup = any_giveup([handler3, handler4])
        self.assertEqual("second reason", giveup(outcome))
        handler3.assert_called_once_with(outcome)
        handler4.assert_called_once_with(outcome)

        giveup = any_giveup([])
        self.assertIsNone(giveup(outcome))

        giveup = any_giveup([lambda _outcome: None, lambda _outcome: None])
        self.assertIsNone(giveup(outcome))

        giveup = any_giveup([lambda _outcome: "", lambda _outcome: "Must short-circuit"])
        self.assertEqual("", giveup(outcome))

    def test_all_giveup(self) -> None:
        attempt = Attempt(
            number=1,
            call_start_time_nanos=0,
            before_attempt_start_time_nanos=0,
            attempt_start_time_nanos=0,
            idle_nanos=0,
            policy=RetryPolicy(max_attempts=1),
            log=None,
            call_context=None,
        )
        outcome = AttemptOutcome(
            attempt=attempt,
            is_success=False,
            is_exhausted=False,
            is_terminated=False,
            giveup_reason=None,
            elapsed_nanos=0,
            sleep_nanos=0,
            result=RetryableError("fail"),
        )

        giveup = all_giveup([no_giveup])
        self.assertIs(no_giveup, giveup)

        giveup = all_giveup([])
        self.assertIsNone(giveup(outcome))

        calls: list[str] = []

        def handler_returns_none(_outcome: AttemptOutcome) -> object | None:
            calls.append("h1")
            return None

        handler2 = MagicMock(side_effect=AssertionError("handler2 must not be called"))
        giveup = all_giveup([handler_returns_none, handler2])
        self.assertIsNone(giveup(outcome))
        self.assertEqual(["h1"], calls)

        calls = []

        def handler_returns_r1_then_continue(_outcome: AttemptOutcome) -> object | None:
            calls.append("h1")
            return "r1"

        def handler_returns_none_then_stop(_outcome: AttemptOutcome) -> object | None:
            calls.append("h2")
            return None

        handler3 = MagicMock(side_effect=AssertionError("handler3 must not be called"))
        giveup = all_giveup([handler_returns_r1_then_continue, handler_returns_none_then_stop, handler3])
        self.assertIsNone(giveup(outcome))
        self.assertEqual(["h1", "h2"], calls)

        calls = []

        def handler_returns_r1(_outcome: AttemptOutcome) -> object | None:
            calls.append("h1")
            return "r1"

        def handler_returns_r2(_outcome: AttemptOutcome) -> object | None:
            calls.append("h2")
            return "r2"

        giveup = all_giveup([handler_returns_r1, handler_returns_r2])
        self.assertEqual("r2", giveup(outcome))
        self.assertEqual(["h1", "h2"], calls)

    def test_backoff_context_repr_eq_hash(self) -> None:
        """Validates BackoffContext semantics for __repr__, __eq__, __ne__ and __hash__."""
        attempt = Attempt(
            number=1,
            call_start_time_nanos=123,
            before_attempt_start_time_nanos=123,
            attempt_start_time_nanos=123,
            idle_nanos=0,
            policy=RetryPolicy(max_attempts=2),
            log=None,
            call_context=None,
        )
        err = RetryableError("boom")
        rng = random.Random(0)

        context_a = BackoffContext(attempt, 123, rng, 5, err)
        context_b = context_a.copy(elapsed_nanos=6)
        context_c = BackoffContext(attempt, 123, rng, 5, err)

        expected = (
            "BackoffContext(attempt=Attempt(number=1, call_start_time_nanos=123, before_attempt_start_time_nanos=123, "
            "attempt_start_time_nanos=123, idle_nanos=0), "
            "curr_max_delay_nanos=123, elapsed_nanos=5)"
        )
        self.assertEqual(expected, str(context_a))

        self.assertTrue(context_a is context_a)
        self.assertTrue(context_a == context_a)
        self.assertFalse(context_a != context_a)
        context_copy = context_a.copy()
        self.assertFalse(context_a == context_copy)
        self.assertNotEqual(context_a, context_copy)
        self.assertNotEqual(context_copy, context_a)
        self.assertFalse(context_a == context_b)
        self.assertFalse(context_a == context_c)
        self.assertNotEqual(context_a, context_b)
        self.assertNotEqual(context_a, context_c)
        self.assertEqual(3, len({context_a, context_b, context_c}))
        self.assertNotEqual(context_a, object())
        self.assertFalse(context_a == (context_a.attempt, context_a.curr_max_delay_nanos, context_a.elapsed_nanos))
        self.assertEqual(object.__hash__(context_a), hash(context_a))


#############################################################################
class TestRetryPolicyCopy(unittest.TestCase):
    def test_copy_returns_distinct_but_equal_policy(self) -> None:
        """Ensures copy() returns a new RetryPolicy instance with identical field values when no overrides are given."""
        original = RetryPolicy(max_attempts=2, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=0, timeout_secs=1)
        copied = original.copy()

        self.assertIsNot(original, copied)
        self.assertEqual(original, copied)

    def test_copy_overrides_selected_fields(self) -> None:
        """Ensures copy() correctly overrides selected fields while preserving others."""
        original = RetryPolicy(
            max_attempts=2,
            min_delay_secs=0,
            initial_max_delay_secs=0,
            max_delay_secs=0,
            timeout_secs=1,
            exponential_base=2,
        )

        copied = original.copy(max_attempts=3, timeout_secs=3)

        self.assertIsNot(original, copied)
        self.assertEqual(2, original.max_attempts)
        self.assertEqual(3, copied.max_attempts)
        self.assertEqual(1, original.timeout_secs)
        self.assertEqual(3, copied.timeout_secs)
        self.assertEqual(1_000_000_000, original.timeout_nanos)
        self.assertEqual(3_000_000_000, copied.timeout_nanos)
        self.assertEqual(original.exponential_base, copied.exponential_base)

    def test_copy_disallows_overriding_derived_values(self) -> None:
        """Ensures derived nano fields cannot be overridden via copy()."""
        original = RetryPolicy(max_attempts=2, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=0, timeout_secs=1)
        # Python <= 3.12 raises ValueError; >= 3.13 raises TypeError.
        with self.assertRaises((TypeError, ValueError)):
            original.copy(timeout_nanos=123)


#############################################################################
class TestRetryLogConfigCopy(unittest.TestCase):
    def test_copy_returns_distinct_but_equal_logconfig(self) -> None:
        """Ensures copy() returns a new RetryLogConfig instance with identical field values when no overrides are given."""
        logconfig = RetryLogConfig()
        copied_logconfig = logconfig.copy()

        self.assertIsNot(logconfig, copied_logconfig)
        self.assertEqual(logconfig, copied_logconfig)

    def test_copy_overrides_selected_fields(self) -> None:
        """Ensures copy() correctly overrides selected fields while preserving others."""
        logconfig = RetryLogConfig(
            display_msg="Retrying",
            dots=" ...",
            format_msg=lambda outcome: outcome.attempt.policy.logconfig.display_msg,
            format_duration=lambda nanos: f"{nanos}ns",
            info_loglevel=logging.INFO,
            warning_loglevel=logging.WARNING,
            exc_info=False,
            stack_info=False,
            extra={"foo": "bar"},
        )

        copied_logconfig = logconfig.copy(
            display_msg="Copy",
            info_loglevel=logging.DEBUG,
            warning_loglevel=logging.ERROR,
            exc_info=True,
            stack_info=True,
            extra={"baz": 1},
        )

        self.assertIsNot(logconfig, copied_logconfig)
        self.assertEqual("Copy", copied_logconfig.display_msg)
        self.assertEqual(" ...", copied_logconfig.dots)
        self.assertEqual(logging.DEBUG, copied_logconfig.info_loglevel)
        self.assertEqual(logging.ERROR, copied_logconfig.warning_loglevel)
        self.assertTrue(copied_logconfig.exc_info)
        self.assertTrue(copied_logconfig.stack_info)
        self.assertEqual({"baz": 1}, copied_logconfig.extra)

    def test_repr_hides_extra_and_context(self) -> None:
        """Ensures dataclass repr does not leak potentially sensitive context."""
        logconfig = RetryLogConfig(extra={"secret": "x"}, context={"token": "y"})
        text = repr(logconfig)
        self.assertIn("RetryLogConfig(", text)
        self.assertNotIn("extra=", text)
        self.assertNotIn("context=", text)


#############################################################################
class TestRetryTemplateCopy(unittest.TestCase):
    def test_copy_returns_distinct_but_equal_template(self) -> None:
        """Ensures copy() returns a new RetryTemplate instance with identical field values when no overrides are given."""
        original: RetryTemplate = RetryTemplate()
        copied = original.copy()

        self.assertIsNot(original, copied)
        self.assertEqual(original, copied)

    def test_copy_overrides_selected_fields(self) -> None:
        """Ensures copy() correctly overrides selected fields while preserving others."""
        original_policy = RetryPolicy(max_attempts=2)
        original_logconfig = RetryLogConfig(display_msg="orig")

        def giveup(outcome: AttemptOutcome) -> object | None:
            return "circuit breaker triggered"

        def after_attempt(outcome: AttemptOutcome) -> None:
            _ = outcome.giveup_reason

        log = MagicMock(spec=Logger)
        original: RetryTemplate = RetryTemplate(
            policy=original_policy.copy(logconfig=original_logconfig),
            giveup=giveup,
            after_attempt=after_attempt,
            log=log,
        )

        new_policy = RetryPolicy(max_attempts=3)
        new_logconfig = RetryLogConfig(display_msg="copy")
        copied = original.copy(policy=new_policy.copy(logconfig=new_logconfig))

        self.assertIsNot(original, copied)
        self.assertEqual(2, original.policy.max_attempts)
        self.assertEqual(3, copied.policy.max_attempts)
        self.assertEqual("orig", original.policy.logconfig.display_msg)
        self.assertEqual("copy", copied.policy.logconfig.display_msg)
        self.assertIs(original.giveup, copied.giveup)
        self.assertIs(original.after_attempt, copied.after_attempt)
        self.assertIs(original.log, copied.log)


#############################################################################
class TestRetryTemplateCall(unittest.TestCase):
    def test_on_fn_exit_exception_filter_and_override(self) -> None:
        """A per-call filter selects subclasses independently of the template's after_attempt callback."""
        default: list[AttemptOutcome] = []
        selected: list[AttemptOutcome] = []
        attempts: list[AttemptOutcome] = []
        denied = PermissionError("denied")
        invalid = ValueError("invalid")
        other = TypeError()
        template = RetryTemplate(
            policy=RetryPolicy(max_attempts=2, max_delay_secs=0),
            on_fn_exit=FnExitObserver(callback=default.append),
            after_attempt=attempts.append,
        )
        for error, exceptions in ((denied, (OSError,)), (invalid, (OSError,)), (other, ())):
            fn = MagicMock(side_effect=error)
            observer = FnExitObserver(callback=selected.append, exceptions=exceptions)
            with self.assertRaises(type(error)) as cm:
                template.call_with_retries(fn, on_fn_exit=observer)
            self.assertIs(error, cm.exception)
            fn.assert_called_once()
        with self.assertRaises(ValueError):
            template.call_with_retries(MagicMock(side_effect=invalid))
        template.call_with_retries(MagicMock(return_value="ok"))
        self.assertEqual([denied], [outcome.result for outcome in selected])
        self.assertEqual([denied, invalid, other, invalid, "ok"], [outcome.result for outcome in attempts])
        self.assertIs(selected[0], attempts[0])
        self.assertFalse(selected[0].is_exhausted)
        self.assertIsNone(selected[0].giveup_reason)
        self.assertEqual([(False, invalid), (True, "ok")], [(outcome.is_success, outcome.result) for outcome in default])

    def test_call_context(self) -> None:
        """Checks that the operation name survives a retry and overrides apply to just one call."""
        seen: list[object] = []

        def fn(attempt: Attempt) -> object:
            if attempt.number == 1:
                raise RetryableError("transient")
            return attempt.call_context

        template = RetryTemplate(
            policy=RetryPolicy(max_attempts=2, max_delay_secs=0),
            call_context="replicate",
            after_attempt=lambda outcome: seen.append(outcome.attempt.call_context),
        )
        self.assertEqual("snapshot", template.call_with_retries(fn, call_context="snapshot"))
        self.assertEqual(["snapshot", "snapshot"], seen)
        self.assertIsNone(template.call_with_retries(fn, call_context=None))
        self.assertIs(False, template.call_with_retries(fn, call_context=False))
        self.assertEqual("replicate", template.call_with_retries(fn))

    def test_log_override(self) -> None:
        """A caller can replace or clear the logger without changing the template for subsequent calls."""
        template_log = MagicMock(spec=Logger)
        override = MagicMock(spec=Logger)
        template = RetryTemplate(log=template_log)

        def fn(attempt: Attempt) -> Logger | None:
            return attempt.log

        self.assertIs(override, template.call_with_retries(fn, log=override))
        self.assertIsNone(template.call_with_retries(fn, log=None))
        self.assertIs(template_log, template.call_with_retries(fn))

    def test_reuse_template_across_result_types(self) -> None:
        """A partial binds a deferred operation while the template remains reusable for other result types."""
        calls: list[int] = []

        def fn(attempt: Attempt) -> str:
            calls.append(attempt.number)
            if attempt.number == 1:
                raise RetryableError("transient")
            return "ok"

        retry_policy = RetryPolicy(
            max_attempts=2, min_delay_secs=0, initial_max_delay_secs=0, max_delay_secs=0, timeout_secs=1
        )
        after_attempts: list[bool] = []

        def after_attempt(outcome: AttemptOutcome) -> None:
            after_attempts.append(outcome.is_success)

        template = RetryTemplate(policy=retry_policy, after_attempt=after_attempt)
        run: Callable[[], str] = functools.partial(template.call_with_retries, fn)

        self.assertEqual([], calls)
        self.assertEqual("ok", run())
        self.assertEqual([1, 2], calls)
        self.assertEqual([False, True], after_attempts)

        count: int = template.call_with_retries(lambda attempt: attempt.number, policy=None)
        self.assertEqual(1, count)
        self.assertIsNone(template.call_with_retries(lambda attempt: attempt.log, policy=retry_policy))


#############################################################################
class TestRetryTemplateWraps(unittest.TestCase):
    def test_wraps_sync_function_retries_and_passes_args(self) -> None:
        calls: list[tuple[int, int]] = []
        retry_count = 0

        def fn(x: int) -> int:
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
        template: RetryTemplate = RetryTemplate(policy=retry_policy, log=None)
        wrapped: Callable[[int], int] = template.wraps(fn)

        actual: int = wrapped(5)
        self.assertEqual(10, actual)
        self.assertEqual([(0, 5), (1, 5)], calls)

    def test_wraps_sync_callable_object_retries_and_passes_args(self) -> None:
        """Ensures wraps() handles sync callable objects with __call__()."""
        calls: list[tuple[int, int]] = []

        class MySyncCallable:
            """Sync callable that fails once, then succeeds."""

            retry_count = 0

            def __call__(self, x: int) -> int:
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
        template: RetryTemplate = RetryTemplate(policy=retry_policy, log=None)
        wrapped: Callable[[int], int] = template.wraps(MySyncCallable())

        actual: int = wrapped(5)
        self.assertEqual(10, actual)
        self.assertEqual([(0, 5), (1, 5)], calls)


#############################################################################
class TestAttemptOutcomeCopy(unittest.TestCase):
    def test_copy_overrides_selected_fields(self) -> None:
        """Ensures copy() correctly overrides selected fields while preserving others."""
        original_log = MagicMock(spec=Logger)
        original_attempt = Attempt(
            number=1,
            call_start_time_nanos=100,
            before_attempt_start_time_nanos=100,
            attempt_start_time_nanos=100,
            idle_nanos=0,
            policy=RetryPolicy(max_attempts=2),
            log=original_log,
            call_context=None,
        )
        original = AttemptOutcome(
            attempt=original_attempt,
            is_success=False,
            is_exhausted=False,
            is_terminated=False,
            giveup_reason=None,
            elapsed_nanos=123,
            sleep_nanos=456,
            result=RetryableError("result"),
        )

        copied_attempt = Attempt(
            number=2,
            call_start_time_nanos=200,
            before_attempt_start_time_nanos=200,
            attempt_start_time_nanos=200,
            idle_nanos=0,
            policy=RetryPolicy(max_attempts=3),
            log=None,
            call_context=None,
        )
        copied = original.copy(
            attempt=copied_attempt,
            is_success=True,
            is_exhausted=True,
            is_terminated=True,
            giveup_reason="done",
            elapsed_nanos=999,
            sleep_nanos=0,
            result=object(),
        )

        self.assertIsNot(original, copied)
        self.assertIs(original_attempt, original.attempt)
        self.assertEqual(2, original_attempt.copy(number=2).number)
        self.assertEqual(1, original_attempt.number)
        self.assertFalse(original.is_success)
        self.assertFalse(original.is_exhausted)
        self.assertFalse(original.is_terminated)
        self.assertIsNone(original.giveup_reason)
        self.assertEqual(123, original.elapsed_nanos)
        self.assertEqual(456, original.sleep_nanos)
        self.assertIs(original_log, original.attempt.log)

        self.assertIs(copied_attempt, copied.attempt)
        self.assertTrue(copied.is_success)
        self.assertTrue(copied.is_exhausted)
        self.assertTrue(copied.is_terminated)
        self.assertEqual("done", copied.giveup_reason)
        self.assertEqual(999, copied.elapsed_nanos)
        self.assertEqual(0, copied.sleep_nanos)
        self.assertIsNone(copied.attempt.log)

    def test_attempt_elapsed_nanos(self) -> None:
        """Computes per-attempt duration as attempt_end - attempt_start using nanosecond timestamps."""
        attempt = Attempt(
            number=1,
            call_start_time_nanos=100,
            before_attempt_start_time_nanos=150,
            attempt_start_time_nanos=150,
            idle_nanos=0,
            policy=RetryPolicy(max_attempts=1),
            log=None,
            call_context=None,
        )
        outcome = AttemptOutcome(
            attempt=attempt,
            is_success=True,
            is_exhausted=False,
            is_terminated=False,
            giveup_reason=None,
            elapsed_nanos=200,
            sleep_nanos=0,
            result=object(),
        )
        self.assertEqual(150, outcome.attempt_elapsed_nanos())
