import random
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from iot_retry import (
    CircuitBreaker,
    CircuitOpenError,
    RetryError,
    RetryPolicy,
    TokenBucket,
    call_with_retry,
)


class FakeClock:
    def __init__(self, start=0.0):
        self.now = start

    def __call__(self):
        return self.now

    def sleep(self, seconds):
        self.now += seconds


# --- RetryPolicy -----------------------------------------------------------


def test_policy_rejects_bad_values():
    with pytest.raises(ValueError):
        RetryPolicy(max_attempts=0)
    with pytest.raises(ValueError):
        RetryPolicy(base_delay=1.0, max_delay=0.5)
    with pytest.raises(ValueError):
        RetryPolicy(jitter=1.5)
    with pytest.raises(ValueError):
        RetryPolicy(multiplier=0.5)


def test_delay_grows_and_caps():
    policy = RetryPolicy(max_attempts=6, base_delay=0.5, max_delay=4.0, jitter=0.0)
    delays = [policy.delay_for(i) for i in range(1, 6)]
    assert delays == [0.5, 1.0, 2.0, 4.0, 4.0]


def test_full_jitter_stays_within_bounds():
    policy = RetryPolicy(base_delay=2.0, max_delay=2.0, jitter=1.0)
    rng = random.Random(7)
    values = [policy.delay_for(1, rng) for _ in range(200)]
    assert all(0.0 <= v <= 2.0 for v in values)
    assert max(values) > 1.5
    assert min(values) < 0.5


def test_delays_lists_every_retry():
    policy = RetryPolicy(max_attempts=4, base_delay=1.0, jitter=0.0)
    assert policy.delays() == (1.0, 2.0, 4.0)


# --- call_with_retry -------------------------------------------------------


def test_succeeds_after_transient_failures():
    clock = FakeClock()
    calls = []

    def flaky():
        calls.append(1)
        if len(calls) < 3:
            raise OSError("link dropped")
        return "ok"

    policy = RetryPolicy(max_attempts=5, base_delay=0.5, jitter=0.0)
    result = call_with_retry(flaky, policy, sleep=clock.sleep, clock=clock)
    assert result == "ok"
    assert len(calls) == 3
    assert clock.now == pytest.approx(0.5 + 1.0)


def test_exhausted_attempts_raise_retry_error():
    clock = FakeClock()
    policy = RetryPolicy(max_attempts=3, base_delay=1.0, jitter=0.0)

    def always_fails():
        raise OSError("still down")

    with pytest.raises(RetryError) as info:
        call_with_retry(always_fails, policy, sleep=clock.sleep, clock=clock)
    assert info.value.attempts == 3
    assert isinstance(info.value.last_exception, OSError)


def test_unlisted_exception_propagates_unchanged():
    clock = FakeClock()
    policy = RetryPolicy(max_attempts=5, retry_on=(OSError,))

    def bad_payload():
        raise ValueError("malformed frame")

    with pytest.raises(ValueError):
        call_with_retry(bad_payload, policy, sleep=clock.sleep, clock=clock)
    assert clock.now == 0.0


def test_on_retry_reports_attempt_delay_and_error():
    clock = FakeClock()
    seen = []
    policy = RetryPolicy(max_attempts=3, base_delay=2.0, jitter=0.0)
    calls = []

    def flaky():
        calls.append(1)
        if len(calls) == 1:
            raise OSError("first")
        return "done"

    call_with_retry(
        flaky,
        policy,
        sleep=clock.sleep,
        clock=clock,
        on_retry=lambda attempt, delay, exc: seen.append((attempt, delay, str(exc))),
    )
    assert seen == [(1, 2.0, "first")]


def test_max_elapsed_stops_before_a_long_sleep():
    clock = FakeClock()
    policy = RetryPolicy(max_attempts=10, base_delay=3.0, jitter=0.0, max_elapsed=5.0)

    def always_fails():
        raise OSError("down")

    with pytest.raises(RetryError) as info:
        call_with_retry(always_fails, policy, sleep=clock.sleep, clock=clock)
    # 3 s sleep fits, the next one (6 s) would cross the 5 s budget.
    assert info.value.attempts == 2
    assert clock.now == pytest.approx(3.0)


# --- CircuitBreaker --------------------------------------------------------


def test_breaker_opens_after_threshold_and_rejects():
    clock = FakeClock()
    breaker = CircuitBreaker(failure_threshold=3, recovery_timeout=10.0, clock=clock)

    def failing():
        raise OSError("down")

    for _ in range(3):
        with pytest.raises(OSError):
            breaker.call(failing)
    assert breaker.state == CircuitBreaker.OPEN

    with pytest.raises(CircuitOpenError):
        breaker.call(lambda: "never runs")
    assert breaker.total_rejections == 1


def test_breaker_half_opens_then_closes_on_success():
    clock = FakeClock()
    breaker = CircuitBreaker(failure_threshold=2, recovery_timeout=10.0, clock=clock)

    def failing():
        raise OSError("down")

    for _ in range(2):
        with pytest.raises(OSError):
            breaker.call(failing)
    assert breaker.state == CircuitBreaker.OPEN

    clock.sleep(10.0)
    assert breaker.allow() is True
    assert breaker.state == CircuitBreaker.HALF_OPEN

    breaker.record_success()
    assert breaker.state == CircuitBreaker.CLOSED
    assert breaker.call(lambda: "ok") == "ok"


def test_failed_probe_reopens_the_circuit():
    clock = FakeClock()
    breaker = CircuitBreaker(failure_threshold=2, recovery_timeout=5.0, clock=clock)
    for _ in range(2):
        breaker.record_failure()
    assert breaker.state == CircuitBreaker.OPEN

    clock.sleep(5.0)
    assert breaker.allow() is True
    breaker.record_failure()
    assert breaker.state == CircuitBreaker.OPEN
    assert breaker.allow() is False


def test_half_open_limits_probe_calls():
    clock = FakeClock()
    breaker = CircuitBreaker(
        failure_threshold=1, recovery_timeout=1.0, half_open_max_calls=1, clock=clock
    )
    breaker.record_failure()
    clock.sleep(1.0)
    assert breaker.allow() is True
    assert breaker.allow() is False


# --- TokenBucket -----------------------------------------------------------


def test_bucket_starts_full_and_drains():
    clock = FakeClock()
    bucket = TokenBucket(rate=2.0, capacity=5.0, clock=clock)
    assert bucket.tokens == 5.0
    for _ in range(5):
        assert bucket.allow() is True
    assert bucket.allow() is False


def test_bucket_refills_at_rate():
    clock = FakeClock()
    bucket = TokenBucket(rate=2.0, capacity=5.0, clock=clock)
    for _ in range(5):
        bucket.allow()
    clock.sleep(0.5)
    assert bucket.allow() is True
    clock.sleep(0.5)
    assert bucket.allow() is True
    assert bucket.allow() is False


def test_bucket_refill_never_exceeds_capacity():
    clock = FakeClock()
    bucket = TokenBucket(rate=10.0, capacity=3.0, clock=clock)
    clock.sleep(60.0)
    assert bucket.allow(3.0) is True
    assert bucket.allow() is False


def test_time_until_reports_wait():
    clock = FakeClock()
    bucket = TokenBucket(rate=2.0, capacity=2.0, clock=clock)
    bucket.allow(2.0)
    assert bucket.time_until(1.0) == pytest.approx(0.5)
    clock.sleep(0.5)
    assert bucket.time_until(1.0) == 0.0


def test_bucket_rejects_oversized_request():
    bucket = TokenBucket(rate=1.0, capacity=2.0)
    with pytest.raises(ValueError):
        bucket.allow(3.0)
