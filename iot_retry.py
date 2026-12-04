"""Retry, backoff, circuit breaking and rate limiting for IoT clients.

The module is dependency free. The clock and the sleep function are passed in,
so retry timing can be tested without real waiting.

Composition that works well for a device talking to a broker over a flaky link:

    breaker = CircuitBreaker(failure_threshold=5, recovery_timeout=30.0)
    policy = RetryPolicy(max_attempts=4, base_delay=0.5, max_delay=8.0)

    breaker.call(lambda: call_with_retry(publish_once, policy))

The retry loop runs inside the breaker, so the breaker counts whole operations,
not individual attempts.
"""

from __future__ import annotations

import random
import time
from dataclasses import dataclass
from typing import Callable, Optional, Tuple, Type

__all__ = [
    "RetryPolicy",
    "RetryError",
    "CircuitBreaker",
    "CircuitOpenError",
    "TokenBucket",
    "call_with_retry",
]


class RetryError(Exception):
    """Raised when an operation still fails after its last allowed attempt."""

    def __init__(self, attempts: int, last_exception: BaseException) -> None:
        self.attempts = attempts
        self.last_exception = last_exception
        super().__init__(
            "operation failed after {} attempt(s): {!r}".format(attempts, last_exception)
        )


class CircuitOpenError(Exception):
    """Raised when a call is rejected because the circuit is open."""


@dataclass(frozen=True)
class RetryPolicy:
    """Delay schedule and retry rules for one operation.

    attempt_delays are 1-based: delay_for(1) is the pause after the first
    failure, before the second attempt.
    """

    max_attempts: int = 4
    base_delay: float = 0.5
    max_delay: float = 30.0
    multiplier: float = 2.0
    # jitter is the fraction of the computed delay that is randomized.
    # 1.0 gives full jitter (uniform between 0 and the delay), 0.0 gives none.
    jitter: float = 1.0
    # Exceptions that are worth retrying. Anything else propagates unchanged.
    retry_on: Tuple[Type[BaseException], ...] = (OSError,)
    # Optional wall-clock budget for the whole operation, in seconds.
    max_elapsed: Optional[float] = None

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("max_attempts must be at least 1")
        if self.base_delay < 0:
            raise ValueError("base_delay must not be negative")
        if self.max_delay < self.base_delay:
            raise ValueError("max_delay must be greater than or equal to base_delay")
        if self.multiplier < 1:
            raise ValueError("multiplier must be at least 1")
        if not 0.0 <= self.jitter <= 1.0:
            raise ValueError("jitter must be between 0.0 and 1.0")
        if not self.retry_on:
            raise ValueError("retry_on must list at least one exception type")

    def should_retry(self, exc: BaseException) -> bool:
        return isinstance(exc, self.retry_on)

    def delay_for(self, attempt: int, rng: Optional[random.Random] = None) -> float:
        """Delay in seconds before retry number ``attempt`` (1-based)."""
        if attempt < 1:
            raise ValueError("attempt is 1-based")
        raw = self.base_delay * (self.multiplier ** (attempt - 1))
        raw = min(raw, self.max_delay)
        if self.jitter == 0.0:
            return raw
        source = rng if rng is not None else random
        low = raw * (1.0 - self.jitter)
        return low + (raw - low) * source.random()

    def delays(self, rng: Optional[random.Random] = None) -> Tuple[float, ...]:
        """Every delay this policy can sleep, in order."""
        return tuple(self.delay_for(i, rng) for i in range(1, self.max_attempts))


def call_with_retry(
    fn: Callable[[], object],
    policy: Optional[RetryPolicy] = None,
    *,
    sleep: Callable[[float], None] = time.sleep,
    rng: Optional[random.Random] = None,
    on_retry: Optional[Callable[[int, float, BaseException], None]] = None,
    clock: Callable[[], float] = time.monotonic,
):
    """Call ``fn`` until it returns, retrying according to ``policy``.

    Exceptions the policy does not cover are re-raised immediately. When the
    attempts or the time budget run out, RetryError carries the attempt count
    and the last exception.
    """
    policy = policy or RetryPolicy()
    source = rng if rng is not None else random.Random()
    started = clock()
    attempt = 0
    while True:
        attempt += 1
        try:
            return fn()
        except Exception as exc:
            if not policy.should_retry(exc):
                raise
            if attempt >= policy.max_attempts:
                raise RetryError(attempt, exc) from exc
            delay = policy.delay_for(attempt, source)
            if policy.max_elapsed is not None:
                remaining = policy.max_elapsed - (clock() - started)
                if remaining <= 0.0 or delay > remaining:
                    raise RetryError(attempt, exc) from exc
            if on_retry is not None:
                on_retry(attempt, delay, exc)
            sleep(delay)


class CircuitBreaker:
    """Stop hammering a dependency that is clearly down.

    closed -> open after ``failure_threshold`` consecutive failures.
    open -> half_open once ``recovery_timeout`` seconds have passed.
    half_open -> closed on a successful probe, open again on a failed one.
    """

    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"

    def __init__(
        self,
        failure_threshold: int = 5,
        recovery_timeout: float = 30.0,
        half_open_max_calls: int = 1,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be at least 1")
        if recovery_timeout < 0:
            raise ValueError("recovery_timeout must not be negative")
        if half_open_max_calls < 1:
            raise ValueError("half_open_max_calls must be at least 1")
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.half_open_max_calls = half_open_max_calls
        self._clock = clock
        self._state = self.CLOSED
        self._failures = 0
        self._opened_at = 0.0
        self._half_open_calls = 0
        self.total_successes = 0
        self.total_failures = 0
        self.total_rejections = 0

    @property
    def state(self) -> str:
        return self._state

    def _now(self, now: Optional[float]) -> float:
        return self._clock() if now is None else now

    def _maybe_half_open(self, now: float) -> None:
        if self._state == self.OPEN and now - self._opened_at >= self.recovery_timeout:
            self._state = self.HALF_OPEN
            self._half_open_calls = 0

    def allow(self, now: Optional[float] = None) -> bool:
        """True when a call may go through, and count it if it is a probe."""
        moment = self._now(now)
        self._maybe_half_open(moment)
        if self._state == self.CLOSED:
            return True
        if self._state == self.OPEN:
            self.total_rejections += 1
            return False
        if self._half_open_calls < self.half_open_max_calls:
            self._half_open_calls += 1
            return True
        self.total_rejections += 1
        return False

    def record_success(self, now: Optional[float] = None) -> None:
        self.total_successes += 1
        self._failures = 0
        self._half_open_calls = 0
        self._state = self.CLOSED

    def record_failure(self, now: Optional[float] = None) -> None:
        moment = self._now(now)
        self.total_failures += 1
        if self._state == self.HALF_OPEN:
            self._trip(moment)
            return
        self._failures += 1
        if self._failures >= self.failure_threshold:
            self._trip(moment)

    def _trip(self, now: float) -> None:
        self._state = self.OPEN
        self._opened_at = now
        self._half_open_calls = 0

    def call(self, fn: Callable[[], object], now: Optional[float] = None):
        if not self.allow(now):
            raise CircuitOpenError("circuit is open; call rejected")
        try:
            result = fn()
        except Exception:
            self.record_failure(now)
            raise
        self.record_success(now)
        return result


class TokenBucket:
    """Simple client-side rate limit: ``rate`` tokens per second, up to ``capacity``.

    The bucket starts full, so a device can send its whole burst at once.
    """

    def __init__(
        self,
        rate: float,
        capacity: float,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if rate <= 0:
            raise ValueError("rate must be positive")
        if capacity <= 0:
            raise ValueError("capacity must be positive")
        self.rate = float(rate)
        self.capacity = float(capacity)
        self._clock = clock
        self._tokens = float(capacity)
        self._updated = clock()

    @property
    def tokens(self) -> float:
        return self._tokens

    def _refill(self, now: float) -> None:
        elapsed = now - self._updated
        if elapsed > 0:
            self._tokens = min(self.capacity, self._tokens + elapsed * self.rate)
            self._updated = now

    def allow(self, tokens: float = 1.0, now: Optional[float] = None) -> bool:
        if tokens <= 0:
            raise ValueError("tokens must be positive")
        if tokens > self.capacity:
            raise ValueError("cannot request more tokens than the bucket capacity")
        moment = self._clock() if now is None else now
        self._refill(moment)
        if self._tokens >= tokens:
            self._tokens -= tokens
            return True
        return False

    def time_until(self, tokens: float = 1.0, now: Optional[float] = None) -> float:
        """Seconds to wait before ``tokens`` become available (0.0 if they already are)."""
        if tokens <= 0:
            raise ValueError("tokens must be positive")
        moment = self._clock() if now is None else now
        self._refill(moment)
        if self._tokens >= tokens:
            return 0.0
        return (tokens - self._tokens) / self.rate
