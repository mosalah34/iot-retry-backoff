"""Compare retry policies on a synthetic flaky link.

Everything here is simulated with a seeded random model: no device, broker or
real network is involved. Run it with:

    python3 examples/simulate_flaky_link.py
"""

import random
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from iot_retry import (  # noqa: E402
    CircuitBreaker,
    CircuitOpenError,
    RetryPolicy,
    TokenBucket,
    call_with_retry,
)

WINDOW_SECONDS = 6 * 60 * 60
PUBLISH_INTERVAL = 10.0
SEED = 20261204


def build_link_timeline(seed=SEED):
    """One boolean per second: True when the link can carry a packet.

    The model has three outage windows of 40-180 s and a 0.5% chance of a
    single dropped packet. Synthetic and deliberately simple.
    """
    rng = random.Random(seed)
    timeline = [True] * (WINDOW_SECONDS + 1)
    for start in (1400, 7300, 15200):
        length = int(rng.uniform(40, 180))
        for second in range(start, min(start + length, WINDOW_SECONDS + 1)):
            timeline[second] = False
    for second in range(len(timeline)):
        if rng.random() < 0.005:
            timeline[second] = False
    return timeline


class SimulatedClient:
    """One device, one link timeline, one protection setup."""

    def __init__(self, name, timeline, policy_factory=None, breaker_factory=None,
                 bucket_factory=None):
        self.name = name
        self.timeline = timeline
        self.now = 0.0
        # One seeded stream per client so jitter is reproducible run to run.
        self.rng = random.Random(SEED)
        self.policy = policy_factory() if policy_factory else None
        # Breaker and bucket must share the simulated clock, not the real one.
        self.breaker = breaker_factory(self.clock) if breaker_factory else None
        self.bucket = bucket_factory(self.clock) if bucket_factory else None
        self.delivered = 0
        self.dropped = 0
        self.retries = 0
        self.rejected_by_breaker = 0
        self.throttled = 0

    def sleep(self, seconds):
        self.now += seconds

    def clock(self):
        return self.now

    def link_up(self, at):
        index = min(int(at), len(self.timeline) - 1)
        return self.timeline[index]

    def publish_once(self):
        if not self.link_up(self.now):
            raise OSError("link down at t={:.1f}s".format(self.now))
        self.delivered += 1
        return True

    def on_retry(self, attempt, delay, exc):
        self.retries += 1

    def attempt_publish(self):
        if self.bucket is not None and not self.bucket.allow(now=self.now):
            self.throttled += 1
            return
        try:
            if self.policy is None:
                self.publish_once()
            elif self.breaker is None:
                call_with_retry(
                    self.publish_once,
                    self.policy,
                    sleep=self.sleep,
                    clock=self.clock,
                    rng=self.rng,
                    on_retry=self.on_retry,
                )
            else:
                self.breaker.call(
                    lambda: call_with_retry(
                        self.publish_once,
                        self.policy,
                        sleep=self.sleep,
                        clock=self.clock,
                        rng=self.rng,
                        on_retry=self.on_retry,
                    )
                )
        except CircuitOpenError:
            self.rejected_by_breaker += 1
        except Exception:
            self.dropped += 1

    def run(self):
        slots = int(WINDOW_SECONDS / PUBLISH_INTERVAL)
        for slot in range(slots):
            self.now = max(self.now, slot * PUBLISH_INTERVAL)
            self.attempt_publish()
        return self


def make_policy():
    return RetryPolicy(max_attempts=4, base_delay=0.5, max_delay=8.0, jitter=1.0)


def main():
    timeline = build_link_timeline()
    down_seconds = timeline.count(False)

    def breaker(clock):
        return CircuitBreaker(failure_threshold=5, recovery_timeout=30.0, clock=clock)

    def broker_quota(clock):
        # Broker allows 1 message per 15 s with a burst of 2.
        return TokenBucket(rate=1.0 / 15.0, capacity=2.0, clock=clock)

    clients = [
        SimulatedClient("no retry", timeline),
        SimulatedClient("retry only", timeline, policy_factory=make_policy),
        SimulatedClient(
            "retry + breaker",
            timeline,
            policy_factory=make_policy,
            breaker_factory=breaker,
        ),
        SimulatedClient(
            "retry + breaker + quota",
            timeline,
            policy_factory=make_policy,
            breaker_factory=breaker,
            bucket_factory=broker_quota,
        ),
    ]

    for client in clients:
        client.run()

    slots = int(WINDOW_SECONDS / PUBLISH_INTERVAL)
    print("Synthetic link model: seed={}, window={} h, publish every {} s".format(
        SEED, WINDOW_SECONDS // 3600, int(PUBLISH_INTERVAL)))
    print("Link unavailable for {} of {} s ({:.1f}% of the window)".format(
        down_seconds, WINDOW_SECONDS, 100.0 * down_seconds / WINDOW_SECONDS))
    print()
    header = "{:<26} {:>7} {:>9} {:>8} {:>8} {:>9} {:>9}".format(
        "client", "slots", "delivered", "dropped", "retries", "rejected", "throttled")
    print(header)
    print("-" * len(header))
    for client in clients:
        print("{:<26} {:>7} {:>9} {:>8} {:>8} {:>9} {:>9}".format(
            client.name, slots, client.delivered, client.dropped,
            client.retries, client.rejected_by_breaker, client.throttled))

    plain = RetryPolicy(max_attempts=4, base_delay=0.5, max_delay=8.0, jitter=0.0)
    jittered = make_policy()
    rng = random.Random(SEED)
    print()
    print("Sample retry schedule for one operation:")
    print("  no jitter:   " + ", ".join("{:.2f}s".format(d) for d in plain.delays()))
    print("  full jitter: " + ", ".join("{:.2f}s".format(d) for d in jittered.delays(rng)))


if __name__ == "__main__":
    main()
