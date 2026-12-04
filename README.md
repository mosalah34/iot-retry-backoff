# iot-retry-backoff

Retry with backoff, a circuit breaker and a token bucket for IoT clients. Pure
Python, no dependencies, and every timing decision is injectable so the whole
thing is testable without waiting.

A device that publishes over Wi-Fi or a cellular link spends part of its life
with no link at all. Three small pieces cover most of what that needs:

| Piece | Problem it solves |
| --- | --- |
| `RetryPolicy` + `call_with_retry` | A dropped publish should be retried, but not in a tight loop |
| `CircuitBreaker` | When the broker is clearly down, stop burning attempts and power |
| `TokenBucket` | Do not exceed the message quota the broker gives the device |

## Install

The module is one file with no dependencies. Copy `iot_retry.py` into your
project, or install it in editable mode:

```
pip install -e .
```

## Quick start

```python
from iot_retry import CircuitBreaker, RetryPolicy, call_with_retry

policy = RetryPolicy(max_attempts=4, base_delay=0.5, max_delay=8.0)
breaker = CircuitBreaker(failure_threshold=5, recovery_timeout=30.0)

def publish_once():
    return client.publish("sensors/hall/temperature", payload)

try:
    breaker.call(lambda: call_with_retry(publish_once, policy))
except CircuitOpenError:
    pass          # broker is down, skip this reading
except RetryError as exc:
    log.warning("publish failed after %s attempts: %s", exc.attempts, exc.last_exception)
```

The retry loop runs inside the breaker, so the breaker counts whole operations
rather than individual attempts.

## Retry schedule

`delay_for(n)` is the pause after failure `n`, before attempt `n + 1`:

```
delay = min(base_delay * multiplier ** (n - 1), max_delay)
```

`jitter` is the fraction of that delay which is randomized. With `jitter=1.0`
the delay is drawn uniformly between 0 and the computed value, which spreads
retries from many devices instead of letting them all fire together. With
`jitter=0.0` the schedule is exact, which is what the tests use.

For `RetryPolicy(max_attempts=4, base_delay=0.5, max_delay=8.0)`:

```
no jitter:   0.50s, 1.00s, 2.00s
full jitter: 0.37s, 0.01s, 0.17s   (seeded example; unseeded in practice)
```

`max_elapsed` caps the total time an operation may spend, retries included.
When the next sleep would cross the budget, `call_with_retry` stops and raises
`RetryError` instead of sleeping past it.

## API

### `RetryPolicy`

| Field | Default | Meaning |
| --- | --- | --- |
| `max_attempts` | `4` | Total attempts, including the first one |
| `base_delay` | `0.5` | Delay before the second attempt, in seconds |
| `max_delay` | `30.0` | Upper bound for any single delay |
| `multiplier` | `2.0` | Growth factor per attempt |
| `jitter` | `1.0` | Fraction of each delay that is randomized, 0.0 to 1.0 |
| `retry_on` | `(OSError,)` | Exception types worth retrying |
| `max_elapsed` | `None` | Optional budget for the whole operation |

Methods: `should_retry(exc)`, `delay_for(attempt, rng=None)`, `delays(rng=None)`.

`ConnectionError` and `TimeoutError` are subclasses of `OSError`, so the default
`retry_on` covers dropped sockets and read timeouts. A `ValueError` from a
malformed payload is not retried: it propagates unchanged, because retrying it
would only produce the same failure again.

### `call_with_retry(fn, policy=None, *, sleep=time.sleep, rng=None, on_retry=None, clock=time.monotonic)`

Calls `fn` until it returns. `on_retry(attempt, delay, exc)` fires before each
sleep, which is where you log or count retries. Exhausted attempts raise
`RetryError`, which carries `.attempts` and `.last_exception`.

### `CircuitBreaker(failure_threshold=5, recovery_timeout=30.0, half_open_max_calls=1, clock=time.monotonic)`

```
closed     --failure_threshold consecutive failures-->  open
open       --recovery_timeout seconds elapsed------->   half_open
half_open  --probe succeeds------------------------->   closed
half_open  --probe fails---------------------------->   open (timer restarts)
```

`call(fn)` raises `CircuitOpenError` without running `fn` while the circuit is
open. `allow(now=None)` checks and counts a call without executing anything,
which suits code that builds its own request loop. Counters `total_successes`,
`total_failures` and `total_rejections` are available for metrics.

### `TokenBucket(rate, capacity, clock=time.monotonic)`

`rate` tokens per second, at most `capacity` stored, bucket starts full.
`allow(tokens=1.0, now=None)` takes tokens if available and returns whether it
did. `time_until(tokens=1.0)` reports how long to wait, which lets a device
sleep exactly as long as needed instead of polling.

## Simulation

`examples/simulate_flaky_link.py` runs four client configurations against the
same synthetic link model: a 6-hour window, one publish every 10 s, three
outage windows of 40-180 s and a 0.5% chance of a single dropped packet. The
model is generated from a fixed seed, so the numbers below are reproducible
with `python3 examples/simulate_flaky_link.py`.

```
Synthetic link model: seed=20261204, window=6 h, publish every 10 s
Link unavailable for 353 of 21600 s (1.6% of the window)

client                       slots delivered  dropped  retries  rejected throttled
----------------------------------------------------------------------------------
no retry                      2160      2119       41        0         0         0
retry only                    2160      2133       27      116         0         0
retry + breaker               2160      2130       18       89        12         0
retry + breaker + quota       2160      1424       13       75         4       719
```

Reading the table:

- Retries recover most of the single dropped packets, but they cost 116 extra
  attempts for 14 extra deliveries.
- The breaker gives up on the outage windows instead of retrying into them: 89
  attempts instead of 116, 12 calls rejected outright, and 18 drops instead of
  27, because the client stops burning time inside an outage and its next
  scheduled publish lands when the link is back.
- The last row adds a broker quota of 1 message per 15 s with a burst of 2. It
  throttles 719 of the 2160 publishes, which is the quota binding, not a fault.
  A device at that quota needs local buffering or a slower publish interval.

## Tests

```
python3 -m pytest tests -q
```

18 tests, all passing, no network and no real sleeping. A `FakeClock` advances
time when `sleep` is called, so retry timing, breaker transitions and bucket
refill are checked exactly.

## Limitations

- Everything above is a simulation with a synthetic link model. The code has
  not been run against a real broker, modem or device, and the numbers are not
  measurements from hardware.
- The breaker and the bucket keep their state in memory. A device that reboots
  starts with a closed circuit and a full bucket.
- `call_with_retry` is synchronous and single-threaded. `CircuitBreaker` and
  `TokenBucket` are not thread safe; guard them if several threads publish.
- `TokenBucket` models a smooth rate. Brokers that enforce quotas in fixed
  windows need a windowed counter instead.

## Layout

```
iot_retry.py                    the whole library
tests/test_iot_retry.py         pytest suite
examples/simulate_flaky_link.py synthetic link simulation
```
