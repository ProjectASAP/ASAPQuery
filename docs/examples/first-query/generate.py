"""Writes the README's sample dataset as CSV to standard output.

Ten services, one request latency (ms) each every 10 ms for 10 minutes:
600,000 rows ending at 2026-01-01 00:10:00 UTC. The output is the same on
every run.
"""
import random

START_MS = 1767225600000  # 2026-01-01 00:00:00 UTC
ROWS_PER_SERVICE = 60_000

random.seed(1)
print("ts,service,latency_ms")
for row in range(1, ROWS_PER_SERVICE + 1):
    for service in range(10):
        latency = random.lognormvariate(3 + service * 0.1, 0.6)
        print(f"{START_MS + row * 10},service-{service},{latency:.3f}")
