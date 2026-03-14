"""
consumer.py
===========
Flipkart Log Consumer — Phase 1 Day 3

Reads logs from Kafka topic 'raw-logs', deserializes JSON,
prints real-time stats, and verifies partition assignment.

This is a DIAGNOSTIC consumer — its job is to:
  1. Prove logs are flowing from producer → Kafka correctly
  2. Show per-partition load balancing
  3. Monitor consumer lag
  4. Print sample logs for visual inspection

This is NOT the Spark job. Spark will do the real processing in Phase 2.

Usage:
    # Single consumer (reads all 3 partitions)
    python consumer.py

    # Check partition balancing — open 3 terminals, run one in each:
    python consumer.py --group log-group --instance 1
    python consumer.py --group log-group --instance 2
    python consumer.py --group log-group --instance 3

    # Read from beginning (replay all stored logs)
    python consumer.py --from-beginning

    # Print full JSON of each log (verbose mode)
    python consumer.py --verbose
"""

import argparse
import json
import logging
import os
import signal
import sys
import time
from collections import defaultdict
from datetime import datetime

from kafka import KafkaConsumer
from kafka.errors import KafkaError

# ─── Logging setup ────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("flipkart.consumer")

# Silence kafka internal logs unless warning
logging.getLogger("kafka").setLevel(logging.WARNING)

# ─── Config ───────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC     = os.getenv("KAFKA_TOPIC", "raw-logs")
GROUP_ID        = os.getenv("KAFKA_GROUP_ID", "log-group")
REPORT_INTERVAL = 10   # seconds between stats reports


# ─── Stats tracker ────────────────────────────────────────────────────────────
class ConsumerStats:
    def __init__(self):
        self.total_consumed    = 0
        self.total_errors      = 0      # status_code >= 400
        self.total_anomalies   = 0      # high latency logs
        self.start_time        = time.monotonic()
        self._window_start     = time.monotonic()
        self._window_count     = 0

        # Per-partition counters
        self.partition_counts  = defaultdict(int)

        # Per-service counters
        self.service_counts    = defaultdict(int)

        # Per-status counters
        self.status_counts     = defaultdict(int)

        # Latency tracking
        self.latencies         = []
        self._latency_window   = []

    def record(self, log: dict, partition: int):
        self.total_consumed          += 1
        self._window_count           += 1
        self.partition_counts[partition] += 1
        self.service_counts[log.get("service", "unknown")] += 1
        self.status_counts[log.get("status_code", 0)]      += 1

        latency = log.get("response_time_ms", 0)
        self._latency_window.append(latency)

        if log.get("status_code", 0) >= 400:
            self.total_errors += 1
        if latency > 2000:
            self.total_anomalies += 1

    def report(self):
        elapsed_window = time.monotonic() - self._window_start
        elapsed_total  = time.monotonic() - self.start_time

        rate = self._window_count / elapsed_window if elapsed_window > 0 else 0

        # Latency stats for this window
        if self._latency_window:
            avg_lat = sum(self._latency_window) / len(self._latency_window)
            max_lat = max(self._latency_window)
            sorted_lats = sorted(self._latency_window)
            p95_idx = int(len(sorted_lats) * 0.95)
            p95_lat = sorted_lats[p95_idx] if sorted_lats else 0
        else:
            avg_lat = max_lat = p95_lat = 0

        # Error rate
        error_rate = (self.total_errors / self.total_consumed * 100) \
                     if self.total_consumed > 0 else 0

        print("\n" + "─" * 60)
        print(f"📥 CONSUMER STATS  (uptime: {elapsed_total:.0f}s)")
        print("─" * 60)
        print(f"  Total consumed : {self.total_consumed:,}")
        print(f"  Rate           : {rate:.1f} logs/sec  ({rate*60:.0f}/min)")
        print(f"  Error rate     : {error_rate:.1f}%  ({self.total_errors:,} errors)")
        print(f"  High latency   : {self.total_anomalies:,} logs > 2000ms")
        print(f"  Avg latency    : {avg_lat:.0f}ms")
        print(f"  p95 latency    : {p95_lat:.0f}ms")
        print(f"  Max latency    : {max_lat:.0f}ms")

        print("\n  📦 Partition Distribution:")
        for part, count in sorted(self.partition_counts.items()):
            bar = "█" * min(40, int(count / max(self.partition_counts.values()) * 40))
            print(f"    Partition {part}:  {count:>6,}  {bar}")

        print("\n  🔧 Top Services:")
        top_services = sorted(self.service_counts.items(), key=lambda x: -x[1])[:5]
        for svc, count in top_services:
            pct = count / self.total_consumed * 100
            print(f"    {svc:<30} {count:>6,}  ({pct:.1f}%)")

        print("\n  📊 Status Codes:")
        for code in sorted(self.status_counts.keys()):
            count = self.status_counts[code]
            pct   = count / self.total_consumed * 100
            flag  = " ⚠️" if code >= 400 else ""
            print(f"    {code}:  {count:>6,}  ({pct:.1f}%){flag}")

        print("─" * 60)

        # Reset window
        self._window_count  = 0
        self._window_start  = time.monotonic()
        self._latency_window = []


# ─── Consumer ─────────────────────────────────────────────────────────────────
def create_consumer(group_id: str, from_beginning: bool) -> KafkaConsumer:
    offset_reset = "earliest" if from_beginning else "latest"
    logger.info("Connecting consumer | group=%s  offset=%s", group_id, offset_reset)

    consumer = KafkaConsumer(
        KAFKA_TOPIC,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=group_id,
        auto_offset_reset=offset_reset,
        enable_auto_commit=True,
        auto_commit_interval_ms=5000,
        value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        # How long to wait for messages before returning empty poll
        consumer_timeout_ms=1000,
        # Fetch settings
        max_poll_records=500,
        fetch_max_wait_ms=500,
    )
    return consumer


def print_sample_log(log: dict):
    """Print a nicely formatted single log entry."""
    status  = log.get("status_code", "?")
    latency = log.get("response_time_ms", 0)
    service = log.get("service", "?")
    ep      = log.get("endpoint", "?")
    method  = log.get("method", "?")
    sale    = log.get("sale_event", "normal")
    level   = log.get("log_level", "INFO")

    # Color indicators
    status_icon  = "✅" if status < 400 else ("⚠️ " if status < 500 else "❌")
    latency_icon = "🐢" if latency > 2000 else ("🔶" if latency > 1000 else "")
    sale_icon    = "🔥" if sale in ("flash_sale", "big_billion_day") else ""

    print(f"  {status_icon} {method:<7} {ep:<45} "
          f"{status}  {latency:>7.0f}ms  "
          f"{service:<25} {sale_icon}{latency_icon}")


def run(group_id: str, from_beginning: bool, verbose: bool, instance: int):
    consumer = create_consumer(group_id, from_beginning)
    stats    = ConsumerStats()
    shutdown = False
    sample_counter = 0

    def handle_signal(sig, frame):
        nonlocal shutdown
        logger.info("Shutdown signal — stopping consumer …")
        shutdown = True

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT,  handle_signal)

    logger.info("Consumer started | topic=%s  group=%s  instance=%s",
                KAFKA_TOPIC, group_id, instance)
    logger.info("Waiting for messages … (Ctrl+C to stop)\n")

    last_report = time.monotonic()

    # Print header
    print(f"\n{'─'*60}")
    print(f"  METHOD   ENDPOINT{' '*28} STATUS  LATENCY  SERVICE")
    print(f"{'─'*60}")

    try:
        while not shutdown:
            try:
                records = consumer.poll(timeout_ms=1000)
            except KafkaError as e:
                logger.error("Poll error: %s", e)
                time.sleep(1)
                continue

            if not records:
                # No messages — check if we should report
                if time.monotonic() - last_report >= REPORT_INTERVAL:
                    if stats.total_consumed > 0:
                        stats.report()
                    else:
                        logger.info("Waiting for messages on topic '%s' …", KAFKA_TOPIC)
                    last_report = time.monotonic()
                continue

            for topic_partition, messages in records.items():
                partition = topic_partition.partition

                for message in messages:
                    try:
                        log = message.value
                        stats.record(log, partition)
                        sample_counter += 1

                        # Print every 50th log as a sample, or all if verbose
                        if verbose or sample_counter % 50 == 0:
                            print_sample_log(log)

                        if verbose:
                            print(f"    {json.dumps(log, indent=6)}\n")

                    except (KeyError, TypeError, json.JSONDecodeError) as e:
                        logger.warning("Failed to parse message: %s", e)

            # Periodic stats report
            if time.monotonic() - last_report >= REPORT_INTERVAL:
                stats.report()
                last_report = time.monotonic()

    finally:
        logger.info("Closing consumer …")
        consumer.close()
        stats.report()
        logger.info("Consumer shut down. Total consumed: %d", stats.total_consumed)


# ─── CLI ──────────────────────────────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Flipkart Log Consumer (diagnostic)")
    parser.add_argument("--group",          default=GROUP_ID,
                        help="Kafka consumer group ID (default: log-group)")
    parser.add_argument("--instance",       type=int, default=1,
                        help="Instance number for multi-consumer test (default: 1)")
    parser.add_argument("--from-beginning", action="store_true",
                        help="Read from earliest offset (replay all logs)")
    parser.add_argument("--verbose",        action="store_true",
                        help="Print full JSON of every log")
    args = parser.parse_args()

    run(
        group_id=args.group,
        from_beginning=args.from_beginning,
        verbose=args.verbose,
        instance=args.instance,
    )