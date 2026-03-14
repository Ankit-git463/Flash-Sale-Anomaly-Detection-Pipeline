"""
producer.py
===========
Flipkart Flash Sale Log Generator → Kafka Producer

Produces realistic Flipkart server logs to Kafka topic 'raw-logs'
Target: 1,000 logs/minute (16.67/sec)

Usage:
    python producer.py                        # normal traffic
    python producer.py --mode flash_sale      # inject anomaly burst
    python producer.py --mode latency_spike   # inject slow response anomaly
    python producer.py --rate 500             # custom logs/min
"""

import argparse
import json
import logging
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone
from typing import Optional
import lz4

from faker import Faker
from jsonschema import validate, ValidationError
from kafka import KafkaProducer
from kafka.errors import KafkaError, KafkaTimeoutError

from schema import (
    LOG_SCHEMA,
    SERVICE_ENDPOINTS,
    LATENCY_PROFILES,
    STATUS_WEIGHTS_NORMAL,
    STATUS_WEIGHTS_FLASH_SALE,
    ERROR_DETAILS,
)

# ─── Logging setup ────────────────────────────────────────────────────────────
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s — %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
logger = logging.getLogger("flipkart.producer")

# ─── Constants ────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC     = os.getenv("KAFKA_TOPIC", "raw-logs")
DEFAULT_RATE    = int(os.getenv("PRODUCER_RATE", "1000"))   # logs per minute

REGIONS      = ["ap-south-1a", "ap-south-1b", "ap-south-1c"]
DATACENTERS  = ["blr-dc1", "hyd-dc2", "mum-dc1"]
CATEGORIES   = [
    "electronics", "mobiles", "fashion", "beauty", "home-furniture",
    "appliances", "books", "sports", "grocery", "toys", "jewellery",
]
SALE_EVENTS  = {
    "normal":         0.70,
    "flash_sale":     0.15,
    "big_billion_day":0.10,
    "clearance_sale": 0.05,
}
CUSTOMER_TIERS   = {"plus": 0.15, "free": 0.75, "anonymous": 0.10}
DEVICE_TYPES     = {"mobile": 0.62, "desktop": 0.28, "tablet": 0.10}
APP_VERSIONS     = ["17.3.1", "17.2.5", "17.1.0", "16.9.8", "16.8.2"]
LOG_SOURCES      = {"gateway": 0.40, "app": 0.50, "nginx": 0.10}

# Flash sale multipliers for anomaly simulation
FLASH_LATENCY_MULT = 2.8      # latency goes 2.8× during flash
SPIKE_LATENCY_MULT = 4.5      # hard latency spike mode

fake = Faker("en_IN")   # Indian locale for realistic names/IPs


# ─── Weighted random helpers ──────────────────────────────────────────────────
def weighted_choice(weight_dict: dict):
    """Pick a key from {key: weight} dict."""
    keys   = list(weight_dict.keys())
    weights = list(weight_dict.values())
    return random.choices(keys, weights=weights, k=1)[0]


def pick_status_code(mode: str) -> int:
    weights = STATUS_WEIGHTS_FLASH_SALE if mode in ("flash_sale", "latency_spike") \
              else STATUS_WEIGHTS_NORMAL
    return weighted_choice(weights)


def pick_latency(endpoint: str, mode: str) -> float:
    """Return realistic latency for an endpoint + current traffic mode."""
    # Find best matching profile key
    profile_key = "default"
    for key in LATENCY_PROFILES:
        if key in endpoint:
            profile_key = key
            break

    mean, stddev = LATENCY_PROFILES[profile_key]

    if mode == "flash_sale":
        mean   *= FLASH_LATENCY_MULT
        stddev *= FLASH_LATENCY_MULT
    elif mode == "latency_spike":
        mean   *= SPIKE_LATENCY_MULT
        stddev *= SPIKE_LATENCY_MULT * 0.5

    latency = random.gauss(mean, stddev)
    return max(5.0, round(latency, 2))   # floor at 5ms


def pick_db_query_time(response_time_ms: float) -> float:
    """DB query time is typically 30-70% of total response time."""
    fraction = random.uniform(0.30, 0.70)
    return round(response_time_ms * fraction, 2)


# ─── Log record generation ────────────────────────────────────────────────────
def generate_log(mode: str = "normal") -> dict:
    """Generate one realistic Flipkart server log entry."""
    # Pick service & endpoint
    service = weighted_choice({svc: sum(w for _, _, w in eps)
                                for svc, eps in SERVICE_ENDPOINTS.items()})
    endpoints = SERVICE_ENDPOINTS[service]
    endpoint, method, _ = random.choices(
        endpoints, weights=[w for _, _, w in endpoints], k=1
    )[0]

    # Replace path params with realistic IDs
    endpoint = endpoint.replace("{id}",     str(random.randint(10000000, 99999999)))
    endpoint = endpoint.replace("{txn_id}", f"TXN{uuid.uuid4().hex[:12].upper()}")

    # Core metrics
    status_code      = pick_status_code(mode)
    response_time_ms = pick_latency(endpoint, mode)
    db_query_time_ms = pick_db_query_time(response_time_ms)
    is_error         = status_code >= 400

    # User context
    is_anon    = random.random() < 0.10
    user_id    = "anonymous" if is_anon else f"FK_USR_{random.randint(1000000, 9999999)}"
    session_id = str(uuid.uuid4())
    tier       = "anonymous" if is_anon else weighted_choice(CUSTOMER_TIERS)

    # Infrastructure
    region     = random.choice(REGIONS)
    datacenter = random.choice(DATACENTERS)
    pod_suffix = uuid.uuid4().hex[:6]
    pod_name   = f"{service}-{pod_suffix}"
    host       = f"{service.split('-')[0]}-pod-{pod_suffix}"

    # Sale event
    if mode in ("flash_sale", "big_billion_day"):
        sale_event = mode
    else:
        sale_event = weighted_choice(SALE_EVENTS)

    # Error details
    error_code    = None
    error_message = None
    if is_error and status_code in ERROR_DETAILS:
        err = random.choice(ERROR_DETAILS[status_code])
        error_code, error_message = err

    # Bytes (realistic sizes per endpoint type)
    if method == "GET":
        bytes_sent     = random.randint(800, 48000)
        bytes_received = random.randint(100, 500)
    else:
        bytes_sent     = random.randint(200, 5000)
        bytes_received = random.randint(200, 8000)

    # Cache hit — search/product endpoints more likely to hit cache
    cache_hit = random.random() < (0.65 if "search" in endpoint or "product" in endpoint
                                   else 0.25)

    # Log level derived from status
    if status_code >= 500:
        log_level = "ERROR"
    elif status_code >= 400 or response_time_ms > 2000:
        log_level = "WARN"
    elif response_time_ms > 1000:
        log_level = random.choice(["INFO", "WARN"])
    else:
        log_level = "INFO"

    # Downstream calls (gateway fans out to more services)
    downstream_calls = random.randint(1, 6) if "checkout" in endpoint or "payment" in endpoint \
                       else random.randint(0, 3)

    log_entry = {
        # Identity
        "log_id":            str(uuid.uuid4()),
        "timestamp":         datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z",
        "request_id":        str(uuid.uuid4()),
        "trace_id":          uuid.uuid4().hex,
        "span_id":           uuid.uuid4().hex[:16],

        # Service
        "service":           service,
        "endpoint":          endpoint,
        "method":            method,
        "status_code":       status_code,

        # Performance
        "response_time_ms":  response_time_ms,
        "bytes_sent":        bytes_sent,
        "bytes_received":    bytes_received,
        "db_query_time_ms":  db_query_time_ms,
        "downstream_calls":  downstream_calls,
        "cache_hit":         cache_hit,

        # User
        "user_id":           user_id,
        "session_id":        session_id,
        "customer_tier":     tier,
        "device_type":       weighted_choice(DEVICE_TYPES),
        "app_version":       random.choice(APP_VERSIONS),

        # Network / infra
        "ip_address":        f"{fake.ipv4_private()}",
        "user_agent":        fake.user_agent(),
        "host":              host,
        "region":            region,
        "pod_name":          pod_name,
        "datacenter":        datacenter,

        # Business
        "sale_event":        sale_event,
        "category":          random.choice(CATEGORIES),
        "error_code":        error_code,
        "error_message":     error_message,

        # Meta
        "log_level":         log_level,
        "log_source":        weighted_choice(LOG_SOURCES),
    }

    return log_entry


# ─── Validation ───────────────────────────────────────────────────────────────
def validate_log(log: dict) -> bool:
    """Validate against JSON schema. Returns True if valid."""
    try:
        validate(instance=log, schema=LOG_SCHEMA)
        return True
    except ValidationError as e:
        logger.warning("Schema validation failed: %s | log_id=%s", e.message, log.get("log_id"))
        return False


# ─── Dead-letter queue ────────────────────────────────────────────────────────
DLQ_FILE = "temp/dlq_invalid_logs.jsonl"

def send_to_dlq(log: dict, reason: str):
    """Write invalid logs to a dead-letter queue file."""
    entry = {"reason": reason, "log": log, "dlq_time": datetime.utcnow().isoformat()}
    with open(DLQ_FILE, "a") as f:
        f.write(json.dumps(entry) + "\n")


# ─── Kafka Producer ───────────────────────────────────────────────────────────
def create_producer() -> KafkaProducer:
    """Create and return a configured KafkaProducer."""
    logger.info("Connecting to Kafka at %s …", KAFKA_BOOTSTRAP)
    
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
        # Reliability settings
        acks="all",                    # wait for all in-sync replicas
        retries=5,
        retry_backoff_ms=300,
        # Performance
        batch_size=16384,              # 16 KB batch
        linger_ms=10,                  # wait up to 10ms to fill a batch
        buffer_memory=33554432,        # 32 MB buffer
        compression_type="lz4",
        # Timeouts
        request_timeout_ms=30000,
        max_block_ms=10000,
    )
    logger.info("Kafka producer connected.")
    return producer


def on_send_success(record_metadata):
    pass   # high-volume: don't log every success


def on_send_error(exc):
    logger.error("Failed to deliver message to Kafka: %s", exc)


# ─── Rate limiter ─────────────────────────────────────────────────────────────
class RateLimiter:
    """Simple token-bucket rate limiter."""
    def __init__(self, rate_per_minute: int):
        self.rate_per_sec  = rate_per_minute / 60.0
        self.interval_sec  = 1.0 / self.rate_per_sec
        self._last_sent    = time.monotonic()

    def wait(self):
        now     = time.monotonic()
        elapsed = now - self._last_sent
        wait    = self.interval_sec - elapsed
        if wait > 0:
            time.sleep(wait)
        self._last_sent = time.monotonic()


# ─── Stats tracker ────────────────────────────────────────────────────────────
class Stats:
    def __init__(self):
        self.total_sent    = 0
        self.total_errors  = 0
        self.total_invalid = 0
        self.start_time    = time.monotonic()
        self._window_sent  = 0
        self._window_start = time.monotonic()

    def record_sent(self):
        self.total_sent   += 1
        self._window_sent += 1

    def record_error(self):
        self.total_errors += 1

    def record_invalid(self):
        self.total_invalid += 1

    def report(self):
        elapsed = time.monotonic() - self._window_start
        rate    = self._window_sent / elapsed if elapsed > 0 else 0
        total_elapsed = time.monotonic() - self.start_time
        logger.info(
            "📊 Stats | sent=%d  rate=%.1f/sec  errors=%d  invalid=%d  uptime=%.0fs",
            self.total_sent, rate, self.total_errors, self.total_invalid, total_elapsed
        )
        self._window_sent  = 0
        self._window_start = time.monotonic()


# ─── Main loop ────────────────────────────────────────────────────────────────
def run(mode: str = "normal", rate: int = DEFAULT_RATE):
    """Main producer loop."""
    producer    = create_producer()
    limiter     = RateLimiter(rate)
    stats       = Stats()
    shutdown    = False

    # Backpressure: if Kafka lag grows, we slow down
    BACKPRESSURE_THRESHOLD_MS = 60_000  # 1 minute lag

    def handle_sigterm(sig, frame):
        nonlocal shutdown
        logger.info("Shutdown signal received — draining …")
        shutdown = True

    signal.signal(signal.SIGTERM, handle_sigterm)
    signal.signal(signal.SIGINT,  handle_sigterm)

    logger.info("Starting producer | mode=%s  rate=%d/min  topic=%s", mode, rate, KAFKA_TOPIC)
    last_report = time.monotonic()

    try:
        while not shutdown:
            limiter.wait()

            log = generate_log(mode)

            # Schema validation
            if not validate_log(log):
                stats.record_invalid()
                send_to_dlq(log, "schema_validation_failed")
                continue

            # Partition key = endpoint so same endpoint always hits same partition
            key = log["endpoint"].split("/")[3] if "/" in log["endpoint"] else "default"

            try:
                producer.send(
                    KAFKA_TOPIC,
                    key=key,
                    value=log
                ).add_callback(on_send_success).add_errback(on_send_error)
                stats.record_sent()
            except KafkaTimeoutError:
                logger.warning("Kafka buffer full — applying backpressure …")
                stats.record_error()
                time.sleep(1.0)
            except KafkaError as e:
                logger.error("Kafka error: %s", e)
                stats.record_error()

            # Report every 10 seconds
            if time.monotonic() - last_report >= 10:
                stats.report()
                last_report = time.monotonic()

    finally:
        logger.info("Flushing remaining messages …")
        producer.flush(timeout=15)
        producer.close()
        stats.report()
        logger.info("Producer shut down cleanly. Total sent: %d", stats.total_sent)


# ─── CLI entry point ──────────────────────────────────────────────────────────
if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Flipkart Log Producer")
    parser.add_argument(
        "--mode",
        choices=["normal", "flash_sale", "latency_spike", "big_billion_day"],
        default="normal",
        help="Traffic simulation mode (default: normal)"
    )
    parser.add_argument(
        "--rate",
        type=int,
        default=DEFAULT_RATE,
        help="Logs per minute to produce (default: 1000)"
    )
    args = parser.parse_args()
    run(mode=args.mode, rate=args.rate)