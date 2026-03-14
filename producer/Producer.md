

## `producer.py` 

### What it does in one line
Generates fake-but-realistic Flipkart server logs and pumps them into a Kafka topic at 1,000 logs/minute.

---

### Structure at a glance

**1. Configuration (top of file)**
Reads settings from environment variables with sensible defaults — Kafka broker address, topic name (`raw-logs`), and target rate (1000/min). This means you can change behavior without touching code, just by setting env vars in Docker.

**2. `generate_log(mode)`** — the heart of the file
Builds one complete JSON log entry. Every call it randomly picks a service (search, cart, checkout, payment, etc.), then an endpoint within that service, then generates all the fields around it — latency, status code, user ID, region, pod name, error details, etc. The `mode` parameter controls how extreme the values are:
- `normal` → baseline traffic, ~70% 200s, low latency
- `flash_sale` → latency goes 2.8×, more 429s and 503s
- `latency_spike` → latency goes 4.5×, used to test anomaly detection
- `big_billion_day` → same as flash_sale but sets the business context field

**3. `validate_log(log)`**
Runs the generated log through the JSON schema defined in `schema.py`. If a field is missing or the wrong type, it returns `False` and the log gets rejected.

**4. `send_to_dlq(log, reason)`**
Any log that fails validation goes to a Dead Letter Queue — a local file `/tmp/dlq_invalid_logs.jsonl`. In production this would be a separate Kafka topic. This prevents bad data from reaching Spark.

**5. `create_producer()`**
Creates the Kafka connection with production-grade settings — `acks="all"` means Kafka confirms the message was written before moving on, retries on failure, batches messages for efficiency.

**6. `RateLimiter`**
A simple token-bucket that ensures exactly 1000 logs/min regardless of how fast the machine is. It calculates the exact sleep interval between each send (`60/1000 = 0.06 seconds`).

**7. `Stats`**
Tracks total sent, errors, and invalid logs. Prints a report every 10 seconds so you can see throughput in real time.

**8. `run(mode, rate)`** — the main loop
Ties everything together in a `while True` loop: wait → generate → validate → send → repeat. Also handles graceful shutdown on Ctrl+C (SIGTERM/SIGINT) by flushing any buffered messages before exiting.

**9. CLI at the bottom**
`argparse` lets you control mode and rate from the command line:
```powershell
python producer.py --mode flash_sale --rate 2000
```

---

### Data flow in one diagram
```
argparse (mode, rate)
      │
      ▼
  RateLimiter.wait()        ← throttles to exact logs/min
      │
      ▼
  generate_log(mode)        ← creates 1 JSON log
      │
      ▼
  validate_log()
  ├── FAIL → send_to_dlq()  ← bad logs go to DLQ file
  └── PASS
        │
        ▼
  KafkaProducer.send()      ← publishes to raw-logs topic
        │
        ▼
  Stats.record_sent()       ← prints report every 10s
```
