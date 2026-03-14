
## `consumer.py` — Documentation

### What it does in one line
Reads Flipkart logs flowing through Kafka, prints a live sample stream, and reports real-time stats every 10 seconds — used to **verify Phase 1 is working** before Spark takes over.

---

### Role in the pipeline

```
producer.py          consumer.py             spark_stream.py
(generates logs) →→→ (THIS FILE)         →→→ (Phase 2, real processing)
                      diagnostic only
                      proves Kafka works
```

This consumer is **not** part of the final pipeline. Spark replaces it in Phase 2. Its only job is to let you see logs with your own eyes and confirm the producer → Kafka → consumer chain is healthy.

---

### Structure walkthrough

**1. Configuration (top of file)**

Same pattern as `producer.py` — reads from environment variables with defaults. The key ones are `KAFKA_BOOTSTRAP_SERVERS` (where Kafka is), `KAFKA_TOPIC` (`raw-logs`), and `KAFKA_GROUP_ID` (`log-group`). `REPORT_INTERVAL = 10` means stats print every 10 seconds.

**2. `ConsumerStats` class**

Tracks everything in two scopes — a running total since startup, and a sliding window that resets every 10 seconds (for the rate calculation). Internally keeps:
- `partition_counts` — a dict like `{0: 580, 1: 512, 2: 557}` to show load balancing
- `service_counts` — which microservices are most active
- `status_counts` — full breakdown of 200s vs 4xx vs 5xx
- `_latency_window` — list of latencies in the current window, used to compute avg/p95/max

The `report()` method prints all of this as a formatted dashboard block and then resets the window counters.

**3. `create_consumer()`**

Creates the `KafkaConsumer` with two important settings:
- `auto_offset_reset` — set to `"earliest"` if `--from-beginning` is passed, otherwise `"latest"` (only new messages)
- `enable_auto_commit=True` — Kafka remembers how far this consumer group has read, so if you restart it picks up where it left off

**4. `print_sample_log()`**

Formats one log as a single readable line with emoji indicators — ✅ for 2xx, ⚠️ for 4xx, ❌ for 5xx, 🐢 for latency > 2000ms, 🔥 for flash sale events. Keeps the terminal readable at high volume instead of flooding it with JSON.

**5. `run()` — the main loop**

The core loop does `consumer.poll()` every second. Poll returns a dict of `{TopicPartition → [messages]}` — iterating over this gives you both the partition number (for load balancing stats) and the message itself. Every message gets deserialized from JSON bytes, recorded in stats, and printed if it's a sample hit. Every 10 seconds `stats.report()` fires. SIGTERM/SIGINT are caught for clean shutdown.

**6. CLI (`argparse`)**

Four flags:

| Flag | What it does |
|---|---|
| `--group` | Change consumer group ID (default: `log-group`) |
| `--instance` | Label for multi-consumer partition test |
| `--from-beginning` | Replay all stored logs from offset 0 |
| `--verbose` | Print full JSON of every single log |

---

### What the output looks like

```
────────────────────────────────────────────────────────────
  METHOD   ENDPOINT                             STATUS  LATENCY  SERVICE
────────────────────────────────────────────────────────────
✅ GET     /api/v1/search                        200      143ms  search-service
✅ POST    /api/v1/cart/add                      201       91ms  cart-service
⚠️  GET     /api/v1/user/orders                  404      210ms  user-service
❌ POST    /api/v1/payment/initiate              503     3241ms  payment-service 🔥🐢

────────────────────────────────────────────────────────────
📥 CONSUMER STATS  (uptime: 20s)
  Total consumed : 334
  Rate           : 16.7 logs/sec  (1002/min)
  Error rate     : 14.1%  (47 errors)
  High latency   : 3 logs > 2000ms
  Avg latency    : 312ms
  p95 latency    : 891ms
  Max latency    : 3241ms

  📦 Partition Distribution:
    Partition 0:     114  ████████████████████████████████████████
    Partition 1:     108  █████████████████████████████████████
    Partition 2:     112  ███████████████████████████████████████

  🔧 Top Services:
    search-service                 89  (26.6%)
    cart-service                   61  (18.3%)
    product-service                52  (15.6%)
    user-service                   48  (14.4%)
    checkout-service               41  (12.3%)

  📊 Status Codes:
    200:     234  (70.1%)
    201:      33  (9.9%)
    400:      17  (5.1%) ⚠️
    404:      10  (3.0%) ⚠️
    429:       4  (1.2%) ⚠️
    500:       7  (2.1%) ⚠️
    503:       9  (2.7%) ⚠️
────────────────────────────────────────────────────────────
```

---

### The partition balancing test

This is the most important verification step of Day 3. Run three terminals simultaneously:

```powershell
# Terminal 1          # Terminal 2          # Terminal 3
python consumer.py    python consumer.py    python consumer.py
  --instance 1          --instance 2          --instance 3
```

Kafka will automatically assign one partition per consumer (since there are 3 partitions and 3 consumers in the same group). You'll see each instance only receiving ~333 logs/min instead of 1000 — proof that Kafka is distributing load across consumers. This is exactly how Spark will parallelize reading in Phase 2.

---

### What this file does NOT do

- It does **not** write anything to disk
- It does **not** detect anomalies (that's Spark's job)
- It does **not** aggregate or window data
- It does **not** stay in the final production pipeline

Once you verify the stats look correct and commit, this file's job is done. Phase 2 (`spark_stream.py`) will be a completely separate consumer that reads the same `raw-logs` topic and does the real work.