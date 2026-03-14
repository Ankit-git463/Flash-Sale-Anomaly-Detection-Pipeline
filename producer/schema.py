"""
FLIPKART SERVER LOG SCHEMA
==========================
Realistic schema modeled after Flipkart's microservice architecture.
Covers: API gateway, product search, cart, checkout, payment, user auth,
        inventory, recommendations, and notification services.

Every log entry is a JSON object pushed to Kafka topic: raw-logs
"""

# ─── JSON SCHEMA (used for validation before Kafka publish) ───────────────────
LOG_SCHEMA = {
    "type": "object",
    "required": [
        "log_id", "timestamp", "service", "endpoint",
        "method", "status_code", "response_time_ms",
        "user_id", "session_id", "request_id",
        "host", "region", "pod_name",
        "bytes_sent", "bytes_received",
        "user_agent", "ip_address",
        "trace_id", "span_id",
        "sale_event", "log_level"
    ],
    "properties": {
        # ── Identity & Routing ──────────────────────────────────────────────
        "log_id":           {"type": "string"},   # UUID v4
        "timestamp":        {"type": "string"},   # ISO 8601 UTC  e.g. 2025-10-10T10:00:00.123Z
        "request_id":       {"type": "string"},   # UUID — ties all logs for one HTTP request
        "trace_id":         {"type": "string"},   # Distributed trace ID (Jaeger/Zipkin style)
        "span_id":          {"type": "string"},   # Span within the trace

        # ── Service / Endpoint ──────────────────────────────────────────────
        "service":          {"type": "string"},   # e.g. "checkout-service"
        "endpoint":         {"type": "string"},   # e.g. "/api/v1/checkout"
        "method":           {"type": "string"},   # HTTP verb: GET POST PUT DELETE
        "status_code":      {"type": "integer"},  # 200 201 400 404 429 500 502 503

        # ── Performance ─────────────────────────────────────────────────────
        "response_time_ms": {"type": "number"},   # End-to-end latency in ms  ← KEY metric
        "bytes_sent":       {"type": "integer"},  # Response body size bytes
        "bytes_received":   {"type": "integer"},  # Request body size bytes

        # ── User / Session ──────────────────────────────────────────────────
        "user_id":          {"type": "string"},   # FK_USR_XXXXXXXX  or "anonymous"
        "session_id":       {"type": "string"},   # Browser session UUID
        "customer_tier":    {"type": "string"},   # "plus" | "free" | "anonymous"
        "device_type":      {"type": "string"},   # "mobile" | "desktop" | "tablet"
        "app_version":      {"type": "string"},   # "17.3.1" (Flipkart app version)

        # ── Network / Infrastructure ────────────────────────────────────────
        "ip_address":       {"type": "string"},   # Client IP (masked last octet for privacy)
        "user_agent":       {"type": "string"},   # Browser/App UA string
        "host":             {"type": "string"},   # Pod hostname e.g. "checkout-pod-3f7a"
        "region":           {"type": "string"},   # "ap-south-1a" | "ap-south-1b"
        "pod_name":         {"type": "string"},   # k8s pod name
        "datacenter":       {"type": "string"},   # "blr-dc1" | "hyd-dc2" | "mum-dc1"

        # ── Business Context ────────────────────────────────────────────────
        "sale_event":       {"type": "string"},   # "big_billion_day" | "normal" | "flash_sale"
        "category":         {"type": "string"},   # Product category accessed
        "error_code":       {"type": ["string", "null"]},   # Internal error code if 4xx/5xx, else null
        "error_message":    {"type": ["string", "null"]},   # Short human-readable error, else null
        "cache_hit":        {"type": "boolean"},  # Was this served from Redis/CDN cache?
        "db_query_time_ms": {"type": "number"},   # Time spent in DB queries
        "downstream_calls": {"type": "integer"},  # Number of downstream service calls made

        # ── Log Metadata ────────────────────────────────────────────────────
        "log_level":        {"type": "string"},   # "INFO" | "WARN" | "ERROR" | "DEBUG"
        "log_source":       {"type": "string"},   # "nginx" | "app" | "gateway"
    }
}


# ─── ENDPOINTS by service ──────────────────────────────────────────────────────
# Format: { service_name: [ (endpoint, method, weight) ] }
# weight = relative traffic share (higher = more frequent)
SERVICE_ENDPOINTS = {
    "search-service": [
        ("/api/v1/search",                  "GET",  35),
        ("/api/v1/search/suggestions",      "GET",  20),
        ("/api/v1/search/filters",          "GET",  10),
        ("/api/v1/browse/category",         "GET",  15),
        ("/api/v1/search/trending",         "GET",   5),
    ],
    "product-service": [
        ("/api/v1/products/{id}",           "GET",  20),
        ("/api/v1/products/{id}/reviews",   "GET",  10),
        ("/api/v1/products/{id}/specs",     "GET",   5),
        ("/api/v1/products/similar",        "GET",   5),
    ],
    "cart-service": [
        ("/api/v1/cart",                    "GET",  15),
        ("/api/v1/cart/add",                "POST", 20),
        ("/api/v1/cart/remove",             "DELETE",5),
        ("/api/v1/cart/update",             "PUT",   8),
        ("/api/v1/cart/validate",           "POST", 10),
        ("/api/v1/wishlist",                "GET",   5),
        ("/api/v1/wishlist/add",            "POST",  3),
    ],
    "checkout-service": [
        ("/api/v1/checkout/init",           "POST", 10),
        ("/api/v1/checkout/address",        "POST",  8),
        ("/api/v1/checkout/delivery-slots", "GET",   6),
        ("/api/v1/checkout/summary",        "GET",   8),
        ("/api/v1/checkout/confirm",        "POST", 12),
        ("/api/v1/checkout/coupon/apply",   "POST",  5),
    ],
    "payment-service": [
        ("/api/v1/payment/initiate",        "POST", 15),
        ("/api/v1/payment/upi/verify",      "POST", 20),
        ("/api/v1/payment/card/charge",     "POST", 10),
        ("/api/v1/payment/wallet/debit",    "POST",  8),
        ("/api/v1/payment/cod/confirm",     "POST",  5),
        ("/api/v1/payment/emi/options",     "GET",   4),
        ("/api/v1/payment/status/{txn_id}", "GET",  10),
    ],
    "user-service": [
        ("/api/v1/user/login",              "POST",  8),
        ("/api/v1/user/profile",            "GET",  10),
        ("/api/v1/user/addresses",          "GET",   6),
        ("/api/v1/user/orders",             "GET",  12),
        ("/api/v1/user/refresh-token",      "POST", 15),
        ("/api/v1/user/logout",             "POST",  2),
    ],
    "inventory-service": [
        ("/api/v1/inventory/check",         "GET",  20),
        ("/api/v1/inventory/reserve",       "POST", 10),
        ("/api/v1/inventory/release",       "POST",  5),
    ],
    "recommendation-service": [
        ("/api/v1/recommendations/homepage","GET",  15),
        ("/api/v1/recommendations/pdp",     "GET",  10),
        ("/api/v1/recommendations/cart",    "GET",   8),
    ],
    "notification-service": [
        ("/api/v1/notify/push",             "POST",  5),
        ("/api/v1/notify/email",            "POST",  3),
        ("/api/v1/notify/sms",              "POST",  3),
    ],
}

# ─── Latency profiles per endpoint (normal distribution params) ────────────────
# Format: { endpoint_fragment: (mean_ms, stddev_ms) }
# During flash sales, these values are multiplied by FLASH_SALE_MULTIPLIER
LATENCY_PROFILES = {
    "/search":          (180, 40),
    "/suggestions":     (90,  20),
    "/filters":         (120, 25),
    "/browse":          (150, 30),
    "/trending":        (80,  15),
    "/products":        (140, 35),
    "/reviews":         (200, 50),
    "/cart":            (110, 25),
    "/checkout/init":   (250, 60),
    "/checkout/confirm":(900, 150),
    "/checkout/summary":(300, 80),
    "/checkout/coupon": (400, 100),
    "/payment/initiate":(600, 120),
    "/payment/upi":     (800, 200),
    "/payment/card":    (750, 180),
    "/payment/status":  (200, 50),
    "/user/login":      (220, 55),
    "/user/profile":    (100, 20),
    "/user/orders":     (300, 80),
    "/inventory/check": (90,  20),
    "/inventory/reserve":(180, 40),
    "/recommendations": (130, 30),
    "/notify":          (50,  15),
    "default":          (200, 60),
}

# ─── Status code distributions per service ────────────────────────────────────
# Normal mode  (sum should be 1.0)
STATUS_WEIGHTS_NORMAL = {
    200: 0.70, 201: 0.10, 204: 0.03,
    400: 0.05, 401: 0.02, 403: 0.01, 404: 0.03, 429: 0.01,
    500: 0.02, 502: 0.01, 503: 0.01, 504: 0.01,
}
# Flash-sale / anomaly mode — more errors & throttling
STATUS_WEIGHTS_FLASH_SALE = {
    200: 0.55, 201: 0.08, 204: 0.02,
    400: 0.07, 401: 0.02, 403: 0.01, 404: 0.04, 429: 0.06,
    500: 0.05, 502: 0.03, 503: 0.05, 504: 0.02,
}

# ─── Error code → message map ─────────────────────────────────────────────────
ERROR_DETAILS = {
    400: [("ERR_INVALID_INPUT",     "Request validation failed"),
          ("ERR_MISSING_FIELD",     "Required field missing in request body"),
          ("ERR_BAD_REQUEST",       "Malformed JSON in request")],
    401: [("ERR_UNAUTHORIZED",      "Authentication token missing or expired"),
          ("ERR_TOKEN_INVALID",     "JWT signature verification failed")],
    403: [("ERR_FORBIDDEN",         "User does not have permission for this resource")],
    404: [("ERR_NOT_FOUND",         "Resource not found"),
          ("ERR_PRODUCT_DELISTED",  "Product is no longer available")],
    429: [("ERR_RATE_LIMIT",        "Too many requests — rate limit exceeded"),
          ("ERR_QUOTA_EXCEEDED",    "Daily API quota exhausted")],
    500: [("ERR_INTERNAL",          "Unexpected server error"),
          ("ERR_DB_QUERY_FAILED",   "Database query execution failed"),
          ("ERR_NULL_POINTER",      "NullPointerException in service handler")],
    502: [("ERR_BAD_GATEWAY",       "Upstream service returned invalid response"),
          ("ERR_UPSTREAM_TIMEOUT",  "Downstream service call timed out")],
    503: [("ERR_SERVICE_UNAVAILABLE","Service temporarily overloaded"),
          ("ERR_CIRCUIT_OPEN",      "Circuit breaker is OPEN for this service"),
          ("ERR_DEPENDENCY_DOWN",   "Required dependency is unreachable")],
    504: [("ERR_GATEWAY_TIMEOUT",   "Request timed out at API gateway")],
}
