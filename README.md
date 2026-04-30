# kafka-finance-analytics

A real-time financial transaction streaming pipeline built with **Apache Kafka** following the **Medallion Architecture** (Bronze → Silver → Gold). Simulates banking transactions, validates and enriches them in-flight, routes bad records to a Dead Letter Queue, and loads clean data into **Snowflake**.

---

## Architecture

```
producer.py
    │
    ▼
[raw_transactions]          ← Bronze Layer (all events, unfiltered)
    │
    ▼
stream_processor.py
    ├──► [clean_transactions]          ← Silver Layer (valid + enriched)
    └──► [dead_letter_transactions]    ← DLQ (invalid records for audit/replay)
              │
              ▼
       snowflake_consumer.py
              ├──► TRANSACTIONS_SILVER  (Snowflake)
              └──► TRANSACTIONS_DLQ     (Snowflake)
```

---

## Data Model

Each transaction event contains:

| Field                   | Type           | Description                                                     |
| ----------------------- | -------------- | --------------------------------------------------------------- |
| `transaction_id`        | string         | UUID, unique per event                                          |
| `customer_id`           | string         | e.g. `CUST_001`                                                 |
| `account_id`            | string         | e.g. `ACC_0012`                                                 |
| `account_type`          | string         | `CHECKING`, `SAVINGS`, `CREDIT`, `WALLET`                       |
| `transaction_type`      | string         | `DEPOSIT`, `WITHDRAWAL`, `TRANSFER`, `PAYMENT`, `REFUND`        |
| `amount`                | float          | Transaction amount                                              |
| `currency`              | string         | `USD`, `EUR`, `GBP`, `PHP`, `JPY`                               |
| `channel`               | string         | `MOBILE`, `WEB`, `ATM`, `BRANCH`, `API`                         |
| `merchant_name`         | string \| null | Merchant name (null for P2P/own-account)                        |
| `counterpart_account`   | string \| null | Destination account (TRANSFER/PAYMENT only)                     |
| `risk_flag`             | string         | `NONE`, `VELOCITY`, `GEO_MISMATCH`, `LARGE_AMOUNT`, `BLACKLIST` |
| `balance_after`         | float          | Account balance after transaction                               |
| `is_international`      | boolean        | True if currency ≠ USD                                          |
| `transaction_timestamp` | ISO 8601       | When the transaction occurred                                   |
| `processing_timestamp`  | ISO 8601       | When the event was produced                                     |

**Enriched fields added by `stream_processor.py`:**

| Field          | Values                     | Logic                       |
| -------------- | -------------------------- | --------------------------- |
| `amount_tier`  | `SMALL`, `MEDIUM`, `LARGE` | < 500 / < 10,000 / ≥ 10,000 |
| `is_high_risk` | boolean                    | True if `risk_flag != NONE` |

---

## Project Structure

```
kafka-finance-analytics/
├── producer.py              # Generates and publishes raw transactions
├── stream_processor.py      # Validates, enriches, routes to clean or DLQ
├── snowflake_consumer.py    # Batch-loads clean + DLQ records into Snowflake
├── docker-compose.yml       # Kafka broker + Kafka UI (KRaft, no ZooKeeper)
└── requirements.txt         # Python dependencies
```

---

## Prerequisites

- Docker & Docker Compose
- Python 3.11+
- A Snowflake account

---

## Getting Started

### 1. Start Kafka

```bash
docker compose up -d
```

Kafka UI will be available at [http://localhost:8080](http://localhost:8080).

The following topics are auto-created:

| Topic                      | Role                             |
| -------------------------- | -------------------------------- |
| `raw_transactions`         | Bronze — all incoming events     |
| `clean_transactions`       | Silver — valid + enriched events |
| `dead_letter_transactions` | DLQ — invalid events for audit   |

### 2. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 3. Configure Snowflake

Edit `snowflake_consumer.py` and fill in your credentials:

```python
SNOWFLAKE_CONFIG = {
    "user":      "YOUR_USER",
    "password":  "YOUR_PASSWORD",
    "account":   "YOUR_ACCOUNT",   # e.g. abc12345.us-east-1
    "warehouse": "COMPUTE_WH",
    "database":  "KAFKA_DB",
    "schema":    "FINANCE_STREAMING",
}
```

Then create the target tables in Snowflake:

```sql
CREATE TABLE FINANCE_STREAMING.TRANSACTIONS_SILVER (
    TRANSACTION_ID        VARCHAR,
    CUSTOMER_ID           VARCHAR,
    ACCOUNT_ID            VARCHAR,
    ACCOUNT_TYPE          VARCHAR,
    TRANSACTION_TYPE      VARCHAR,
    AMOUNT                FLOAT,
    CURRENCY              VARCHAR,
    CHANNEL               VARCHAR,
    MERCHANT_NAME         VARCHAR,
    COUNTERPART_ACCOUNT   VARCHAR,
    RISK_FLAG             VARCHAR,
    BALANCE_AFTER         FLOAT,
    IS_INTERNATIONAL      BOOLEAN,
    AMOUNT_TIER           VARCHAR,
    IS_HIGH_RISK          BOOLEAN,
    TRANSACTION_TIMESTAMP TIMESTAMP_NTZ,
    PROCESSING_TIMESTAMP  TIMESTAMP_NTZ,
    LOADED_AT             TIMESTAMP_NTZ
);

CREATE TABLE FINANCE_STREAMING.TRANSACTIONS_DLQ (
    TRANSACTION_ID  VARCHAR,
    RAW_PAYLOAD     VARIANT,
    DLQ_REASONS     ARRAY,
    RECEIVED_AT     TIMESTAMP_NTZ
);
```

### 4. Run the pipeline

Open three terminals:

```bash
# Terminal 1 — produce raw transactions
python producer.py

# Terminal 2 — validate, enrich, and route
python stream_processor.py

# Terminal 3 — load into Snowflake
python snowflake_consumer.py
```

---

## Validation Rules

A transaction is forwarded to `clean_transactions` only if **all** rules pass:

| Rule                   | Condition                                                       |
| ---------------------- | --------------------------------------------------------------- |
| Customer ID present    | `customer_id` is not null                                       |
| Account ID present     | `account_id` is not null                                        |
| Valid transaction type | One of `DEPOSIT`, `WITHDRAWAL`, `TRANSFER`, `PAYMENT`, `REFUND` |
| Valid currency         | One of `USD`, `EUR`, `GBP`, `PHP`, `JPY`                        |
| Positive amount        | `amount > 0`                                                    |
| Amount within limit    | `amount ≤ 100,000`                                              |
| Timestamp present      | `transaction_timestamp` is not null                             |

Records failing any rule are published to the DLQ with a `dlq_reasons` array listing every failed check.

---

## Design Pattern

This pipeline follows the **Medallion Architecture**:

- **Bronze** (`raw_transactions`) — raw, unfiltered events; append-only
- **Silver** (`clean_transactions`) — validated, enriched, deduplicated
- **DLQ** (`dead_letter_transactions`) — bad records preserved for audit and replay

For production scale, the `stream_processor.py` step can be replaced with **Apache Flink** or **Spark Structured Streaming** to gain exactly-once semantics, stateful windowing, and horizontal scaling.

---

## Notes

- The producer intentionally injects ~20% invalid records to simulate real-world data quality issues.
- Kafka runs in **KRaft mode** (no ZooKeeper).
- `BATCH_SIZE = 10` in the consumer — tune this for throughput vs. latency trade-offs.
