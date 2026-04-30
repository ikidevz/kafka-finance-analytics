# kafka-finance-analytics

A real-time financial transaction streaming pipeline built with **Apache Kafka** following the **Medallion Architecture** (Bronze → Silver → Gold). Simulates banking transactions, validates and enriches them in-flight, routes bad records to a Dead Letter Queue, and loads clean data into **Snowflake** — where a Gold aggregation layer produces business-ready tables for analytics and dashboards.

---

## Architecture

```
producer.py
    │
    ▼
[raw_transactions]              ← Bronze Layer (all events, unfiltered)
    │
    ▼
stream_processor.py
    ├──► [clean_transactions]           ← Silver Layer (valid + enriched)
    └──► [dead_letter_transactions]     ← DLQ (invalid records for audit/replay)
              │
              ▼
       snowflake_consumer.py
              ├──► TRANSACTIONS_SILVER   (Snowflake)
              └──► TRANSACTIONS_DLQ      (Snowflake)
                        │
                        ▼
               gold_aggregator.py       ← Gold Layer (scheduled aggregations)
                        ├──► GOLD_DAILY_CUSTOMER_SUMMARY
                        ├──► GOLD_RISK_CHANNEL_SUMMARY
                        └──► GOLD_MERCHANT_VOLUME
```

---

## Data Model

### Silver — `TRANSACTIONS_SILVER`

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
| `amount_tier`           | string         | `SMALL` / `MEDIUM` / `LARGE` — enriched by stream processor     |
| `is_high_risk`          | boolean        | True if `risk_flag != NONE` — enriched by stream processor      |
| `transaction_timestamp` | ISO 8601       | When the transaction occurred                                   |
| `processing_timestamp`  | ISO 8601       | When the event was produced                                     |
| `loaded_at`             | ISO 8601       | When the record was inserted into Snowflake                     |

### Gold — Business-Ready Aggregation Tables

| Table                         | Granularity               | Purpose                                                                |
| ----------------------------- | ------------------------- | ---------------------------------------------------------------------- |
| `GOLD_DAILY_CUSTOMER_SUMMARY` | Day × Customer            | Spending patterns, transaction mix, risk exposure per customer per day |
| `GOLD_RISK_CHANNEL_SUMMARY`   | Day × Channel × Risk Flag | Fraud monitoring by channel (ATM, MOBILE, WEB, etc.)                   |
| `GOLD_MERCHANT_VOLUME`        | Day × Merchant × Currency | Revenue and volume analytics per merchant                              |

---

## Project Structure

```
kafka-finance-analytics/
├── producer.py              # Generates and publishes raw transactions
├── stream_processor.py      # Validates, enriches, routes to clean or DLQ
├── snowflake_consumer.py    # Batch-loads clean + DLQ records into Snowflake
├── gold_aggregator.py       # Aggregates Silver → three Gold tables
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

Three topics are auto-created:

| Topic                      | Role                                  |
| -------------------------- | ------------------------------------- |
| `raw_transactions`         | Bronze — all incoming events          |
| `clean_transactions`       | Silver — valid + enriched events      |
| `dead_letter_transactions` | DLQ — bad records preserved for audit |

### 2. Install Python dependencies

```bash
pip install -r requirements.txt
```

### 3. Configure Snowflake

Edit `snowflake_consumer.py` and `gold_aggregator.py` with your credentials:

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
-- Silver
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

-- DLQ
CREATE TABLE FINANCE_STREAMING.TRANSACTIONS_DLQ (
    TRANSACTION_ID  VARCHAR,
    RAW_PAYLOAD     VARIANT,
    DLQ_REASONS     ARRAY,
    RECEIVED_AT     TIMESTAMP_NTZ
);

-- Gold tables are auto-created by gold_aggregator.py on first run
```

### 4. Run the pipeline

Open three terminals for the streaming components:

```bash
# Terminal 1 — produce raw transactions
python producer.py

# Terminal 2 — validate, enrich, and route
python stream_processor.py

# Terminal 3 — load into Snowflake Silver + DLQ
python snowflake_consumer.py
```

Then run the Gold aggregator (on demand or on a schedule):

```bash
# Terminal 4 — aggregate Silver → Gold
python gold_aggregator.py
```

In production, `gold_aggregator.py` would be scheduled via **cron**, **Airflow**, or **Snowflake Tasks** to run every 5–15 minutes.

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

## Sample Gold Queries

```sql
-- Top spending customers this week
SELECT customer_id, SUM(total_amount) AS week_spend
FROM GOLD_DAILY_CUSTOMER_SUMMARY
WHERE transaction_date >= DATEADD(day, -7, CURRENT_DATE)
GROUP BY 1
ORDER BY 2 DESC
LIMIT 10;

-- High-risk transaction rate by channel
SELECT channel, SUM(high_risk_count) AS risky, SUM(total_transactions) AS total,
       ROUND(risky / total * 100, 2) AS risk_rate_pct
FROM GOLD_RISK_CHANNEL_SUMMARY
WHERE transaction_date = CURRENT_DATE - 1
GROUP BY 1
ORDER BY 4 DESC;

-- Top merchants by revenue today
SELECT merchant_name, currency, SUM(total_revenue) AS revenue
FROM GOLD_MERCHANT_VOLUME
WHERE transaction_date = CURRENT_DATE
GROUP BY 1, 2
ORDER BY 3 DESC
LIMIT 10;
```

---

## Design Pattern

This pipeline follows the **Medallion Architecture**:

| Layer  | Table / Topic         | Description                                                     |
| ------ | --------------------- | --------------------------------------------------------------- |
| Bronze | `raw_transactions`    | Raw, unfiltered events — append-only, full replay buffer        |
| Silver | `TRANSACTIONS_SILVER` | Validated, enriched, deduplicated                               |
| DLQ    | `TRANSACTIONS_DLQ`    | Bad records preserved for audit and replay                      |
| Gold   | `GOLD_*` tables       | Aggregated, business-ready — what dashboards and analysts query |

For production scale, the `stream_processor.py` step can be replaced with **Apache Flink** or **Spark Structured Streaming**, and `gold_aggregator.py` can be replaced with **Snowflake Dynamic Tables** or **dbt** models.

---

## Notes

- The producer intentionally injects ~20% invalid records to simulate real-world data quality issues.
- Kafka runs in **KRaft mode** (no ZooKeeper).
- `BATCH_SIZE = 10` in the consumer — tune this for throughput vs. latency trade-offs.
- Gold tables are upserted (MERGE), so re-running `gold_aggregator.py` is idempotent.
