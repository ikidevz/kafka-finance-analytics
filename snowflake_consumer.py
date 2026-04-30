import json
from kafka import KafkaConsumer
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
import pandas as pd
from datetime import datetime

BOOTSTRAP_SERVERS = "host.docker.internal:29092"
CLEAN_TOPIC       = "clean_transactions"
DLQ_TOPIC         = "dead_letter_transactions"
GROUP_ID          = "snowflake-finance-loader"

SNOWFLAKE_CONFIG = {
    "user":      "<<USERNAME>>",
    "password":  "<<PASSWORD>>",
    "account":   "<<ACCOUNT>>",
    "warehouse": "COMPUTE_WH",
    "database":  "KAFKA_DB",
    "schema":    "FINANCE_STREAMING",
}

BATCH_SIZE = 10   # flush every N records

# ── Consumers ────────────────────────────────────────────────────────────────
clean_consumer = KafkaConsumer(
    CLEAN_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID,
    enable_auto_commit=False,
    auto_offset_reset="earliest",
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

dlq_consumer = KafkaConsumer(
    DLQ_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID + "-dlq",
    enable_auto_commit=False,
    auto_offset_reset="earliest",
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

sf_conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
print("Connected to Snowflake")


# ── Snowflake target schema (DDL reference) ───────────────────────────────────
# CREATE TABLE FINANCE_STREAMING.TRANSACTIONS_SILVER (
#     TRANSACTION_ID       VARCHAR,
#     CUSTOMER_ID          VARCHAR,
#     ACCOUNT_ID           VARCHAR,
#     ACCOUNT_TYPE         VARCHAR,
#     TRANSACTION_TYPE     VARCHAR,
#     AMOUNT               FLOAT,
#     CURRENCY             VARCHAR,
#     CHANNEL              VARCHAR,
#     MERCHANT_NAME        VARCHAR,
#     COUNTERPART_ACCOUNT  VARCHAR,
#     RISK_FLAG            VARCHAR,
#     BALANCE_AFTER        FLOAT,
#     IS_INTERNATIONAL     BOOLEAN,
#     AMOUNT_TIER          VARCHAR,
#     IS_HIGH_RISK         BOOLEAN,
#     TRANSACTION_TIMESTAMP TIMESTAMP_NTZ,
#     PROCESSING_TIMESTAMP  TIMESTAMP_NTZ,
#     LOADED_AT            TIMESTAMP_NTZ
# );
#
# CREATE TABLE FINANCE_STREAMING.TRANSACTIONS_DLQ (
#     TRANSACTION_ID   VARCHAR,
#     RAW_PAYLOAD      VARIANT,
#     DLQ_REASONS      ARRAY,
#     RECEIVED_AT      TIMESTAMP_NTZ
# );
# ─────────────────────────────────────────────────────────────────────────────


def flush_clean(records: list[dict]):
    df = pd.DataFrame(records)
    df.columns = [c.upper() for c in df.columns]
    df["LOADED_AT"] = datetime.utcnow().isoformat()
    success, _, nrows, _ = write_pandas(
        conn=sf_conn, df=df, table_name="TRANSACTIONS_SILVER"
    )
    if not success:
        raise Exception("Snowflake insert failed for TRANSACTIONS_SILVER")
    print(f"Inserted {nrows} clean rows → TRANSACTIONS_SILVER")


def flush_dlq(records: list[dict]):
    rows = []
    for r in records:
        rows.append({
            "transaction_id": r.get("transaction_id"),
            "raw_payload":    json.dumps(r),
            "dlq_reasons":    json.dumps(r.get("dlq_reasons", [])),
            "received_at":    datetime.utcnow().isoformat(),
        })
    df = pd.DataFrame(rows)
    df.columns = [c.upper() for c in df.columns]
    success, _, nrows, _ = write_pandas(
        conn=sf_conn, df=df, table_name="TRANSACTIONS_DLQ"
    )
    if not success:
        raise Exception("Snowflake insert failed for TRANSACTIONS_DLQ")
    print(f"Inserted {nrows} DLQ rows → TRANSACTIONS_DLQ")


print("Starting Kafka → Snowflake Finance Loader...")

clean_buffer: list[dict] = []
dlq_buffer:   list[dict] = []

# Poll both topics in a simple round-robin loop
import itertools

for source in itertools.cycle(["clean", "dlq"]):
    if source == "clean":
        raw = clean_consumer.poll(timeout_ms=500, max_records=BATCH_SIZE)
        for tp, messages in raw.items():
            for msg in messages:
                clean_buffer.append({
                    "transaction_id":        msg.value.get("transaction_id"),
                    "customer_id":           msg.value.get("customer_id"),
                    "account_id":            msg.value.get("account_id"),
                    "account_type":          msg.value.get("account_type"),
                    "transaction_type":      msg.value.get("transaction_type"),
                    "amount":                msg.value.get("amount"),
                    "currency":              msg.value.get("currency"),
                    "channel":               msg.value.get("channel"),
                    "merchant_name":         msg.value.get("merchant_name"),
                    "counterpart_account":   msg.value.get("counterpart_account"),
                    "risk_flag":             msg.value.get("risk_flag"),
                    "balance_after":         msg.value.get("balance_after"),
                    "is_international":      msg.value.get("is_international"),
                    "amount_tier":           msg.value.get("amount_tier"),
                    "is_high_risk":          msg.value.get("is_high_risk"),
                    "transaction_timestamp": msg.value.get("transaction_timestamp"),
                    "processing_timestamp":  msg.value.get("processing_timestamp"),
                })
        if len(clean_buffer) >= BATCH_SIZE:
            try:
                flush_clean(clean_buffer)
                clean_consumer.commit()
                clean_buffer.clear()
            except Exception as e:
                print(f"ERROR flushing clean batch: {e}")

    else:
        raw = dlq_consumer.poll(timeout_ms=500, max_records=BATCH_SIZE)
        for tp, messages in raw.items():
            for msg in messages:
                dlq_buffer.append(msg.value)
        if len(dlq_buffer) >= BATCH_SIZE:
            try:
                flush_dlq(dlq_buffer)
                dlq_consumer.commit()
                dlq_buffer.clear()
            except Exception as e:
                print(f"ERROR flushing DLQ batch: {e}")
