"""
gold_aggregator.py
──────────────────
Gold Layer — reads from TRANSACTIONS_SILVER in Snowflake and writes
three business-ready aggregation tables:

  GOLD_DAILY_CUSTOMER_SUMMARY   — daily spend/volume per customer
  GOLD_RISK_CHANNEL_SUMMARY     — high-risk transaction counts by channel
  GOLD_MERCHANT_VOLUME          — revenue and volume by merchant & currency

Run this on a schedule (e.g. every 5 minutes via cron or Airflow)
or as a one-shot after the Silver consumer has loaded a batch.
"""

import snowflake.connector
import pandas as pd
from snowflake.connector.pandas_tools import write_pandas
from datetime import datetime

SNOWFLAKE_CONFIG = {
    "user":      "<<USERNAME>>",
    "password":  "<<PASSWORD>>",
    "account":   "<<ACCOUNT>>",
    "warehouse": "COMPUTE_WH",
    "database":  "KAFKA_DB",
    "schema":    "FINANCE_STREAMING",
}

# ── Connect ───────────────────────────────────────────────────────────────────
sf_conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
cursor = sf_conn.cursor()
print(f"[{datetime.utcnow().isoformat()}] Connected to Snowflake — starting Gold aggregation...")


# ── Helper ────────────────────────────────────────────────────────────────────
def run_query(sql: str) -> pd.DataFrame:
    cursor.execute(sql)
    return cursor.fetch_pandas_all()


def upsert_gold(df: pd.DataFrame, table: str, merge_keys: list[str]):
    """
    Simple upsert pattern:
      1. Write the new aggregation to a temp staging table.
      2. MERGE into the Gold table on the given keys.
    This avoids duplicate rows on repeated runs.
    """
    stage_table = f"{table}_STAGE"

    # Drop + recreate staging table each run
    cursor.execute(f"DROP TABLE IF EXISTS {stage_table}")
    df.columns = [c.upper() for c in df.columns]
    df["REFRESHED_AT"] = datetime.utcnow().isoformat()

    success, _, nrows, _ = write_pandas(
        conn=sf_conn, df=df, table_name=stage_table, auto_create_table=True
    )
    if not success:
        raise Exception(f"Staging write failed for {stage_table}")

    # Build MERGE keys predicate
    on_clause = " AND ".join([f"t.{k} = s.{k}" for k in merge_keys])
    set_clause = ", ".join([
        f"t.{c} = s.{c}" for c in df.columns if c not in merge_keys
    ])
    insert_cols = ", ".join(df.columns)
    insert_vals = ", ".join([f"s.{c}" for c in df.columns])

    merge_sql = f"""
        MERGE INTO {table} t
        USING {stage_table} s
        ON {on_clause}
        WHEN MATCHED THEN
            UPDATE SET {set_clause}
        WHEN NOT MATCHED THEN
            INSERT ({insert_cols}) VALUES ({insert_vals})
    """
    cursor.execute(merge_sql)
    print(f"  ✓ {table} — {nrows} rows upserted")


# ─────────────────────────────────────────────────────────────────────────────
# GOLD TABLE 1: Daily Customer Spending Summary
# ─────────────────────────────────────────────────────────────────────────────
print("\n[1/3] Aggregating GOLD_DAILY_CUSTOMER_SUMMARY...")

daily_customer_sql = """
    SELECT
        DATE(TRANSACTION_TIMESTAMP)          AS transaction_date,
        CUSTOMER_ID,
        COUNT(*)                             AS total_transactions,
        SUM(AMOUNT)                          AS total_amount,
        AVG(AMOUNT)                          AS avg_amount,
        MAX(AMOUNT)                          AS max_amount,
        MIN(AMOUNT)                          AS min_amount,
        COUNT(CASE WHEN TRANSACTION_TYPE = 'DEPOSIT'    THEN 1 END) AS deposit_count,
        COUNT(CASE WHEN TRANSACTION_TYPE = 'WITHDRAWAL' THEN 1 END) AS withdrawal_count,
        COUNT(CASE WHEN TRANSACTION_TYPE = 'TRANSFER'   THEN 1 END) AS transfer_count,
        COUNT(CASE WHEN TRANSACTION_TYPE = 'PAYMENT'    THEN 1 END) AS payment_count,
        COUNT(CASE WHEN TRANSACTION_TYPE = 'REFUND'     THEN 1 END) AS refund_count,
        COUNT(CASE WHEN IS_HIGH_RISK = TRUE THEN 1 END)             AS high_risk_count,
        COUNT(CASE WHEN IS_INTERNATIONAL = TRUE THEN 1 END)         AS international_count,
        COUNT(DISTINCT ACCOUNT_ID)           AS unique_accounts_used,
        COUNT(DISTINCT CURRENCY)             AS unique_currencies_used
    FROM TRANSACTIONS_SILVER
    GROUP BY 1, 2
    ORDER BY 1 DESC, 3 DESC
"""

df_daily = run_query(daily_customer_sql)
upsert_gold(df_daily, "GOLD_DAILY_CUSTOMER_SUMMARY",
            ["TRANSACTION_DATE", "CUSTOMER_ID"])


# ─────────────────────────────────────────────────────────────────────────────
# GOLD TABLE 2: Risk & Channel Summary
# ─────────────────────────────────────────────────────────────────────────────
print("\n[2/3] Aggregating GOLD_RISK_CHANNEL_SUMMARY...")

risk_channel_sql = """
    SELECT
        DATE(TRANSACTION_TIMESTAMP)          AS transaction_date,
        CHANNEL,
        RISK_FLAG,
        COUNT(*)                             AS total_transactions,
        SUM(AMOUNT)                          AS total_amount,
        AVG(AMOUNT)                          AS avg_amount,
        COUNT(CASE WHEN IS_HIGH_RISK = TRUE THEN 1 END) AS high_risk_count,
        COUNT(CASE WHEN AMOUNT_TIER = 'LARGE' THEN 1 END) AS large_tx_count,
        COUNT(CASE WHEN IS_INTERNATIONAL = TRUE THEN 1 END) AS international_count,
        COUNT(DISTINCT CUSTOMER_ID)          AS unique_customers,
        COUNT(DISTINCT ACCOUNT_ID)           AS unique_accounts
    FROM TRANSACTIONS_SILVER
    GROUP BY 1, 2, 3
    ORDER BY 1 DESC, 4 DESC
"""

df_risk = run_query(risk_channel_sql)
upsert_gold(df_risk, "GOLD_RISK_CHANNEL_SUMMARY", [
            "TRANSACTION_DATE", "CHANNEL", "RISK_FLAG"])


# ─────────────────────────────────────────────────────────────────────────────
# GOLD TABLE 3: Merchant Revenue & Volume
# ─────────────────────────────────────────────────────────────────────────────
print("\n[3/3] Aggregating GOLD_MERCHANT_VOLUME...")

merchant_sql = """
    SELECT
        DATE(TRANSACTION_TIMESTAMP)          AS transaction_date,
        COALESCE(MERCHANT_NAME, 'P2P/Own')   AS merchant_name,
        CURRENCY,
        COUNT(*)                             AS total_transactions,
        SUM(AMOUNT)                          AS total_revenue,
        AVG(AMOUNT)                          AS avg_transaction_value,
        MAX(AMOUNT)                          AS max_transaction_value,
        COUNT(CASE WHEN AMOUNT_TIER = 'SMALL'  THEN 1 END) AS small_tx_count,
        COUNT(CASE WHEN AMOUNT_TIER = 'MEDIUM' THEN 1 END) AS medium_tx_count,
        COUNT(CASE WHEN AMOUNT_TIER = 'LARGE'  THEN 1 END) AS large_tx_count,
        COUNT(DISTINCT CUSTOMER_ID)          AS unique_customers
    FROM TRANSACTIONS_SILVER
    WHERE TRANSACTION_TYPE IN ('PAYMENT', 'PURCHASE', 'DEPOSIT')
    GROUP BY 1, 2, 3
    ORDER BY 1 DESC, 5 DESC
"""

df_merchant = run_query(merchant_sql)
upsert_gold(df_merchant, "GOLD_MERCHANT_VOLUME", [
            "TRANSACTION_DATE", "MERCHANT_NAME", "CURRENCY"])


# ─────────────────────────────────────────────────────────────────────────────
print(f"\n[{datetime.utcnow().isoformat()}] Gold aggregation complete.")
cursor.close()
sf_conn.close()
