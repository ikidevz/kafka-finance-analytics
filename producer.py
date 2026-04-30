import json
import random
import time
import uuid
from datetime import datetime, timedelta
from kafka import KafkaProducer

BOOTSTRAP_SERVERS = "host.docker.internal:29092"
TOPIC_NAME = "raw_transactions"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    key_serializer=lambda k: k.encode("utf-8") if k else None,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# ── Valid domain values ───────────────────────────────────────────────────────
TRANSACTION_TYPES  = ["DEPOSIT", "WITHDRAWAL", "TRANSFER", "PAYMENT", "REFUND"]
INVALID_TX_TYPES   = ["TOPUP", "SEND", "RECV", "DEBIT"]          # malformed values
CURRENCIES         = ["USD", "EUR", "GBP", "PHP", "JPY"]
CHANNELS           = ["MOBILE", "WEB", "ATM", "BRANCH", "API"]
RISK_FLAGS         = ["NONE", "VELOCITY", "GEO_MISMATCH", "LARGE_AMOUNT", "BLACKLIST"]
MERCHANTS          = [
    "Amazon", "Shopify", "Netflix", "Grab", "Lazada",
    "Shell", "SM Supermarket", "PayPal", "Stripe", None   # None = P2P / own-account
]
ACCOUNT_TYPES      = ["CHECKING", "SAVINGS", "CREDIT", "WALLET"]

ACCOUNTS = [f"ACC_{i:04d}" for i in range(1, 21)]      # 20 accounts
CUSTOMERS = [f"CUST_{i:03d}" for i in range(1, 11)]    # 10 customers


def random_timestamp_last_6_days() -> str:
    now  = datetime.utcnow()
    past = now - timedelta(days=6)
    delta = random.uniform(0, (now - past).total_seconds())
    return (past + timedelta(seconds=delta)).isoformat()


def generate_transaction():
    is_invalid    = random.random() < 0.20          # 20 % bad records
    customer_id   = random.choice(CUSTOMERS)
    account_id    = random.choice(ACCOUNTS)
    tx_type       = random.choice(TRANSACTION_TYPES)
    amount        = round(random.uniform(1, 50_000), 2)
    currency      = random.choice(CURRENCIES)
    channel       = random.choice(CHANNELS)
    merchant      = random.choice(MERCHANTS)
    risk_flag     = random.choices(RISK_FLAGS, weights=[70, 10, 8, 8, 4])[0]
    balance_after = round(random.uniform(0, 500_000), 2)

    # ── Optionally corrupt one field ──────────────────────────────────────────
    invalid_field = None
    if is_invalid:
        invalid_field = random.choice([
            "account_id",
            "transaction_type",
            "amount",
            "currency",
            "customer_id",
        ])

    event = {
        "transaction_id":   str(uuid.uuid4()),
        "customer_id":      None if invalid_field == "customer_id"       else customer_id,
        "account_id":       None if invalid_field == "account_id"        else account_id,
        "account_type":     random.choice(ACCOUNT_TYPES),
        "transaction_type": (
            random.choice(INVALID_TX_TYPES) if invalid_field == "transaction_type"
            else tx_type
        ),
        "amount": (
            round(random.uniform(-50_000, -1), 2) if invalid_field == "amount"
            else amount
        ),
        "currency":         None if invalid_field == "currency"          else currency,
        "channel":          channel,
        "merchant_name":    merchant,
        "counterpart_account": random.choice(ACCOUNTS) if tx_type in ("TRANSFER", "PAYMENT") else None,
        "risk_flag":        risk_flag,
        "balance_after":    balance_after,
        "is_international": currency != "USD",
        "transaction_timestamp": random_timestamp_last_6_days(),
        "processing_timestamp":  datetime.utcnow().isoformat(),
        "is_valid":         not is_invalid,
        "invalid_field":    invalid_field,
    }

    return event["account_id"] or event["customer_id"], event


print("Starting Finance Kafka Producer...")
while True:
    key, event = generate_transaction()
    producer.send(topic=TOPIC_NAME, key=key, value=event)
    print(
        f"Produced | key={key} | type={event['transaction_type']} "
        f"| amount={event['amount']} {event['currency']} "
        f"| valid={event['is_valid']}"
    )
    time.sleep(1)
