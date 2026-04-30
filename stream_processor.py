import json
from kafka import KafkaConsumer, KafkaProducer

BOOTSTRAP_SERVERS = "host.docker.internal:29092"
INPUT_TOPIC       = "raw_transactions"
OUTPUT_TOPIC      = "clean_transactions"
DLQ_TOPIC         = "dead_letter_transactions"   # new: dead-letter queue
GROUP_ID          = "silver-finance-processor"

VALID_TX_TYPES = {"DEPOSIT", "WITHDRAWAL", "TRANSFER", "PAYMENT", "REFUND"}
VALID_CURRENCIES = {"USD", "EUR", "GBP", "PHP", "JPY"}
MAX_SINGLE_TX_AMOUNT = 100_000   # configurable threshold

consumer = KafkaConsumer(
    INPUT_TOPIC,
    bootstrap_servers=BOOTSTRAP_SERVERS,
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP_SERVERS,
    key_serializer=lambda k: k.encode("utf-8") if k else None,
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)


def validate_transaction(tx: dict) -> tuple[bool, list[str]]:
    """Return (is_valid, list_of_failure_reasons)."""
    reasons = []

    if not tx.get("customer_id"):
        reasons.append("missing_customer_id")
    if not tx.get("account_id"):
        reasons.append("missing_account_id")
    if tx.get("transaction_type") not in VALID_TX_TYPES:
        reasons.append(f"invalid_tx_type:{tx.get('transaction_type')}")
    if tx.get("currency") not in VALID_CURRENCIES:
        reasons.append(f"invalid_currency:{tx.get('currency')}")

    amount = tx.get("amount")
    if amount is None or amount <= 0:
        reasons.append("non_positive_amount")
    elif amount > MAX_SINGLE_TX_AMOUNT:
        reasons.append("amount_exceeds_limit")

    if not tx.get("transaction_timestamp"):
        reasons.append("missing_timestamp")

    return len(reasons) == 0, reasons


def enrich_transaction(tx: dict) -> dict:
    """Add computed / derived fields for the clean topic."""
    tx = tx.copy()
    # Classify transaction size
    amount = tx.get("amount", 0)
    if amount < 500:
        tx["amount_tier"] = "SMALL"
    elif amount < 10_000:
        tx["amount_tier"] = "MEDIUM"
    else:
        tx["amount_tier"] = "LARGE"

    # Mark high-risk
    tx["is_high_risk"] = tx.get("risk_flag") != "NONE"

    # Remove internal noise fields before forwarding downstream
    tx.pop("is_valid", None)
    tx.pop("invalid_field", None)

    return tx


print("Starting Silver Finance Stream Processor...")
for message in consumer:
    key = message.key
    tx  = message.value

    is_valid, reasons = validate_transaction(tx)

    if is_valid:
        clean_tx = enrich_transaction(tx)
        producer.send(topic=OUTPUT_TOPIC, key=key, value=clean_tx)
        print(
            f"FORWARDED | key={key} | type={tx['transaction_type']} "
            f"| amount={tx['amount']} {tx['currency']} "
            f"| tier={clean_tx['amount_tier']}"
        )
    else:
        # Route bad records to dead-letter queue instead of silently dropping
        dlq_payload = {**tx, "dlq_reasons": reasons}
        producer.send(topic=DLQ_TOPIC, key=key, value=dlq_payload)
        print(f"DLQ      | key={key} | reasons={reasons}")

    consumer.commit()
