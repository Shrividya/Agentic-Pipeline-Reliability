FAULTS = ["healthy", "schema_drift", "type_drift", "null_spike", "duplicate_keys", "empty_batch",
          "epoch_timestamps"]

TRANSACTION_TYPES = [
    "SALE",
    "REFUND",
    "VOID",
    "AUTH",
    "CAPTURE",
    "INCREMENTAL_AUTH",
    "TIP_ADJUST",
    "CHARGEBACK",
    "VERIFICATION",
    "BALANCE_INQUIRY",
    "CASH_BACK",
    "CASH_ADVANCE",
]

STATUSES = [
    "APPROVED",
    "DECLINED",
    "PENDING",
    "SETTLED",
    "VOIDED",
    "REFUNDED",
    "ERROR",
]

PAYMENT_METHODS = [
    "CREDIT_CARD",
    "DEBIT_CARD",
    "MOBILE_WALLET",
    "PREPAID_CARD",
    "GIFT_CARD",
]

CARD_BRANDS = [
    "VISA",
    "MASTERCARD",
    "AMEX",
    "DISCOVER",
    "JCB",
    "UNIONPAY",
]

POS_ENTRY_MODES = [
    "CONTACTLESS_EMV",
    "CHIP",
    "SWIPE",
    "FALLBACK_SWIPE",
    "KEYED",
    "CREDENTIAL_ON_FILE",
]

CVM_METHODS = [
    "NO_CVM",
    "PIN",
    "ONLINE_PIN",
    "OFFLINE_PIN",
    "SIGNATURE",
    "CDCVM",
]