"""The ordered v1 input boundary shared by fitting and prediction."""

from math import log1p

from fraudstream.common.events import TransactionEvent

VERSION = 1
NAMES = ("log_amount_paise", "merchant_category", "channel")


def extract(event: TransactionEvent) -> dict[str, float | str]:
    if not isinstance(event, TransactionEvent):
        raise TypeError("Expected a validated TransactionEvent")
    return {
        "log_amount_paise": log1p(event.amount_minor),
        "merchant_category": event.merchant_category,
        "channel": event.channel,
    }
