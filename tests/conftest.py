import pytest


@pytest.fixture
def event():
    return dict(
        schema_version=1,
        transaction_id="b9a73a41-201a-4d51-a789-7b842f81ac02",
        account_id="ACC-000124",
        event_time="2026-12-25T18:00:00Z",
        amount_minor=125000,
        currency="INR",
        merchant_id="MER-0042",
        merchant_category="electronics",
        channel="online",
        country="IN",
        device_id="DEV-0082",
    )
