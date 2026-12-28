import json
from base64 import b64decode, urlsafe_b64encode
from datetime import UTC, datetime
from hashlib import sha256
from uuid import UUID

from fastapi import HTTPException

from fraudstream.api.schemas import Filters


def encode(filters: Filters, stamp: datetime, key: UUID) -> str:
    params = filters.model_dump_json(exclude={"limit", "cursor"}, exclude_none=True)
    fields = [
        1,
        type(filters).__name__,
        sha256(params.encode()).hexdigest(),
        stamp.astimezone(UTC).isoformat(),
        str(key),
    ]
    return (
        urlsafe_b64encode(json.dumps(fields, separators=(",", ":")).encode())
        .decode()
        .rstrip("=")
    )


def decode(filters: Filters):
    token = filters.cursor
    try:
        raw = b64decode(token + "=" * (-len(token) % 4), altchars=b"-_", validate=True)
        version, endpoint, _, date, identifier = json.loads(raw.decode("ascii"))
        if (
            type(version) is not int
            or version != 1
            or endpoint != type(filters).__name__
        ):
            raise ValueError
        stamp = datetime.fromisoformat(date)
        key = UUID(identifier)
        # Canonical re-encoding binds the normalized filters and rejects alternate spellings.
        if not stamp.tzinfo or token != encode(filters, stamp, key):
            raise ValueError
        return stamp, key
    except (ValueError, TypeError, AttributeError, OverflowError):
        raise HTTPException(422, "invalid cursor") from None
