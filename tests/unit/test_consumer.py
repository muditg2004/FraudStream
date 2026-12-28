from decimal import Decimal
from threading import Event
from unittest.mock import Mock

import pytest
from confluent_kafka import TopicPartition
from pydantic import ValidationError

from fraudstream.common.config import Rules
from fraudstream.common.events import TransactionEvent
from fraudstream.consumer.stream import Counters, InvalidRecord, consume, handle
from fraudstream.detection.policy import decide
from fraudstream.features.history import History

pytestmark = pytest.mark.unit


def observed(**changes):
    return History(
        **(
            dict(
                prior_count=15,
                count_5m=0,
                count_1h=15,
                amount_1h_minor=1500,
                mean_minor=100,
                amount_ratio=1,
                device_seen=True,
                late_event=False,
            )
            | changes
        )
    )


@pytest.mark.parametrize(
    "score,count,rule,level,final",
    [
        (0.4, 0, 0, "LOW", 0),
        (0.5, 0, 0, "MEDIUM", 0.5),
        (0.4, 5, 0.5, "MEDIUM", 0.5),
        (0.5, 5, 0.5, "HIGH", 1),
        (0.4, 10, 1, "HIGH", 1),
        (0.5, 10, 1, "HIGH", 1),
    ],
)
def test_policy(score, count, rule, level, final):
    h = observed(count_5m=count)
    result = decide(h, score, 0.5, Rules())
    assert result == decide(h, score, 0.5, Rules())
    assert (result.rule_score, result.level, result.final_score) == (rule, level, final)
    codes = {r["code"] for r in result.reasons}
    assert ("ML_THRESHOLD_MET" in codes) == (score >= 0.5)
    assert ("STRONG_EVIDENCE" in codes) == (rule == 1)
    assert ("BEHAVIOR_TRIGGERED" in codes) == (rule > 0)


def test_evidence():
    h = observed(prior_count=4, amount_ratio=Decimal("6"), device_seen=False)
    result = decide(h, 0.1, 0.5, Rules())
    assert result.level == "LOW" and result.reasons[0]["code"] == "INSUFFICIENT_HISTORY"
    for ratio, level in [(3, "MEDIUM"), (6, "HIGH")]:
        result = decide(
            observed(device_seen=False, amount_ratio=ratio), 0.1, 0.5, Rules()
        )
        assert result.level == level
        assert result.reasons[0]["observed"] == str(ratio)
        assert result.reasons[1]["code"] == "UNFAMILIAR_DEVICE"
    with pytest.raises(ValidationError):
        Rules(velocity=10)
    with pytest.raises(ValidationError):
        Rules(spend_ratio=float("inf"))
    for score in (-1, 1.1, float("nan")):
        with pytest.raises(ValueError):
            decide(h, score, 0.5, Rules())


@pytest.mark.parametrize("payload", [None, b"{}", b"not-json", b"\xff"])
def test_bad_message(payload):
    message = Mock()
    message.value.return_value = payload
    consumer = Mock()
    processor = Mock()
    stats = Counters()
    with pytest.raises(InvalidRecord):
        handle(consumer, message, processor, stats)
    assert stats.invalid == 1
    processor.process.assert_not_called()
    consumer.commit.assert_not_called()


@pytest.mark.parametrize(
    "failure",
    [
        RuntimeError(),
        [Mock(error="partition error")],
        [],
        [TopicPartition("other", 2, 18)],
        [TopicPartition("events", 1, 18)],
        [TopicPartition("events", 2, 17)],
        [TopicPartition("events", 2, 19)],
    ],
)
def test_unconfirmed_offset(event, failure):
    msg = Mock()
    msg.key.return_value = event["account_id"].encode()
    msg.value.return_value = TransactionEvent(**event).model_dump_json().encode()
    msg.topic.return_value = "events"
    msg.partition.return_value = 2
    msg.offset.return_value = 17
    msg.error.return_value = None
    consumer = Mock()
    consumer.poll.return_value = msg
    consumer.subscribe.side_effect = lambda topics, **kwargs: kwargs["on_assign"](
        consumer, [TopicPartition("events", 2)]
    )
    if isinstance(failure, list):
        consumer.commit.return_value = failure
    else:
        consumer.commit.side_effect = failure
    processor = Mock()
    processor.process.return_value = "MEDIUM"
    stats = Counters()
    with pytest.raises(RuntimeError):
        consume(consumer, "events", processor, stats, Event(), count=2)
    consumer.poll.assert_called_once()
    consumer.close.assert_called_once()
    consumer.commit.assert_called_once_with(
        offsets=[TopicPartition("events", 2, 18)], asynchronous=False
    )
    assert consumer.commit.call_args.kwargs["offsets"][0].offset == 18
    assert stats.processed == stats.alerts == stats.commit_failures == 1
    assert stats.committed_offsets == 0
