from dataclasses import dataclass
from decimal import Decimal
from math import isfinite

from fraudstream.common.config import Rules
from fraudstream.features.history import History

POLICY_VERSION = "hybrid-v1"


@dataclass(frozen=True)
class Decision:
    level: str
    final_score: float
    rule_score: float
    ml_positive: bool
    reasons: list[dict]


def indicators(h: History, rules: Rules) -> list[dict]:
    reasons = []
    if h.count_5m >= rules.velocity:
        reasons.append(
            dict(
                code="VELOCITY",
                strong=h.count_5m >= rules.strong_velocity,
                observed=h.count_5m,
            )
        )
    if h.prior_count >= rules.min_history:
        if h.amount_ratio is not None and h.amount_ratio >= Decimal(
            str(rules.spend_ratio)
        ):
            reasons.append(
                dict(
                    code="SPENDING",
                    strong=h.amount_ratio >= Decimal(str(rules.strong_spend_ratio)),
                    observed=str(h.amount_ratio),
                )
            )
        if h.device_seen is False:
            reasons.append(
                dict(code="UNFAMILIAR_DEVICE", strong=False, prior_count=h.prior_count)
            )
    return reasons


def decide(h: History, score: float, threshold: float, rules: Rules) -> Decision:
    if not all(isfinite(v) and 0 <= v <= 1 for v in (score, threshold)):
        raise ValueError("Invalid ML signal")
    positive = score >= threshold
    reasons = indicators(h, rules)
    triggered = bool(reasons)
    strong = any(r["strong"] for r in reasons)
    if triggered:
        reasons.append({"code": "BEHAVIOR_TRIGGERED"})
    if strong:
        reasons.append({"code": "STRONG_EVIDENCE"})
    if positive:
        reasons.append(dict(code="ML_THRESHOLD_MET", score=score, threshold=threshold))
    if h.prior_count < rules.min_history:
        reasons.append(
            dict(
                code="INSUFFICIENT_HISTORY",
                prior_count=h.prior_count,
                required=rules.min_history,
            )
        )
    if strong or (positive and triggered):
        level, final = "HIGH", 1.0
    elif positive or triggered:
        level, final = "MEDIUM", 0.5
    else:
        level, final = "LOW", 0.0
    return Decision(
        level, final, 1.0 if strong else 0.5 if triggered else 0.0, positive, reasons
    )
