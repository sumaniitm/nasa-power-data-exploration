"""'Versus normal' arithmetic and wording. Pure functions, unit-tested directly."""

from __future__ import annotations

from dataclasses import dataclass

MINUS = "−"  # typographic minus for labels


@dataclass(frozen=True)
class Comparison:
    normal_full_month: float | None   # 2010–2020 average for the whole calendar month
    normal_comparable: float | None   # what the value is compared against (pro-rata for partial rainfall totals)
    prorated: bool
    difference: float | None          # value - normal_comparable, in the metric's unit
    difference_pct: float | None      # rainfall only: difference / normal_comparable
    direction: str | None             # 'above' | 'below' | 'normal' | None
    label: str                        # e.g. '+1.2 °C vs normal', '−18% vs normal (−4 mm)'


def _signed(x: float, decimals: int) -> str:
    s = f"{x:+.{decimals}f}"
    return s.replace("-", MINUS)


def compare(metric: str, value: float | None, normal: float | None, days: int, days_in_month: int,
            decimals: int = 2) -> Comparison:
    """Compare a month's value with its 2010–2020 normal.

    Temperature (average daily high) is an average, so a partial month compares directly
    with the full-month normal. Rainfall is a total, so a partial month compares with the
    normal pro-rated to the days covered (normal × days / days_in_month).
    Labels show values to `decimals` places and percentages to one.
    """
    if value is None or normal is None:
        return Comparison(normal, None, False, None, None, None, "no normal available")

    if metric == "temperature":
        diff = value - normal
        direction = "normal" if abs(diff) < 0.05 else ("above" if diff > 0 else "below")
        return Comparison(normal, normal, False, diff, None, direction, f"{_signed(diff, decimals)} °C vs normal")

    prorated = days < days_in_month
    comparable = normal * days / days_in_month if prorated else normal
    diff = value - comparable
    pct = diff / comparable if comparable > 0 else None
    if pct is None:
        direction, label = ("normal" if abs(diff) < 0.5 else "above"), f"{_signed(diff, decimals)} mm vs normal"
    else:
        direction = "normal" if abs(pct) < 0.005 else ("above" if pct > 0 else "below")
        label = f"{_signed(pct * 100, 1)}% vs normal ({_signed(diff, decimals)} mm)"
    if prorated:
        label += " to date"
    return Comparison(normal, comparable, prorated, diff, pct, direction, label)
