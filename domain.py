"""Pure business rules shared by the independent checks and regression tests.

The high-volume pipeline expresses the same rules as native Spark SQL
expressions; these Python functions make the rules independently testable.
"""

from __future__ import annotations

import itertools
import math
import re
import statistics
from collections.abc import Iterable, Mapping, Sequence
from typing import Any


ROLE = "Программист, разработчик"
PATTERN = r"(^|[^a-zа-яё])(android|ios|flutter|mobile|мобильн[а-яё]*)([^a-zа-яё]|$)|react\s+native|kotlin\s+multiplatform"
MIN_SALARY_RUB = 10_000.0
MAX_SALARY_RUB = 2_000_000.0
ANNUAL_TAX_THRESHOLD_RUB = 5_000_000.0


def normalize_skills(value: str | None) -> list[str]:
    """Normalize a semicolon separated list like Python ``strip/lower/set``."""
    if not value:
        return []
    return sorted({part.strip().lower() for part in value.split(";") if part.strip()})


def skill_diagnostics(value: str | None) -> dict[str, int]:
    """Count empty, repeated and non-canonical source tokens before cleanup."""
    tokens = (value or "").split(";")
    normalized = [token.strip().lower() for token in tokens]
    nonempty = [token for token in normalized if token]
    return {
        "empty_tokens": sum(token == "" for token in normalized),
        "duplicate_tokens": len(nonempty) - len(set(nonempty)),
        "noncanonical_tokens": sum(old != new for old, new in zip(tokens, normalized)),
    }


def skill_stacks(skills: Iterable[str], max_size: int = 3) -> list[tuple[str, ...]]:
    """Return unique canonical skill combinations of sizes 1..max_size."""
    if max_size < 1:
        return []
    unique = sorted({skill.strip().lower() for skill in skills if skill and skill.strip()})
    return [stack for size in range(1, min(max_size, len(unique)) + 1)
            for stack in itertools.combinations(unique, size)]


def is_mobile_vacancy(role: str | None, name: str | None) -> bool:
    """Apply the variant 9 role/title rule used to assign the target label."""
    return bool(role == ROLE and re.search(PATTERN, (name or "").lower()))


def salary_bounds(salary_from: Any, salary_to: Any) -> tuple[float | None, float | None] | None:
    """Parse a positive, finite, non-reversed salary interval; blank is absent."""
    def parse(value: Any) -> float | None:
        if value is None or str(value).strip() == "":
            return None
        try:
            result = float(value)
        except (TypeError, ValueError, OverflowError):
            raise ValueError(f"Некорректная граница зарплаты: {value!r}") from None
        if not math.isfinite(result) or result <= 0:
            raise ValueError(f"Граница зарплаты должна быть конечной и положительной: {value!r}")
        return result

    low, high = parse(salary_from), parse(salary_to)
    if low is None and high is None:
        return None
    if low is not None and high is not None and low > high:
        raise ValueError("Нижняя граница зарплаты выше верхней")
    return low, high


def midpoint_salary(salary_from: Any, salary_to: Any) -> float | None:
    """Return interval midpoint or the one available bound, else ``None``."""
    bounds = salary_bounds(salary_from, salary_to)
    if bounds is None:
        return None
    low, high = bounds
    if low is not None and high is not None:
        return (low + high) / 2.0
    return low if low is not None else high


def net_monthly_rub(
    monthly_amount: Any,
    currency: str | None,
    gross: bool | None,
    fx_rate: Any = None,
    *,
    months_per_year: int = 12,
    tax_threshold_rub: float = ANNUAL_TAX_THRESHOLD_RUB,
) -> float | None:
    """Convert to RUB and, for gross salaries, estimate monthly pay after NDFL.

    The tax rule matches the 2023–2024 data assumption: 13% through 5 million
    annual RUB income and 15% above it, assuming twelve equal monthly salaries.
    """
    if monthly_amount is None or gross not in (True, False) or not currency:
        return None
    try:
        amount = float(monthly_amount)
        rate = 1.0 if currency.upper() in {"RUR", "RUB"} else float(fx_rate)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(amount) or amount <= 0 or not math.isfinite(rate) or rate <= 0:
        return None
    monthly_rub = amount * rate
    if not math.isfinite(monthly_rub):
        return None
    if not gross:
        return monthly_rub
    if months_per_year <= 0 or tax_threshold_rub < 0:
        raise ValueError("Параметры расчёта налога должны быть неотрицательными")
    annual = monthly_rub * months_per_year
    taxable_at_13 = min(annual, tax_threshold_rub)
    taxable_at_15 = max(annual - tax_threshold_rub, 0.0)
    annual_tax = taxable_at_13 * 0.13 + taxable_at_15 * 0.15
    return monthly_rub - annual_tax / months_per_year


def median_if_minimum(values: Iterable[float | None], minimum: int) -> float | None:
    """Return the median only when at least ``minimum`` usable values exist."""
    if minimum < 1:
        raise ValueError("Минимальное число наблюдений должно быть положительным")
    usable = [float(value) for value in values if value is not None]
    if len(usable) < minimum:
        return None
    return float(statistics.median(usable))


def ranked_top10(
    rows: Iterable[Mapping[str, Any]],
    *,
    limit: int = 10,
    count_field: str = "vacancy_count",
    skills_field: str = "skills",
) -> list[Mapping[str, Any]]:
    """Sort by descending frequency, then canonical skill tuple for stable ties."""
    return sorted(
        rows,
        key=lambda row: (-int(row[count_field]), tuple(row[skills_field])),
    )[:limit]

