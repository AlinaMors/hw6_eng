"""Skill normalization shared by the Spark pipeline and its regression checks."""

from pyspark.sql import Column, functions as F


# Match Python str.strip()'s Unicode White_Space characters, including tabs and
# non-breaking spaces. Spark trim() only removes ordinary ASCII spaces.
PYTHON_STRIP_PATTERN = (
    r"^[\t\n\x0b\f\r\x1c-\x20\u0085\u00a0\u1680\u2000-\u200a"
    r"\u2028\u2029\u202f\u205f\u3000]+|"
    r"[\t\n\x0b\f\r\x1c-\x20\u0085\u00a0\u1680\u2000-\u200a"
    r"\u2028\u2029\u202f\u205f\u3000]+$"
)


def python_strip(value: Column) -> Column:
    """Trim the same whitespace characters removed by Python ``str.strip``."""
    return F.regexp_replace(value, PYTHON_STRIP_PATTERN, "")


def _skill_tokens(raw: Column) -> tuple[Column, Column, Column]:
    tokens = F.split(F.coalesce(raw, F.lit("")), ";", -1)
    normalized = F.transform(tokens, lambda item: F.lower(python_strip(item)))
    nonempty = F.filter(normalized, lambda item: item != "")
    return tokens, normalized, nonempty


def normalized_skills(raw: Column) -> Column:
    """Return sorted, lower-case, stripped, unique skills from a semicolon list."""
    _, _, nonempty = _skill_tokens(raw)
    return F.array_sort(F.array_distinct(nonempty))


def skill_token_diagnostics(raw: Column) -> dict[str, Column]:
    """Return per-row counts of source anomalies removed by normalization."""
    tokens, normalized, nonempty = _skill_tokens(raw)
    noncanonical = F.filter(
        F.zip_with(tokens, normalized, lambda original, clean: original != clean),
        lambda changed: changed,
    )
    duplicates = F.size(nonempty) - F.size(F.array_distinct(nonempty))
    return {
        "source_empty_skill_tokens": F.size(
            F.filter(normalized, lambda item: item == "")
        ),
        "source_duplicate_skill_tokens": duplicates,
        "source_noncanonical_skill_tokens": F.size(noncanonical),
    }
