"""Reusable check functions. Each returns a :class:`CheckResult` and never raises."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import asdict, dataclass

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

PASS, WARN, FAIL = "pass", "warn", "fail"


@dataclass(frozen=True)
class CheckResult:
    """Outcome of one check on one table partition."""

    table_name: str
    partition_key: str
    check_name: str
    status: str
    observed: float
    threshold: float
    message: str

    def as_row(self) -> dict:
        """Dict form for writing to ``ops.dq_results`` (numbers coerced to float)."""
        row = asdict(self)
        row["observed"] = float(row["observed"])
        row["threshold"] = float(row["threshold"])
        return row


def min_rows(df: DataFrame, table: str, part: str, minimum: int) -> CheckResult:
    """Fail when a partition has fewer than ``minimum`` rows (empty or truncated load)."""
    n = df.count()
    status = PASS if n >= minimum else FAIL
    return CheckResult(table, part, "min_rows", status, n, minimum, f"{n} rows (min {minimum})")


def no_nulls(df: DataFrame, table: str, part: str, columns: Sequence[str]) -> CheckResult:
    """Fail when any of ``columns`` is null in any row."""
    cond = F.lit(False)
    for c in columns:
        cond = cond | F.col(c).isNull()
    n = df.filter(cond).count()
    return CheckResult(
        table,
        part,
        "no_nulls",
        PASS if n == 0 else FAIL,
        n,
        0,
        f"{n} rows with nulls in {', '.join(columns)}",
    )


def unique(df: DataFrame, table: str, part: str, keys: Sequence[str]) -> CheckResult:
    """Fail when ``keys`` do not identify rows uniquely."""
    dupes = df.groupBy(*keys).count().filter("count > 1").count()
    return CheckResult(
        table,
        part,
        f"unique({','.join(keys)})",
        PASS if dupes == 0 else FAIL,
        dupes,
        0,
        f"{dupes} duplicated keys",
    )


def accepted_values(
    df: DataFrame, table: str, part: str, column: str, allowed: Sequence[str]
) -> CheckResult:
    """Fail when ``column`` holds a value outside ``allowed``."""
    n = df.filter(~F.col(column).isin(*allowed) | F.col(column).isNull()).count()
    return CheckResult(
        table,
        part,
        f"accepted_values({column})",
        PASS if n == 0 else FAIL,
        n,
        0,
        f"{n} rows outside {sorted(allowed)}",
    )


def value_between(
    df: DataFrame, table: str, part: str, column: str, low: float, high: float
) -> CheckResult:
    """Fail when non-null values of ``column`` fall outside ``[low, high]``."""
    n = df.filter(F.col(column).isNotNull() & ~F.col(column).between(low, high)).count()
    return CheckResult(
        table,
        part,
        f"between({column},{low},{high})",
        PASS if n == 0 else FAIL,
        n,
        0,
        f"{n} rows outside range",
    )


def schema_matches(schema: StructType, table: str, expected: Mapping[str, str]) -> CheckResult:
    """Fail on missing columns or changed types; extra columns only warn.

    ``expected`` maps column name to Spark simple type string (``"string"``, ``"bigint"``).
    """
    actual = {f.name: f.dataType.simpleString() for f in schema.fields}
    missing = [c for c in expected if c not in actual]
    changed = [c for c, t in expected.items() if c in actual and actual[c] != t]
    extra = [c for c in actual if c not in expected]
    if missing or changed:
        status = FAIL
    elif extra:
        status = WARN
    else:
        status = PASS
    msg = f"missing={missing} changed={changed} extra={extra}"
    return CheckResult(table, "*", "schema", status, len(missing) + len(changed), 0, msg)


def ratio_at_most(
    name: str,
    table: str,
    part: str,
    numerator: float,
    denominator: float,
    warn_above: float,
    fail_above: float,
) -> CheckResult:
    """Grade a rate that should stay low (e.g. quarantine rate)."""
    ratio = numerator / denominator if denominator else 0.0
    if ratio > fail_above:
        status = FAIL
    elif ratio > warn_above:
        status = WARN
    else:
        status = PASS
    return CheckResult(
        table, part, name, status, round(ratio, 6), fail_above, f"{numerator:.0f}/{denominator:.0f}"
    )


def ratio_at_least(
    name: str, table: str, part: str, numerator: float, denominator: float, minimum: float
) -> CheckResult:
    """Fail when a completeness ratio drops below ``minimum``."""
    ratio = numerator / denominator if denominator else 1.0
    return CheckResult(
        table,
        part,
        name,
        PASS if ratio >= minimum else FAIL,
        round(ratio, 6),
        minimum,
        f"{numerator:.0f}/{denominator:.0f}",
    )


def equal_counts(
    name: str, table: str, part: str, left: float, right: float, tolerance: float = 0.0
) -> CheckResult:
    """Reconciliation: two totals that must agree (within ``tolerance`` relative error)."""
    diff = abs(left - right)
    rel = diff / right if right else (0.0 if diff == 0 else 1.0)
    return CheckResult(
        table,
        part,
        name,
        PASS if rel <= tolerance else FAIL,
        diff,
        tolerance,
        f"left={left:.0f} right={right:.0f}",
    )
