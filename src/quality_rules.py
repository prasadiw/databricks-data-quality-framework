"""
A small, reusable DQ "rule engine" -- generic functions that any layer
(Bronze/Silver/Gold) or any table can call. This is the same idea behind
Databricks Labs DQX / Great Expectations: a library of composable checks
that return structured results rather than each test hand-rolling its
own assertion logic.

Every check function returns a DQCheckResult so results can be:
  - asserted on directly in pytest
  - aggregated into a data quality scorecard
  - written out to a quarantine / DQ-results Delta table in a real job
"""

from dataclasses import dataclass
from typing import List
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

@dataclass
class DQCheckResult:
    check_name: str
    passed: bool
    failed_row_count: int
    total_row_count: int
    details: str = ""

    @property
    def failure_rate(self) -> float:
        if self.total_row_count == 0:
            return 0.0
        return round(self.failed_row_count / self.total_row_count, 4)

    def __repr__(self):
        status = "PASS" if self.passed else "FAIL"
        return (
            f"[{status}] {self.check_name} "
            f"({self.failed_row_count}/{self.total_row_count} rows failed, "
            f"{self.failure_rate:.1%}) {self.details}"
        )

def check_not_null(df: DataFrame, columns: List[str], check_name: str = None) -> DQCheckResult:
    """Completeness check: fails if any of `columns` contains nulls."""
    total = df.count()
    cond = None
    for c in columns:
        c_cond = F.col(c).isNull()
        cond = c_cond if cond is None else (cond | c_cond)
    failed = df.filter(cond).count() if cond is not None else 0
    return DQCheckResult(
        check_name=check_name or f"not_null({columns})",
        passed=failed == 0,
        failed_row_count=failed,
        total_row_count=total,
        details=f"columns checked: {columns}",
    )

def check_unique(df: DataFrame, columns: List[str], check_name: str = None) -> DQCheckResult:
    """Uniqueness check: fails if the combination of `columns` has duplicates."""
    total = df.count()
    dupe_count = (
        df.groupBy(*columns)
        .count()
        .filter(F.col("count") > 1)
        .agg(F.sum("count"))
        .collect()[0][0]
    ) or 0
    return DQCheckResult(
        check_name=check_name or f"unique({columns})",
        passed=dupe_count == 0,
        failed_row_count=int(dupe_count),
        total_row_count=total,
        details=f"key columns: {columns}",
    )


def check_referential_integrity(
    child_df: DataFrame,
    child_key: str,
    parent_df: DataFrame,
    parent_key: str,
    check_name: str = None,
) -> DQCheckResult:
    """Foreign-key check: every non-null child_key value must exist in parent_df."""
    total = child_df.count()
    orphans = child_df.join(
        parent_df.select(F.col(parent_key).alias("_parent_key")).distinct(),
        child_df[child_key] == F.col("_parent_key"),
        "left_anti",
    ).filter(F.col(child_key).isNotNull())
    failed = orphans.count()
    return DQCheckResult(
        check_name=check_name or f"referential_integrity({child_key} -> {parent_key})",
        passed=failed == 0,
        failed_row_count=failed,
        total_row_count=total,
        details=f"{failed} orphan rows referencing missing {parent_key}",
    )
