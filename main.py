from dataclasses import dataclass, field
from datetime import datetime
from typing import List, Dict, Any, Callable
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, count, current_timestamp


@dataclass
class DQResult:
    """Standardized result from a DQ check"""
    table_name: str
    check_name: str
    result: int = 0
    passed: bool = False
    details: Dict[str, Any] = field(default_factory=dict)


class DQChecks:
    """Data quality checker with extensible registry pattern"""
    _checks: List[Callable[["DQChecks"], DQResult]] = []

    def __init__(
        self,
        df: DataFrame,
        table_name: str,
        primary_keys: List[str] | None = None,
    ) -> None:
        self.df: DataFrame = df
        self.table_name: str = table_name
        self.primary_keys: List[str] = primary_keys or []

    @classmethod
    def register(cls, func: Callable[["DQChecks"], DQResult]) -> Callable[["DQChecks"], DQResult]:
        """Decorator to register a check"""
        cls._checks.append(func)
        return func

    def run_all(self) -> List[DQResult]:
        """Execute all registered checks with error handling"""
        results: List[DQResult] = []
        for check in self._checks:
            try:
                results.append(check(self))
            except Exception as e:
                results.append(
                    DQResult(
                        table_name=self.table_name,
                        check_name=check.__name__,
                        passed=False,
                        details={"error": str(e), "error_type": type(e).__name__},
                    )
                )
        return results


# --- Registered checks (add new checks below) ---

@DQChecks.register
def check_row_count(ctx: DQChecks) -> DQResult:
    """Check that table has at least one row"""
    count: int = ctx.df.count()
    return DQResult(
        table_name=ctx.table_name,
        check_name="row_count",
        result=count,
        passed=count > 0,
        details={"count": count},
    )


@DQChecks.register
def check_pk_unique(ctx: DQChecks) -> DQResult:
    """Check that primary keys are unique"""
    if not ctx.primary_keys:
        return DQResult(
            table_name=ctx.table_name,
            check_name="pk_unique",
            passed=True,
            details={"skipped": "no pk defined"},
        )
    total: int = ctx.df.count()
    distinct: int = ctx.df.select(ctx.primary_keys).distinct().count()
    duplicates: int = total - distinct
    return DQResult(
        table_name=ctx.table_name,
        check_name="pk_unique",
        result=duplicates,
        passed=duplicates == 0,
        details={"total": total, "distinct": distinct, "duplicates": duplicates},
    )


@DQChecks.register
def check_null_columns(ctx: DQChecks) -> DQResult:
    """Check for columns that are completely null (single Spark job)"""
    # count() excludes nulls, so columns with count=0 are fully null
    aggs = [count(col(c)).alias(c) for c in ctx.df.columns]
    counts = ctx.df.agg(*aggs).collect()[0]
    null_cols: List[str] = [c for c in ctx.df.columns if counts[c] == 0]
    return DQResult(
        table_name=ctx.table_name,
        check_name="null_columns",
        result=len(null_cols),
        passed=len(null_cols) == 0,
        details={"null_columns": null_cols},
    )


@DQChecks.register
def check_has_current_rows(ctx: DQChecks) -> DQResult:
    """Check that table has at least one row where IsRowCurrent == 1"""
    if "IsRowCurrent" not in ctx.df.columns:
        return DQResult(
            table_name=ctx.table_name,
            check_name="has_current_rows",
            details={"skipped": "IsRowCurrent column not found"},
        )
    current_count: int = ctx.df.filter(col("IsRowCurrent") == 1).count()
    return DQResult(
        table_name=ctx.table_name,
        check_name="has_current_rows",
        result=current_count,
        passed=current_count > 0,
        details={"current_row_count": current_count},
    )


@DQChecks.register
def check_current_row_start_date(ctx: DQChecks) -> DQResult:
    """Check that RowStartDate is before current datetime for all current rows"""
    if "IsRowCurrent" not in ctx.df.columns or "RowStartDate" not in ctx.df.columns:
        missing: List[str] = [
            c for c in ["IsRowCurrent", "RowStartDate"] if c not in ctx.df.columns
        ]
        return DQResult(
            table_name=ctx.table_name,
            check_name="current_row_start_date",
            details={"skipped": f"missing columns: {missing}"},
        )
    invalid_count: int = (
        ctx.df
        .filter(col("IsRowCurrent") == 1)
        .filter(col("RowStartDate") >= current_timestamp())
        .count()
    )
    return DQResult(
        table_name=ctx.table_name,
        check_name="current_row_start_date",
        result=invalid_count,
        passed=invalid_count == 0,
        details={"rows_with_future_start_date": invalid_count},
    )


if __name__ == "__main__":
    # Example table config - replace with your actual source
    tables: List[Dict[str, Any]] = [
        {"name": "tableA", "primary_keys": ["id"]},
        {"name": "tableB", "primary_keys": ["id", "date"]},
    ]

    results: List[DQResult] = []
    batch_size: int = 10

    for i, tbl in enumerate(tables):
        # df = get_dataframe(tbl["name"])  # Your IO logic here
        df: DataFrame | None = None  # Placeholder

        checker: DQChecks = DQChecks(df, tbl["name"], tbl["primary_keys"])
        results.extend(checker.run_all())

        # Batch write every N tables
        if (i + 1) % batch_size == 0:
            # write_results(results)  # Your IO logic here
            print(f"Writing batch of {len(results)} results")
            results = []

    # Write remaining results
    if results:
        # write_results(results)  # Your IO logic here
        print(f"Writing final {len(results)} results")
