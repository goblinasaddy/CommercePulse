"""PySpark Data Quality Engine with record-level quarantine and Delta reporting."""

from __future__ import annotations

import json
import logging
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.spark.delta_io import DeltaStorageClient
from src.spark.quality.rules import DatasetQualityConfig

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CheckResult:
    """Result of an individual quality check."""

    check_name: str
    category: str  # schema | completeness | uniqueness | validity | referential_integrity
    severity: str  # error | warning
    passed: bool
    failed_count: int
    details: str = ""


@dataclass
class QualityReport:
    """Execution summary for one dataset quality evaluation."""

    run_id: str
    dataset_name: str
    evaluated_at: str
    total_records: int
    valid_records: int
    quarantined_records: int
    warning_records: int
    passed: bool
    checks: list[CheckResult] = field(default_factory=list)
    quarantine_path: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "run_id": self.run_id,
            "dataset_name": self.dataset_name,
            "evaluated_at": self.evaluated_at,
            "total_records": self.total_records,
            "valid_records": self.valid_records,
            "quarantined_records": self.quarantined_records,
            "warning_records": self.warning_records,
            "passed": self.passed,
            "quarantine_path": self.quarantine_path,
            "checks": [asdict(c) for c in self.checks],
        }

    def write_json(self, output_path: str | Path) -> Path:
        path = Path(output_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(self.to_dict(), indent=2), encoding="utf-8")
        return path


@dataclass
class QualityEvaluation:
    """Outputs of DataQualityEngine.evaluate()."""

    valid_df: DataFrame
    quarantined_df: DataFrame
    report: QualityReport


class DataQualityEngine:
    """Evaluates configurable quality rules and quarantines failing records."""

    def __init__(
        self,
        spark: SparkSession,
        *,
        delta_client: DeltaStorageClient | None = None,
        quarantine_base_path: str | None = None,
    ) -> None:
        self.spark = spark
        self.delta_client = delta_client
        self.quarantine_base_path = (
            quarantine_base_path.rstrip("/") if quarantine_base_path else None
        )

    def evaluate(
        self,
        df: DataFrame,
        config: DatasetQualityConfig,
        *,
        reference_dfs: dict[str, DataFrame] | None = None,
        run_id: str | None = None,
        quarantine_invalid: bool = True,
    ) -> QualityEvaluation:
        resolved_run_id = run_id or uuid.uuid4().hex
        evaluated_at = datetime.now(timezone.utc).isoformat()
        checks: list[CheckResult] = []
        ref_map = reference_dfs or {}

        # 1. Schema checks
        actual_types = {field.name: field.dataType.simpleString() for field in df.schema.fields}
        missing_cols = [c for c in config.required_columns if c not in actual_types]
        checks.append(
            CheckResult(
                check_name="required_columns",
                category="schema",
                severity=config.schema_severity,
                passed=len(missing_cols) == 0,
                failed_count=len(missing_cols),
                details=f"Missing columns: {missing_cols}" if missing_cols else "All required columns present",
            )
        )

        type_mismatches = []
        for col_name, expected_type in config.expected_types.items():
            actual = actual_types.get(col_name)
            if actual is not None and not actual.startswith(expected_type):
                type_mismatches.append(f"{col_name}: expected {expected_type}, got {actual}")
        checks.append(
            CheckResult(
                check_name="column_types",
                category="schema",
                severity=config.schema_severity,
                passed=len(type_mismatches) == 0,
                failed_count=len(type_mismatches),
                details="; ".join(type_mismatches) if type_mismatches else "All expected column types match",
            )
        )

        if not config.allow_extra_columns:
            expected_set = set(config.required_columns) | set(config.expected_types.keys())
            extra_cols = [c for c in actual_types if c not in expected_set]
            checks.append(
                CheckResult(
                    check_name="unexpected_columns",
                    category="schema",
                    severity="warning",
                    passed=len(extra_cols) == 0,
                    failed_count=len(extra_cols),
                    details=f"Unexpected columns: {extra_cols}" if extra_cols else "No unexpected columns",
                )
            )

        if missing_cols:
            # Cannot evaluate record-level rules safely when required columns are missing
            empty_quarantine = df.limit(0).withColumn("_dq_failure_reason", F.lit(""))
            report = QualityReport(
                run_id=resolved_run_id,
                dataset_name=config.dataset_name,
                evaluated_at=evaluated_at,
                total_records=df.count(),
                valid_records=0,
                quarantined_records=0,
                warning_records=0,
                passed=False,
                checks=checks,
            )
            return QualityEvaluation(valid_df=df.limit(0), quarantined_df=empty_quarantine, report=report)

        # Accumulate per-row error and warning reasons
        error_exprs: list = []
        warning_exprs: list = []

        # 2. Completeness checks
        for col_name in config.not_null_columns:
            cond = F.col(col_name).isNull()
            msg = F.when(cond, F.lit(f"null:{col_name}"))
            if config.completeness_severity == "error":
                error_exprs.append((f"not_null_{col_name}", "completeness", "error", cond, msg))
            else:
                warning_exprs.append((f"not_null_{col_name}", "completeness", "warning", cond, msg))

        working = df

        # 3. Uniqueness checks
        if config.primary_key_columns:
            pk_cols = [F.col(c) for c in config.primary_key_columns]
            non_null_pk = F.lit(True)
            for c in config.primary_key_columns:
                non_null_pk = non_null_pk & F.col(c).isNotNull()
            pk_window = Window.partitionBy(*pk_cols)
            working = working.withColumn(
                "_dq_pk_count",
                F.when(non_null_pk, F.count(F.lit(1)).over(pk_window)).otherwise(F.lit(1)),
            )
            dup_cond = F.col("_dq_pk_count") > 1
            dup_msg = F.when(dup_cond, F.lit(f"duplicate_pk:{','.join(config.primary_key_columns)}"))
            if config.uniqueness_severity == "error":
                error_exprs.append(("pk_uniqueness", "uniqueness", "error", dup_cond, dup_msg))
            else:
                warning_exprs.append(("pk_uniqueness", "uniqueness", "warning", dup_cond, dup_msg))

        # 4. Validity checks
        for rule in config.validity_rules:
            cond = ~F.coalesce(F.expr(rule.sql_expr), F.lit(False))
            msg = F.when(cond, F.lit(f"{rule.name}:{rule.reason}"))
            if rule.severity == "error":
                error_exprs.append((rule.name, "validity", "error", cond, msg))
            else:
                warning_exprs.append((rule.name, "validity", "warning", cond, msg))

        # 5. Referential integrity checks
        for idx, fk in enumerate(config.foreign_keys):
            if fk.ref_dataset not in ref_map:
                checks.append(
                    CheckResult(
                        check_name=fk.name,
                        category="referential_integrity",
                        severity="warning",
                        passed=True,
                        failed_count=0,
                        details=f"Skipped: reference dataset '{fk.ref_dataset}' not provided",
                    )
                )
                continue
            ref_keys = (
                ref_map[fk.ref_dataset]
                .select(F.col(fk.ref_column).alias(f"_ref_key_{idx}"))
                .where(F.col(f"_ref_key_{idx}").isNotNull())
                .dropDuplicates()
            )
            working = working.join(
                ref_keys,
                working[fk.column] == ref_keys[f"_ref_key_{idx}"],
                how="left",
            )
            fk_cond = F.col(fk.column).isNotNull() & F.col(f"_ref_key_{idx}").isNull()
            fk_msg = F.when(fk_cond, F.lit(f"{fk.name}:missing_{fk.ref_dataset}.{fk.ref_column}"))
            if fk.severity == "error":
                error_exprs.append((fk.name, "referential_integrity", "error", fk_cond, fk_msg))
            else:
                warning_exprs.append((fk.name, "referential_integrity", "warning", fk_cond, fk_msg))

        # Materialize reason arrays
        err_array = (
            F.array_compact(F.array(*[item[4] for item in error_exprs]))
            if error_exprs
            else F.array().cast("array<string>")
        )
        warn_array = (
            F.array_compact(F.array(*[item[4] for item in warning_exprs]))
            if warning_exprs
            else F.array().cast("array<string>")
        )
        working = working.withColumn("_dq_errors", err_array).withColumn("_dq_warnings", warn_array)

        # Compute per-check failure counts in a single aggregation pass
        agg_exprs = [F.count(F.lit(1)).alias("_total")]
        all_rule_items = error_exprs + warning_exprs
        for idx, (_, _, _, cond, _) in enumerate(all_rule_items):
            agg_exprs.append(F.sum(F.when(cond, 1).otherwise(0)).alias(f"_c_{idx}"))
        agg_exprs.append(F.sum(F.when(F.size("_dq_errors") > 0, 1).otherwise(0)).alias("_quarantined"))
        agg_exprs.append(F.sum(F.when(F.size("_dq_warnings") > 0, 1).otherwise(0)).alias("_warned"))

        stats = working.agg(*agg_exprs).collect()[0]
        total_records = int(stats["_total"] or 0)
        quarantined_records = int(stats["_quarantined"] or 0)
        warning_records = int(stats["_warned"] or 0)
        valid_records = total_records - quarantined_records

        for idx, (name, category, severity, _, _) in enumerate(all_rule_items):
            failed_count = int(stats[f"_c_{idx}"] or 0)
            checks.append(
                CheckResult(
                    check_name=name,
                    category=category,
                    severity=severity,
                    passed=failed_count == 0,
                    failed_count=failed_count,
                    details="Passed" if failed_count == 0 else f"{failed_count} failing row(s)",
                )
            )

        temp_cols = [c for c in working.columns if c.startswith("_dq_") or c.startswith("_ref_key_")]
        valid_df = working.where(F.size("_dq_errors") == 0).drop(*temp_cols)

        quarantined_df = (
            working.where(F.size("_dq_errors") > 0)
            .withColumn("_dq_failure_reason", F.concat_ws("; ", F.col("_dq_errors")))
            .withColumn("_dq_failed_rules", F.col("_dq_errors"))
            .withColumn("_dq_run_id", F.lit(resolved_run_id))
            .withColumn("_dq_dataset_name", F.lit(config.dataset_name))
            .withColumn("_dq_quarantined_at", F.current_timestamp())
        )
        drop_from_quarantine = [
            c
            for c in quarantined_df.columns
            if (c.startswith("_ref_key_") or c in {"_dq_pk_count", "_dq_errors", "_dq_warnings"})
        ]
        quarantined_df = quarantined_df.drop(*drop_from_quarantine)

        quarantine_path: str | None = None
        if quarantine_invalid and quarantined_records > 0 and self.delta_client and self.quarantine_base_path:
            quarantine_path = f"{self.quarantine_base_path}/{config.dataset_name}"
            self.delta_client.write(
                quarantined_df,
                quarantine_path,
                mode="append",
                merge_schema=True,
            )

        blocking_failures = sum(1 for c in checks if not c.passed and c.severity == "error")
        report = QualityReport(
            run_id=resolved_run_id,
            dataset_name=config.dataset_name,
            evaluated_at=evaluated_at,
            total_records=total_records,
            valid_records=valid_records,
            quarantined_records=quarantined_records,
            warning_records=warning_records,
            passed=blocking_failures == 0,
            checks=checks,
            quarantine_path=quarantine_path,
        )
        logger.info(
            "DQ %s: total=%d valid=%d quarantined=%d warnings=%d passed=%s",
            config.dataset_name,
            total_records,
            valid_records,
            quarantined_records,
            warning_records,
            report.passed,
        )
        return QualityEvaluation(valid_df=valid_df, quarantined_df=quarantined_df, report=report)
