"""Declarative data quality checks with row-level quarantine.

Rules are evaluated as boolean masks in a single annotated DataFrame, so all
rule violation counts (and the total row count) are collected in one Spark
action. Rows failing error-level rules are isolated; warning-level rules are
reported but do not remove rows.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from pyspark.sql import Window
from pyspark.sql import functions as F

from .errors import ConfigError
from .spec import QualityRuleSpec, QualitySpec


@dataclass
class RuleMetric:
    rule_id: str
    type: str
    severity: str
    passed: bool
    violation_count: int
    message: str | None = None

    def to_dict(self) -> dict[str, Any]:
        data: dict[str, Any] = {
            "rule_id": self.rule_id,
            "type": self.type,
            "severity": self.severity,
            "passed": self.passed,
            "violation_count": self.violation_count,
        }
        if self.message:
            data["message"] = self.message
        return data


@dataclass
class QualityReport:
    total_rows: int
    clean_rows: int
    quarantined_rows: int
    rules: list[RuleMetric] = field(default_factory=list)
    clean_df: Any = None
    quarantine_df: Any = None
    has_errors: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "total_rows": self.total_rows,
            "clean_rows": self.clean_rows,
            "quarantined_rows": self.quarantined_rows,
            "has_errors": self.has_errors,
            "rules": [rule.to_dict() for rule in self.rules],
        }


def _require_columns(df: Any, columns: list[str], rule_id: str) -> None:
    missing = [column for column in columns if column not in df.columns]
    if missing:
        raise ConfigError(f"quality rule {rule_id!r}: columns not found: {missing}")


def _rule_mask(
    annotated: Any,
    rule: QualityRuleSpec,
    rule_id: str,
    index: int,
    df_columns: list[str],
) -> tuple[Any, Any, list[str]]:
    """Return (annotated_df_with_count_columns, violation_mask_column, temp_columns)."""
    if rule.type == "not_null":
        columns = list(rule.columns or ([] if not rule.column else [rule.column]))
        if not columns:
            raise ConfigError(f"quality rule {rule_id!r} (not_null) requires columns")
        _require_columns(annotated, columns, rule_id)
        mask = F.lit(False)
        for column in columns:
            mask = mask | F.col(column).isNull()
        return annotated, mask, []

    if rule.type == "unique":
        columns = list(rule.columns or ([] if not rule.column else [rule.column]))
        if not columns:
            raise ConfigError(f"quality rule {rule_id!r} (unique) requires columns")
        _require_columns(annotated, columns, rule_id)
        count_column = f"__stf_dq_cnt_{index}"
        annotated = annotated.withColumn(count_column, F.count(F.lit(1)).over(Window.partitionBy(*columns)))
        return annotated, F.col(count_column) > 1, [count_column]

    if rule.type == "range":
        if not rule.column:
            raise ConfigError(f"quality rule {rule_id!r} (range) requires column")
        _require_columns(annotated, [rule.column], rule_id)
        if rule.min is None and rule.max is None:
            raise ConfigError(f"quality rule {rule_id!r} (range) requires min and/or max")
        mask = F.col(rule.column).isNull()
        if rule.min is not None:
            mask = mask | (F.col(rule.column) < F.lit(rule.min))
        if rule.max is not None:
            mask = mask | (F.col(rule.column) > F.lit(rule.max))
        return annotated, mask, []

    if rule.type == "accepted_values":
        if not rule.column:
            raise ConfigError(f"quality rule {rule_id!r} (accepted_values) requires column")
        _require_columns(annotated, [rule.column], rule_id)
        if not rule.values:
            raise ConfigError(f"quality rule {rule_id!r} (accepted_values) requires values")
        mask = F.col(rule.column).isNull() | ~F.col(rule.column).isin(*rule.values)
        return annotated, mask, []

    if rule.type == "expression":
        if not rule.condition:
            raise ConfigError(f"quality rule {rule_id!r} (expression) requires condition")
        # A row violates the rule when the condition evaluates to FALSE or NULL.
        condition = F.coalesce(F.expr(rule.condition), F.lit(False))
        return annotated, condition == F.lit(False), []

    raise ConfigError(f"unsupported quality rule type: {rule.type!r}")


def evaluate_quality(df: Any, spec: QualitySpec) -> QualityReport:
    if not spec.rules:
        total = df.count()
        return QualityReport(
            total_rows=total,
            clean_rows=total,
            quarantined_rows=0,
            clean_df=df,
        )

    annotated = df
    mask_columns: list[str] = []
    temp_columns: list[str] = []
    row_rule_indices: list[int] = []

    # Pass 1: add one boolean violation mask column per row rule.
    for index, rule in enumerate(spec.rules):
        rule_id = rule.id or f"{rule.type}_{index + 1}"
        if rule.type == "row_count":
            continue
        annotated, mask_expr, extra_temp = _rule_mask(
            annotated, rule, rule_id, index, list(df.columns)
        )
        mask_column = f"__stf_dq_mask_{index}"
        annotated = annotated.withColumn(mask_column, mask_expr)
        mask_columns.append(mask_column)
        temp_columns.extend(extra_temp)
        temp_columns.append(mask_column)
        row_rule_indices.append(index)

    error_mask_columns = [
        f"__stf_dq_mask_{index}"
        for index, rule in enumerate(spec.rules)
        if rule.severity == "error" and index in row_rule_indices
    ]
    any_error_column = "__stf_dq_any_error"
    any_error_expr = F.lit(False)
    for column in error_mask_columns:
        any_error_expr = any_error_expr | F.col(column)
    annotated = annotated.withColumn(any_error_column, any_error_expr)
    temp_columns.append(any_error_column)

    # Pass 2: one aggregate action returns total rows, per-rule violations and
    # number of rows violating at least one error-level rule.
    agg_exprs: list[Any] = [F.count(F.lit(1)).alias("__stf_total")]
    for index in row_rule_indices:
        mask_column = f"__stf_dq_mask_{index}"
        agg_exprs.append(
            F.coalesce(F.sum(F.col(mask_column).cast("long")), F.lit(0)).alias(mask_column)
        )
    agg_exprs.append(
        F.coalesce(F.sum(F.col(any_error_column).cast("long")), F.lit(0)).alias(any_error_column)
    )
    aggregate_row = annotated.agg(*agg_exprs).collect()[0]
    total_rows = int(aggregate_row["__stf_total"])
    quarantined_rows = int(aggregate_row[any_error_column])

    metrics: list[RuleMetric] = []
    for index, rule in enumerate(spec.rules):
        rule_id = rule.id or f"{rule.type}_{index + 1}"
        if rule.type == "row_count":
            passed = (rule.min_rows is None or total_rows >= rule.min_rows) and (
                rule.max_rows is None or total_rows <= rule.max_rows
            )
            message = None
            if not passed:
                message = (
                    f"row count {total_rows} outside expected range "
                    f"[{rule.min_rows if rule.min_rows is not None else '-'}, "
                    f"{rule.max_rows if rule.max_rows is not None else '-'}]"
                )
            metrics.append(
                RuleMetric(
                    rule_id=rule_id,
                    type=rule.type,
                    severity=rule.severity,
                    passed=passed,
                    violation_count=0 if passed else 1,
                    message=message,
                )
            )
            continue

        violation_count = int(aggregate_row[f"__stf_dq_mask_{index}"])
        metrics.append(
            RuleMetric(
                rule_id=rule_id,
                type=rule.type,
                severity=rule.severity,
                passed=violation_count == 0,
                violation_count=violation_count,
            )
        )

    has_errors = any(rule.severity == "error" and not rule.passed for rule in metrics)
    clean_rows = total_rows - quarantined_rows

    if error_mask_columns:
        clean_df = annotated.filter(~F.col(any_error_column)).drop(*temp_columns)
        quarantine_df = annotated.filter(F.col(any_error_column)).drop(*temp_columns)
        if quarantined_rows == 0:
            quarantine_df = None
    else:
        clean_df = annotated.drop(*temp_columns)
        quarantine_df = None

    return QualityReport(
        total_rows=total_rows,
        clean_rows=clean_rows,
        quarantined_rows=quarantined_rows,
        rules=metrics,
        clean_df=clean_df,
        quarantine_df=quarantine_df,
        has_errors=has_errors,
    )