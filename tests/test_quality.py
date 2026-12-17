from __future__ import annotations

from typing import Any

import pytest

from spark_transform_framework.errors import ConfigError
from spark_transform_framework.quality import evaluate_quality
from spark_transform_framework.spec import QualityRuleSpec, QualitySpec


def _df(spark: Any) -> Any:
    return spark.createDataFrame(
        [
            (1, 10.0, "SUCCESS"),
            (1, 10.0, "SUCCESS"),
            (2, None, "SUCCESS"),
            (3, -5.0, "SUCCESS"),
            (4, 5.0, "FAILED"),
        ],
        ["id", "amount", "status"],
    )


def test_quality_rules_and_quarantine(spark: Any) -> None:
    spec = QualitySpec(
        rules=[
            QualityRuleSpec(id="unique_id", type="unique", columns=["id"], severity="error"),
            QualityRuleSpec(id="amount_not_null", type="not_null", columns=["amount"], severity="error"),
            QualityRuleSpec(id="positive_amount", type="expression", condition="amount > 0", severity="error"),
            QualityRuleSpec(
                id="status_ok",
                type="accepted_values",
                column="status",
                values=["SUCCESS"],
                severity="warn",
            ),
            QualityRuleSpec(id="row_count", type="row_count", min_rows=1, max_rows=10),
        ]
    )
    report = evaluate_quality(_df(spark), spec)
    assert report.total_rows == 5
    assert report.quarantined_rows == 4
    assert report.clean_rows == 1
    assert report.has_errors is True

    by_id = {rule.rule_id: rule for rule in report.rules}
    assert by_id["unique_id"].violation_count == 2
    assert by_id["amount_not_null"].violation_count == 1
    assert by_id["positive_amount"].violation_count == 2  # null + negative
    assert by_id["status_ok"].passed is False
    assert by_id["status_ok"].violation_count == 1
    assert by_id["row_count"].passed is True

    clean_ids = [row["id"] for row in report.clean_df.collect()]
    assert clean_ids == [4]
    quarantine_ids = sorted(row["id"] for row in report.quarantine_df.collect())
    assert quarantine_ids == [1, 1, 2, 3]


def test_warning_rules_do_not_quarantine_rows(spark: Any) -> None:
    spec = QualitySpec(
        rules=[
            QualityRuleSpec(
                id="status_ok",
                type="accepted_values",
                column="status",
                values=["SUCCESS"],
                severity="warn",
            )
        ]
    )
    report = evaluate_quality(_df(spark), spec)
    assert report.total_rows == 5
    assert report.quarantined_rows == 0
    assert report.clean_rows == 5
    assert report.has_errors is False
    assert report.quarantine_df is None


def test_range_and_row_count_failure(spark: Any) -> None:
    spec = QualitySpec(
        rules=[
            QualityRuleSpec(id="amount_range", type="range", column="amount", min=0, max=100),
            QualityRuleSpec(id="too_many_rows", type="row_count", max_rows=2),
        ]
    )
    report = evaluate_quality(_df(spark), spec)
    by_id = {rule.rule_id: rule for rule in report.rules}
    assert by_id["amount_range"].violation_count == 2  # null + -5
    assert by_id["too_many_rows"].passed is False
    assert report.has_errors is True


def test_missing_column_raises(spark: Any) -> None:
    spec = QualitySpec(rules=[QualityRuleSpec(type="not_null", columns=["missing"])])
    with pytest.raises(ConfigError, match="columns not found"):
        evaluate_quality(_df(spark), spec)