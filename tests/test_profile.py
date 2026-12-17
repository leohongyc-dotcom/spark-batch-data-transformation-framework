from __future__ import annotations

from typing import Any

from spark_transform_framework.profile import profile_dataframe


def test_profile_dataframe_summarizes_schema_nulls_and_distributions(spark: Any) -> None:
    df = spark.createDataFrame(
        [
            ("M1", "A", 10.0, None),
            ("M1", "B", 20.0, "ok"),
            ("M2", "A", 30.0, "ok"),
            ("M2", "A", None, None),
        ],
        ["merchant", "category", "amount", "note"],
    )
    profile = profile_dataframe(df, name="sample", sample_rows=2, max_top_values=3)

    assert profile["name"] == "sample"
    assert profile["rows"] == 4
    assert profile["columns_count"] == 4
    assert [item["name"] for item in profile["schema"]] == [
        "merchant",
        "category",
        "amount",
        "note",
    ]
    columns = {item["name"]: item for item in profile["columns"]}
    assert columns["amount"]["null_count"] == 1
    assert columns["amount"]["null_rate"] == 0.25
    assert columns["amount"]["min"] == 10.0
    assert columns["amount"]["max"] == 30.0
    assert sum(bucket["count"] for bucket in columns["amount"]["histogram"]) == 3
    assert columns["category"]["top_values"][0] == {"value": "A", "count": 3, "share": 0.75}
    assert len(profile["samples"]) == 2
    assert "note" in profile["samples"][0]