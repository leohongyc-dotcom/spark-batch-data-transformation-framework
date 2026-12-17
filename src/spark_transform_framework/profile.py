"""Spark-backed dataset profiling for the interactive data story.

Produces a compact, JSON-serializable summary of a DataFrame: row count,
schema, null rates, approximate distinct counts, numeric summary/histograms,
top values for low-cardinality columns and a few sample rows.

All metrics are computed by Spark from the actual data. The output deliberately
contains values only (plus stats), never internal execution details, so it is
safe to export as a static artifact for a public case-study page.
"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import (
    ByteType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
)

_NUMERIC_TYPES = (ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType, DecimalType)


def _is_numeric(dtype: Any) -> bool:
    return isinstance(dtype, _NUMERIC_TYPES)


def _col(name: str) -> Any:
    escaped = name.replace("`", "``")
    return F.col(f"`{escaped}`")


def _json_value(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    return str(value)


def _num(value: Any) -> float | int | None:
    if value is None:
        return None
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (int, float)):
        return value
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def rows_to_records(df: DataFrame, limit: int) -> list[dict[str, Any]]:
    """Collect a few rows as plain JSON-safe dicts, preserving null fields."""
    if limit <= 0:
        return []
    records: list[dict[str, Any]] = []
    for row in df.limit(limit).collect():
        data = row.asDict(recursive=True)
        records.append({str(key): _json_value(value) for key, value in data.items()})
    return records


def profile_dataframe(
    df: DataFrame,
    *,
    name: str,
    max_top_values: int = 8,
    top_values_threshold: int = 500,
    sample_rows: int = 3,
    histogram_bins: int = 8,
) -> dict[str, Any]:
    """Profile a DataFrame with a small number of Spark actions."""
    columns = list(df.columns)
    dtypes = {field.name: field.dataType for field in df.schema.fields}

    aggs: list[Any] = [F.count(F.lit(1)).alias("__total")]
    for index, column in enumerate(columns):
        aggs.append(
            F.coalesce(
                F.sum(F.when(_col(column).isNull(), F.lit(1)).otherwise(F.lit(0))),
                F.lit(0),
            ).alias(f"__null_{index}")
        )
        aggs.append(F.approx_count_distinct(_col(column), 0.05).alias(f"__distinct_{index}"))
        if _is_numeric(dtypes[column]):
            aggs.extend(
                [
                    F.min(_col(column)).alias(f"__min_{index}"),
                    F.max(_col(column)).alias(f"__max_{index}"),
                    F.avg(_col(column)).alias(f"__avg_{index}"),
                ]
            )

    row = df.agg(*aggs).collect()[0]
    total_rows = int(row["__total"])
    column_profiles: list[dict[str, Any]] = []

    for index, column in enumerate(columns):
        dtype = dtypes[column]
        null_count = int(row[f"__null_{index}"] or 0)
        distinct_count = int(row[f"__distinct_{index}"] or 0)
        item: dict[str, Any] = {
            "name": column,
            "type": dtype.simpleString(),
            "null_count": null_count,
            "null_rate": round(null_count / total_rows, 4) if total_rows else 0.0,
            "distinct_count": distinct_count,
        }

        if _is_numeric(dtype):
            minimum = _num(row[f"__min_{index}"])
            maximum = _num(row[f"__max_{index}"])
            average = _num(row[f"__avg_{index}"])
            item["min"] = minimum
            item["max"] = maximum
            item["mean"] = round(average, 4) if average is not None else None
            if minimum is not None and maximum is not None:
                try:
                    quantiles = df.approxQuantile(column, [0.25, 0.5, 0.75], 0.01)
                    if len(quantiles) == 3:
                        item["quantiles"] = {
                            "p25": _num(quantiles[0]),
                            "p50": _num(quantiles[1]),
                            "p75": _num(quantiles[2]),
                        }
                except Exception:  # noqa: BLE001
                    pass
                if total_rows > 0 and maximum > minimum:
                    span = (maximum - minimum) / histogram_bins
                    bucket_expr = F.greatest(
                        F.lit(0),
                        F.least(
                            F.lit(histogram_bins - 1),
                            F.floor((_col(column).cast("double") - F.lit(minimum)) / F.lit(span)),
                        ),
                    ).cast("int")
                    bucket_rows = (
                        df.filter(_col(column).isNotNull())
                        .select(bucket_expr.alias("__bucket"))
                        .groupBy("__bucket")
                        .count()
                        .collect()
                    )
                    counts = {int(r["__bucket"]): int(r["count"]) for r in bucket_rows}
                    item["histogram"] = [
                        {
                            "index": i,
                            "lower": round(minimum + span * i, 4),
                            "upper": round(minimum + span * (i + 1), 4),
                            "count": counts.get(i, 0),
                        }
                        for i in range(histogram_bins)
                    ]
                elif total_rows > 0:
                    item["histogram"] = [
                        {
                            "index": 0,
                            "lower": minimum,
                            "upper": maximum,
                            "count": int(df.filter(_col(column).isNotNull()).count()),
                        }
                    ]

        if total_rows > 0 and 1 < distinct_count <= top_values_threshold:
            try:
                rows = (
                    df.filter(_col(column).isNotNull())
                    .groupBy(_col(column).alias("__value"))
                    .count()
                    .orderBy(F.desc("count"))
                    .limit(max_top_values)
                    .collect()
                )
                item["top_values"] = [
                    {
                        "value": _json_value(r["__value"]),
                        "count": int(r["count"]),
                        "share": round(int(r["count"]) / total_rows, 4),
                    }
                    for r in rows
                ]
            except Exception:  # noqa: BLE001
                pass

        column_profiles.append(item)

    samples: list[dict[str, Any]] = []
    if sample_rows > 0 and total_rows > 0:
        try:
            samples = rows_to_records(df, sample_rows)
        except Exception:  # noqa: BLE001
            samples = []

    return {
        "name": name,
        "rows": total_rows,
        "columns_count": len(columns),
        "schema": [
            {"name": field.name, "type": field.dataType.simpleString(), "nullable": field.nullable}
            for field in df.schema.fields
        ],
        "columns": column_profiles,
        "samples": samples,
    }