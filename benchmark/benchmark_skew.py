"""Reproducible skew / join benchmark on synthetic bank transaction data.

Run from the project root after activating a PySpark environment, e.g.:

    python benchmark/benchmark_skew.py --scale 50 --iterations 3

It measures:
1. Join strategy: sort-merge join vs broadcast join vs broadcast + AQE.
2. Aggregation skew: plain GROUP BY vs two-stage salted GROUP BY.

Metrics come from wall-clock timing plus Spark's REST API stage metrics
(shuffle bytes, spill bytes, task count). Results are written to
``benchmark/results/benchmark.json`` and ``benchmark/results/benchmark.md``.
"""

from __future__ import annotations

import argparse
import json
import os
import random
import statistics
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
SCALED_DIR = ROOT / "data" / "scaled"
RESULTS_DIR = ROOT / "benchmark" / "results"
BANK_DIR = ROOT / "data" / "bank_demo"


# ---------------------------------------------------------------------------
# Spark / REST helpers
# ---------------------------------------------------------------------------
def _spark_app_id() -> str | None:
    try:
        apps = json.load(urllib.request.urlopen("http://127.0.0.1:4040/api/v1/applications", timeout=1))
        return apps[0]["id"] if apps else None
    except Exception:  # noqa: BLE001
        return None


def _completed_stage_ids() -> set[int]:
    app_id = _spark_app_id()
    if not app_id:
        return set()
    try:
        stages = json.load(
            urllib.request.urlopen(
                f"http://127.0.0.1:4040/api/v1/applications/{app_id}/stages", timeout=2
            )
        )
        return {int(stage["stageId"]) for stage in stages if stage.get("status") == "COMPLETE"}
    except Exception:  # noqa: BLE001
        return set()


def _new_stage_metrics(before_ids: set[int]) -> dict[str, Any]:
    app_id = _spark_app_id()
    if not app_id:
        return {"shuffle_read_bytes": 0, "shuffle_write_bytes": 0, "spill_bytes": 0, "tasks": 0}
    try:
        stages = json.load(
            urllib.request.urlopen(
                f"http://127.0.0.1:4040/api/v1/applications/{app_id}/stages", timeout=2
            )
        )
    except Exception:  # noqa: BLE001
        return {"shuffle_read_bytes": 0, "shuffle_write_bytes": 0, "spill_bytes": 0, "tasks": 0}
    new_stages = [
        stage
        for stage in stages
        if stage.get("status") == "COMPLETE" and int(stage["stageId"]) not in before_ids
    ]
    shuffle_read = sum(int(stage.get("shuffleReadBytes") or 0) for stage in new_stages)
    shuffle_write = sum(int(stage.get("shuffleWriteBytes") or 0) for stage in new_stages)
    spill = sum(
        int(stage.get("diskBytesSpilled") or 0) + int(stage.get("memoryBytesSpilled") or 0)
        for stage in new_stages
    )
    tasks = sum(int(stage.get("numTasks") or 0) for stage in new_stages)
    return {
        "shuffle_read_bytes": shuffle_read,
        "shuffle_write_bytes": shuffle_write,
        "spill_bytes": spill,
        "tasks": tasks,
        "stage_count": len(new_stages),
    }


# ---------------------------------------------------------------------------
# Dataset preparation
# ---------------------------------------------------------------------------
def prepare_scaled_txn(spark: SparkSession, scale: int, shuffle_partitions: int) -> tuple[Path, int]:
    SCALED_DIR.mkdir(parents=True, exist_ok=True)
    target = SCALED_DIR / f"dwd_txn_{scale}x"
    if target.exists() and any(target.iterdir()):
        return target, int(spark.read.parquet(str(target)).count())
    raw = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(BANK_DIR / "dwd_txn.csv"))
    )
    scaled = raw.withColumn("amount", F.col("amount").cast("decimal(12,2)")).withColumn(
        "rep", F.explode(F.sequence(F.lit(1), F.lit(scale)))
    )
    scaled.write.mode("overwrite").parquet(str(target))
    return target, int(spark.read.parquet(str(target)).count())


# ---------------------------------------------------------------------------
# Query definitions (all materialise a small aggregate as the action)
# ---------------------------------------------------------------------------
def _read_inputs(spark: SparkSession, txn_path: Path) -> tuple[Any, Any]:
    txn = spark.read.parquet(str(txn_path))
    merchants = (
        spark.read.option("header", True)
        .option("inferSchema", True)
        .csv(str(BANK_DIR / "merchants.csv"))
    )
    return txn, merchants


def _set_conf(spark: SparkSession, *, aqe: bool, threshold: str = "10mb", shuffle_partitions: int) -> None:
    spark.conf.set("spark.sql.adaptive.enabled", "true" if aqe else "false")
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true" if aqe else "false")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", threshold)
    spark.conf.set("spark.sql.shuffle.partitions", str(shuffle_partitions))


def build_experiments(spark: SparkSession, txn_path: Path, shuffle_partitions: int) -> list[dict[str, Any]]:
    experiments: list[dict[str, Any]] = []

    def add(name: str, group: str, label: str, description: str, fn: Callable[[], Any], setup: Callable[[], None]) -> None:
        experiments.append(
            {
                "name": name,
                "group": group,
                "label": label,
                "description": description,
                "fn": fn,
                "setup": setup,
            }
        )

    def join_query(use_broadcast: bool) -> Callable[[], Any]:
        def run() -> Any:
            txn, merchants = _read_inputs(spark, txn_path)
            right = F.broadcast(merchants) if use_broadcast else merchants
            joined = txn.join(right, on="merchant_id", how="inner")
            return (
                joined.groupBy("category")
                .agg(F.count(F.lit(1)).alias("txn_cnt"), F.sum("amount").alias("total_amount"))
                .collect()
            )

        return run

    def aggregate_query(salted: bool, buckets: int = 8) -> Callable[[], Any]:
        def run() -> Any:
            txn, _ = _read_inputs(spark, txn_path)
            if not salted:
                return (
                    txn.groupBy("merchant_id")
                    .agg(F.count(F.lit(1)).alias("txn_cnt"), F.sum("amount").alias("total_amount"))
                    .collect()
                )
            with_salt = txn.withColumn(
                "salt", F.pmod(F.xxhash64("merchant_id"), F.lit(buckets))
            )
            partial = with_salt.groupBy("merchant_id", "salt").agg(
                F.count(F.lit(1)).alias("txn_cnt"), F.sum("amount").alias("total_amount")
            )
            return (
                partial.groupBy("merchant_id")
                .agg(
                    F.sum("txn_cnt").alias("txn_cnt"),
                    F.sum("total_amount").alias("total_amount"),
                )
                .collect()
            )

        return run

    # ---- join experiments ----
    add(
        "sort_merge_join",
        "join",
        "Sort-Merge Join（关闭广播）",
        "AQE 关闭、禁用 broadcast join，走 sort-merge shuffle。",
        join_query(use_broadcast=False),
        lambda: _set_conf(spark, aqe=False, threshold="-1", shuffle_partitions=shuffle_partitions),
    )
    add(
        "broadcast_join",
        "join",
        "Broadcast Join",
        "显式广播 200 行商户维表，避免大表 shuffle。",
        join_query(use_broadcast=True),
        lambda: _set_conf(spark, aqe=False, threshold="10mb", shuffle_partitions=shuffle_partitions),
    )
    add(
        "broadcast_join_aqe",
        "join",
        "Broadcast Join + AQE",
        "显式广播 + AQE 动态合并分区。",
        join_query(use_broadcast=True),
        lambda: _set_conf(spark, aqe=True, threshold="10mb", shuffle_partitions=shuffle_partitions),
    )

    # ---- aggregation skew experiments ----
    add(
        "group_by_baseline",
        "aggregate",
        "普通 GROUP BY",
        "按 merchant_id 聚合；M0001 占约 30% 交易，单个 task 承载热点 key。",
        aggregate_query(salted=False),
        lambda: _set_conf(spark, aqe=False, threshold="10mb", shuffle_partitions=shuffle_partitions),
    )
    add(
        "group_by_salted",
        "aggregate",
        "两阶段加盐聚合",
        "8 个 salt bucket 打散热点 key + 二次聚合。",
        aggregate_query(salted=True),
        lambda: _set_conf(spark, aqe=False, threshold="10mb", shuffle_partitions=shuffle_partitions),
    )
    return experiments


def _reset_spark_conf(spark: SparkSession, shuffle_partitions: int) -> None:
    _set_conf(spark, aqe=True, threshold="10mb", shuffle_partitions=shuffle_partitions)


def run_benchmark(scale: int, iterations: int, shuffle_partitions: int, master: str) -> dict[str, Any]:
    spark = (
        SparkSession.builder.master(master)
        .appName("stf-bank-skew-benchmark")
        .config("spark.ui.enabled", "true")
        .config("spark.ui.port", "4040")
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.autoBroadcastJoinThreshold", "10mb")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    try:
        txn_path, rows = prepare_scaled_txn(spark, scale, shuffle_partitions)
        experiments = build_experiments(spark, txn_path, shuffle_partitions)

        # Warm-up: one run per experiment so JVM/JIT and file cache are hot.
        for exp in experiments:
            exp["setup"]()
            before = _completed_stage_ids()
            exp["fn"]()
            _new_stage_metrics(before)
        print(f"[benchmark] warm-up done; rows={rows}")

        samples: dict[str, list[dict[str, Any]]] = {exp["name"]: [] for exp in experiments}
        order = list(range(len(experiments)))
        for iteration in range(iterations):
            random.Random(20261217 + iteration).shuffle(order)
            for idx in order:
                exp = experiments[idx]
                exp["setup"]()
                before = _completed_stage_ids()
                t0 = time.perf_counter()
                exp["fn"]()
                elapsed_ms = int((time.perf_counter() - t0) * 1000)
                metrics = _new_stage_metrics(before)
                metrics["runtime_ms"] = elapsed_ms
                metrics["iteration"] = iteration + 1
                samples[exp["name"]].append(metrics)
                print(
                    f"[benchmark] iter {iteration + 1}/{iterations} {exp['name']}: "
                    f"{elapsed_ms} ms, shuffle_read={metrics['shuffle_read_bytes'] / 1024 / 1024:.2f} MB, "
                    f"tasks={metrics['tasks']}"
                )

        groups: dict[str, dict[str, Any]] = {}
        for exp in experiments:
            runs = samples[exp["name"]]
            runtimes = [run["runtime_ms"] for run in runs]
            groups.setdefault(exp["group"], {"experiments": []})["experiments"].append(
                {
                    "name": exp["name"],
                    "label": exp["label"],
                    "description": exp["description"],
                    "iterations": len(runs),
                    "runtime_ms_median": int(statistics.median(runtimes)),
                    "runtime_ms_min": min(runtimes),
                    "runtime_ms_max": max(runtimes),
                    "shuffle_read_bytes_median": int(
                        statistics.median(run["shuffle_read_bytes"] for run in runs)
                    ),
                    "shuffle_write_bytes_median": int(
                        statistics.median(run["shuffle_write_bytes"] for run in runs)
                    ),
                    "spill_bytes_median": int(statistics.median(run["spill_bytes"] for run in runs)),
                    "tasks_median": int(statistics.median(run["tasks"] for run in runs)),
                    "runs": runs,
                }
            )

        # Compute speedup vs the baseline experiment in each group.
        for group_name, group in groups.items():
            baseline = next(
                item for item in group["experiments"] if item["name"] in {"sort_merge_join", "group_by_baseline"}
            )
            baseline_ms = max(1, baseline["runtime_ms_median"])
            for item in group["experiments"]:
                item["speedup_vs_baseline"] = round(baseline_ms / max(1, item["runtime_ms_median"]), 2)

        result = {
            "generated_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            "environment": {
                "spark_version": spark.version,
                "master": master,
                "python": os.sys.version.split()[0],
                "spark_ui": "http://127.0.0.1:4040",
            },
            "dataset": {
                "name": "bank_demo.dwd_txn (synthetic, seed 20261217)",
                "scale_factor": scale,
                "rows": rows,
                "hot_merchant": "M0001 (~30% of transactions)",
                "shuffle_partitions": shuffle_partitions,
            },
            "groups": groups,
        }
        return result
    finally:
        spark.stop()


def write_reports(result: dict[str, Any]) -> None:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    json_path = RESULTS_DIR / "benchmark.json"
    json_path.write_text(json.dumps(result, ensure_ascii=False, indent=2), encoding="utf-8")

    lines = [
        "# Spark 性能对比实验（自动生成）",
        "",
        f"- 生成时间：{result['generated_at']}",
        f"- 环境：Spark {result['environment']['spark_version']} / {result['environment']['master']}",
        f"- 数据：{result['dataset']['name']}，放大 {result['dataset']['scale_factor']} 倍，共 {result['dataset']['rows']:,} 行",
        f"- 热点商户：{result['dataset']['hot_merchant']}；shuffle partitions：{result['dataset']['shuffle_partitions']}",
        "",
    ]
    for group_name, group in result["groups"].items():
        title = "Join 策略对比" if group_name == "join" else "聚合数据倾斜对比"
        lines += [
            f"## {title}",
            "",
            "| 方案 | 中位耗时 (ms) | 相对基线加速 | Shuffle Read (MB) | Tasks | Spill (MB) |",
            "| --- | ---: | ---: | ---: | ---: | ---: |",
        ]
        for item in group["experiments"]:
            lines.append(
                f"| {item['label']} | {item['runtime_ms_median']:,} | "
                f"{item['speedup_vs_baseline']:.2f}x | "
                f"{item['shuffle_read_bytes_median'] / 1024 / 1024:.1f} | "
                f"{item['tasks_median']} | "
                f"{item['spill_bytes_median'] / 1024 / 1024:.1f} |"
            )
        lines.append("")
    (RESULTS_DIR / "benchmark.md").write_text("\n".join(lines), encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description="Benchmark join strategies and skew aggregation on synthetic bank data")
    parser.add_argument("--scale", type=int, default=50, help="Replication factor of dwd_txn (default: 50)")
    parser.add_argument("--iterations", type=int, default=3, help="Timed iterations per experiment (default: 3)")
    parser.add_argument("--shuffle-partitions", type=int, default=16, help="spark.sql.shuffle.partitions (default: 16)")
    parser.add_argument("--master", default="local[4]", help="Spark master (default: local[4])")
    args = parser.parse_args()
    result = run_benchmark(args.scale, args.iterations, args.shuffle_partitions, args.master)
    write_reports(result)
    print(f"[benchmark] reports written to {RESULTS_DIR}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())