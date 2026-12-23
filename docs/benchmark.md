# 性能对比实验说明

## 1. 实验目的

验证两类 JD 中常见的 Spark 性能问题：

1. **Join 策略**：交易事实表（大表）关联商户维表（200 行小表），Sort-Merge Join 与 Broadcast Join 的差异。
2. **聚合数据倾斜**：交易按 `merchant_id` 聚合，热点商户 `M0001` 占约 30% 交易，普通 `GROUP BY` 与两阶段加盐聚合的差异。

数据来自 `data/bank_demo/` 的合成银行数据（固定随机种子 `20261217`，非真实数据）。基准测试脚本把它放大 50 倍：24,000 × 50 = **1,200,000 行**。

## 2. 实验环境

- Spark 3.5.9，Java 17，PySpark
- `local[4]`，`spark.sql.shuffle.partitions = 16`
- Windows 11，Intel i7-10510U（4 核 8 线程），32 GB RAM
- 每个实验组：先做 1 次 warm-up；然后随机顺序跑 3 次计时，取中位数
- 耗时来自 `time.perf_counter()`；shuffle / spill / tasks 来自 Spark UI REST API 按新增 stage 汇总

## 3. 结果

### Join 策略对比

查询逻辑：

```python
txn.join(merchants, on="merchant_id", how="inner") \
   .groupBy("category") \
   .agg(F.count("*").alias("txn_cnt"), F.sum("amount").alias("total_amount")) \
   .collect()
```

| 方案 | 中位耗时 | 相对基线 | Shuffle Read | Tasks | Spill |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sort-Merge Join（关闭 broadcast、AQE 关闭） | 1,758 ms | 1.00x | 0.56 MB | 37 | 0 |
| Broadcast Join | 950 ms | **1.85x** | <0.01 MB | 21 | 0 |
| Broadcast Join + AQE | 958 ms | 1.84x | <0.01 MB | 6 | 0 |

分析：

- 商户维表只有 200 行，远小于默认广播阈值（10 MB）。显式 broadcast 后，交易大表不再为 join 做 shuffle，耗时从 1.76s 降到 0.95s。
- AQE 开启后进一步把 tasks 从 21 降到 6（动态合并分区），但小数据量下耗时与纯广播接近，差异不大。
- 结论：**维表足够小时，优先 broadcast join；AQE 作为自适应分区合并的补充**。

### 聚合倾斜对比

查询逻辑：

```python
# baseline
txn.groupBy("merchant_id").agg(F.count("*").alias("txn_cnt"), F.sum("amount").alias("total_amount"))

# salted 两阶段
salted = txn.withColumn("salt", F.pmod(F.xxhash64("merchant_id"), F.lit(8)))
partial = salted.groupBy("merchant_id", "salt").agg(...)
partial.groupBy("merchant_id").agg(F.sum("txn_cnt"), F.sum("total_amount"))
```

| 方案 | 中位耗时 | 相对基线 | Tasks | Shuffle Read |
| --- | ---: | ---: | ---: | ---: |
| 普通 GROUP BY | 1,015 ms | 1.00x | 20 | <0.01 MB |
| 两阶段加盐聚合（8 buckets） | 1,566 ms | 0.65x | 36 | 0.02 MB |

分析：

- 这个结果**没有出现“加盐后更快”**，反而变慢约 54%。原因：
  1. `groupBy` 在 map 端有 partial aggregation（combiner），200 个商户 key 的中间结果本来就很小，shuffle 量不是瓶颈；
  2. 加盐把 key 从 200 个展开成 1600 个，多了一轮 shuffle 和第二次聚合，tasks 从 20 增到 36；
  3. 本地 4 核、120 万行的规模下，热点分区的长尾时间还不足以抵消额外的 shuffle 开销。
- 结论：**加盐不是默认开关**。它更适合热点 key 极大、key 基数高、shuffle 数据量大且并行度受限的场景；是否启用应以 Spark UI 的 task 耗时分布、shuffle 量和实测结果为准。这个“先定位、再调参、用数据说话”的判断过程本身就是性能优化能力的一部分。

## 4. 复现

```powershell
cd E:\hyc\projects\spark-batch-data-transformation-framework
. .\.venv\Scripts\Activate.ps1
python benchmark\benchmark_skew.py --scale 50 --iterations 3
```

结果会写入：

- `benchmark/results/benchmark.json`（完整原始数据）
- `benchmark/results/benchmark.md`（自动生成的 Markdown 表）
- 缩放后的 Parquet 数据在 `data/scaled/`（已 gitignore，可重新生成）

## 5. 已知实验限制

- 这是单机 `local[4]` 实验，不等价于多节点集群；分布式环境中的网络、磁盘和调度开销可能改变具体数值。
- 结果反映的是本数据集本机上的相对趋势；引用时应同时说明执行环境、数据规模和测量方式，不把本地结果夸大成生产数字。