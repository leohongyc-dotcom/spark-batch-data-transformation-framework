# Spark 性能对比实验（自动生成）

- 生成时间：2026-12-17T12:10:49Z
- 环境：Spark 3.5.9 / local[4]
- 数据：bank_demo.dwd_txn (synthetic, seed 20261217)，放大 50 倍，共 1,200,000 行
- 热点商户：M0001 (~30% of transactions)；shuffle partitions：16

## Join 策略对比

| 方案 | 中位耗时 (ms) | 相对基线加速 | Shuffle Read (MB) | Tasks | Spill (MB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| Sort-Merge Join（关闭广播） | 1,758 | 1.00x | 0.6 | 37 | 0.0 |
| Broadcast Join | 950 | 1.85x | 0.0 | 21 | 0.0 |
| Broadcast Join + AQE | 958 | 1.84x | 0.0 | 6 | 0.0 |

## 聚合数据倾斜对比

| 方案 | 中位耗时 (ms) | 相对基线加速 | Shuffle Read (MB) | Tasks | Spill (MB) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 普通 GROUP BY | 1,015 | 1.00x | 0.0 | 20 | 0.0 |
| 两阶段加盐聚合 | 1,566 | 0.65x | 0.0 | 36 | 0.0 |
