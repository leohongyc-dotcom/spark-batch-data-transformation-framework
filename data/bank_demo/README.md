# 合成银行演示数据

本目录是为示例流水线与性能实验准备的**纯合成**银行数据（固定随机种子 `20261217` 生成，**不含任何真实客户信息**），可以随仓库分发、可重复重跑。

| 文件 | 内容 | 在示例中的用途 |
| --- | --- | --- |
| `dwd_txn.csv` | 24,000 行交易明细（`txn_id, account_id, cust_id, branch_id, merchant_id, product_id, amount, txn_ts, dt, status`） | 主事实表；`merchant_id=M0001` 占约 30% 交易，用于演示数据倾斜；含少量重复 `txn_id` 与失败交易，用于演示去重与过滤 |
| `merchants.csv` | 200 行商户维表（`merchant_id, merchant_name, category, city`） | 小维表，适合 broadcast join |
| `customers.csv` | 客户维表 | 客户属性关联 |
| `accounts.csv` | 账户维表 | 账户 → 客户/分行关联 |
| `branches.csv` | 分行维表 | 机构维度 |
| `products.csv` | 产品维表 | 产品维度 |

约定：

- `amount` 为保留两位小数的字符串，示例配置里显式 `cast` 成 `decimal(12,2)`，这样能演示"类型不规范导致的口径问题"。
- `dt` 为分区日期列，示例配置按 `dt` 分区写出。
- 需要更大数据量做性能对比时，用 `benchmark/benchmark_skew.py` 按倍数放大，不要修改原始 CSV。
