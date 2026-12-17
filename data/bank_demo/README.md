# 合成银行演示数据

本目录数据来自配套教学项目 `spark-interview-training` 的合成银行数据（固定随机种子 `20261217` 生成，**非真实客户数据**），用于跑通本框架的示例流水线和性能实验。

- `dwd_txn.csv`：24,000 行交易明细；`merchant_id=M0001` 占约 30% 交易，用于演示数据倾斜。
- `merchants.csv`：200 行商户维表（小表，适合 broadcast join）。
- `customers.csv` / `accounts.csv` / `branches.csv` / `products.csv`：其他合成银行维表。
- `amount` 为保留两位小数的字符串，示例配置中显式 `cast` 成 `decimal(12,2)`。

原始数据由 `spark-interview-training/tools/gen_bank_demo.py` 生成，schema 与原项目 `data/synthetic/bank_demo/README.md` 一致。