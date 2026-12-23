# Spark 批数据处理转换框架（Spark Batch Data Transformation Framework）

一个面向 **Spark 批量数据转换** 的配置驱动、可扩展框架参考实现：用一份 YAML/JSON 描述数据源、转换步骤、数据质量规则和输出，把清洗、去重、字段转换、Join、聚合、质量校验和运行指标从重复的脚本里抽离出来，变成可复用、可测试、可扩展的组件。

> 名称：中文名 **Spark 批数据处理转换框架**，英文名 **Spark Batch Data Transformation Framework**；命令行入口 `stf`，Python 导入包名 `spark_transform_framework`。
>
> 定位：**批量处理（Batch）**，不包含流式计算。示例数据全部是合成银行数据，不含任何真实客户信息。
>
> 代码仓库：<https://github.com/leohongyc-dotcom/spark-batch-data-transformation-framework>（GitHub Actions CI 已通过）

## 为什么做这个框架

银行批量 ETL 场景里，常见的真实问题是：

- 清洗、过滤、聚合、关联逻辑散落在一个个独立脚本和 SQL 里，复制粘贴多、复用少；
- 每个任务都在重复写：怎么读文件、怎么校验、怎么写错误数据、怎么记录运行结果；
- 口径变化时改动面大、回归成本高；
- 遇到数据倾斜、Join 性能问题，没有统一的实验和调优入口。

本框架的回答是：**新增一条批量转换链路 = 一份配置 + 复用/注册 Transformer**，而不是再复制一个新脚本。

## 核心特性

- **配置驱动**：YAML / JSON 定义 `sources → transform steps → quality → sink`，支持 `${ENV}` 环境变量插值。
- **强类型校验**：Pydantic v2 校验 Pipeline / Step / Sink / Quality；每个 Transformer 有自己的 `params_model`，提交 Spark 前就把参数错误挡下来。
- **DAG 编排**：步骤可以引用 source 或其他 step；自动拓扑排序、检测循环依赖、推断默认输入与最终输出。
- **插件化 Transformer SPI**：统一 `resolve_inputs` / `transform` 接口；内置 filter、select、cast、rename、drop_columns、with_column、deduplicate、join、aggregate、repartition、limit、**sql**（整段 Spark SQL，多语句、临时视图）；支持 Python entry point 发现第三方插件。
- **数据质量与隔离**：`not_null / unique / range / accepted_values / expression / row_count` 规则；error 级问题行进入 quarantine，阻断 sink 写入，warn 级只记录；一次聚合 action 收集所有规则指标。
- **批量可靠性**：幂等重跑（幂等键 + 运行台账，同批次重复提交直接跳过）、`overwrite_partitions` 动态分区覆盖、`atomic_write` 先写 `__staging__` 再整体替换，失败不留半个分区。
- **运行指标与血缘事件**：记录每一步耗时、输入输出、质量指标，输出 `runs/<run_id>.json`、`lineage/<run_id>.jsonl`，并额外产出 **OpenLineage RunEvent**（`lineage/<run_id>.openlineage.jsonl`，START + COMPLETE/FAIL，含 schema / outputStatistics / 数据质量 facet）。
- **数据画像与数据故事导出**：`stf export-story` 可输出 `spark-story.json`，包含源表/结果表画像、逐步骤行数与 Schema 变化、质量校验与隔离区演练、benchmark 对照，供前端直接渲染交互式数据实验台。
- **REST API**：FastAPI 提供健康检查、插件列表、配置校验、提交运行、查询运行结果；可选 `X-API-Key` 和路径白名单。
- **工程化**：pytest + 本地 PySpark 单测、GitHub Actions CI、Dockerfile / Docker Compose、可重复 benchmark 脚本。
- **可解释的性能实测**：仓库自带 `benchmark/benchmark_skew.py`，在合成银行数据上对比 Join 策略和聚合倾斜处理（结果见下方）。

## 架构

```text
任务配置 / 元数据 (YAML / JSON)
          │
          ▼
Schema 校验与参数注入（Pydantic + 插件 params_model）
          │
          ▼
Pipeline DAG 解析（输入引用 → 拓扑排序 → ExecutionPlan）
          │
          ▼
Transformer 插件执行（PySpark DataFrame / Spark SQL 表达式）
          │
          ▼
数据质量校验（规则 mask → 指标 → quarantine / 阻断）
          │
          ▼
Sink 写入 + 运行指标 + 血缘事件 + REST API / CLI
```

核心抽象：

| 抽象 | 职责 |
| --- | --- |
| `PipelineSpec` / `StepSpec` / `SinkSpec` | 声明式配置模型，提交 Spark 前完成结构校验 |
| `Transformer` SPI | 统一插件接口；每个组件声明自己的 `params_model` |
| `TransformerRegistry` | 注册、查找、参数校验、entry point 插件发现 |
| `ExecutionPlan` / `build_plan` | 解析输入依赖、拓扑排序、循环检测、输出选择 |
| `PipelineEngine` | 读取 source、执行 DAG、质量校验、写 sink、记录 metrics/lineage |
| `evaluate_quality` | 行级质量 mask、隔离区、规则指标 |

## 快速开始

环境要求：Python 3.10+、Java 17（PySpark 3.5.x）。Windows 本地还需要 `winutils`：把 `winutils.exe`、`hadoop.dll` 放进 `HADOOP_HOME\bin`，并把该目录加进 `PATH`（只设 `HADOOP_HOME` 不设 `PATH` 会在写文件时报 `UnsatisfiedLinkError: NativeIO$Windows.access0`）。详见 `docs/architecture.md` 的环境说明。

```powershell
cd spark-batch-data-transformation-framework
python -m venv .venv
. .\.venv\Scripts\Activate.ps1
pip install -e ".[dev]"

# 1. 查看已注册组件（不需要启动 Spark）
stf list-transforms

# 2. 只校验配置（不启动 Spark）
stf validate configs\bank_txn_summary.yaml

# 3. 运行合成银行数据流水线
stf run configs\bank_txn_summary.yaml --master "local[4]" `
  --runs-dir data\runs --lineage-dir data\lineage --json

# 3b. 整段 SQL + 幂等 + OpenLineage 的分层示例（第二次运行会直接跳过）
stf validate configs\bank_txn_sql_idempotent.yaml
stf run configs\bank_txn_sql_idempotent.yaml --runs-dir data\runs --lineage-dir data\lineage
stf run configs\bank_txn_sql_idempotent.yaml --runs-dir data\runs --lineage-dir data\lineage   # SKIPPED
stf ledger configs\bank_txn_sql_idempotent.yaml --runs-dir data\runs
stf run configs\bank_txn_sql_idempotent.yaml --force --runs-dir data\runs --lineage-dir data\lineage

# 4. 运行测试
pytest -q

# 5. 启动本地 REST API（默认只监听 127.0.0.1:8000）
stf serve --host 127.0.0.1 --port 8000

# 6. 导出数据故事快照（供前端可视化渲染）
stf export-story configs\bank_txn_summary.yaml --output spark-story.json `
  --benchmark benchmark\results\benchmark.json --samples 3 --top-values 8
```

Windows 下如果已经配置了 PySpark 环境（`JAVA_HOME`、`HADOOP_HOME`、`PYSPARK_PYTHON`），也可以直接使用已有虚拟环境，只需把项目 `src` 加入 `PYTHONPATH`：

```powershell
$env:PYTHONPATH = "E:\hyc\projects\spark-batch-data-transformation-framework\src"
python -m spark_transform_framework validate configs\bank_txn_summary.yaml
```

### 实时运行演示台（`demo/live`）

把真实执行过程推到浏览器上：引擎通过 `PipelineEngine(event_hook=...)` 抛出结构化事件（`run_start`、`source_loaded`、`step_start/completed`、`quality_checked`、`sink_written`、`run_skipped`、`run_finished`），演示服务用 SSE 转发，页面上能看到 DAG 节点逐个点亮、每一步行数与耗时、质量规则结果和幂等台账。

```powershell
# 最省事：直接双击项目根目录的「启动演示台.cmd」
# 或者用 PowerShell 执行（自动设好环境变量、启动服务并打开浏览器）
.\demo\live\start.ps1
# 默认 http://127.0.0.1:8777；该端口被系统保留或占用时会自动顺延到下一个可用端口
# 想固定端口：先设置 STF_DEMO_PORT，启动脚本会沿用
```

页面上的四个动作正好覆盖框架的重跑语义：

| 动作 | 结果 |
| --- | --- |
| 运行一次 | 真实跑 4 个 step，输出 3913 行，写 parquet + 血缘 + 台账 |
| 同 key 再跑 | 幂等命中，毫秒级 `skipped`，不启动 Spark、不碰 sink、不发 OpenLineage |
| 强制重跑 | 同 key 但 `strategy=rerun`，复用同一个 SparkSession，几秒到十几秒（取决于机器） |
| 重置演示数据 | 删掉 `data/demo_live/`（仅演示目录），回到空台账 |

演示流水线配置见 [`configs/demo_live.yaml`](configs/demo_live.yaml)，产物与台账落在 `data/demo_live/`（已 gitignore）。

### 在 IDE 里打开（PyCharm / IntelliJ IDEA + Python 插件）

本地已生成 `.idea` 配置（不入库），导入后通常无需手工设置：

- **解释器**：`Python 3.10 (.venv)`，指向 `.venv\Scripts\python.exe`；源码根为 `src`（测试根 `tests`），`.venv` 与 `data/processed|scaled|runs|lineage` 已排除索引。
- **运行配置**：`pytest 全部测试`、`stf run bank_txn_sql_idempotent`、`stf serve (REST API)`；三者都已带上 `JAVA_HOME`、`HADOOP_HOME`、`PYSPARK_PYTHON`、`PYSPARK_DRIVER_PYTHON`。
- 如果 IDE 提示解释器无效，在 *Project Structure → SDK* 里重新选一次 `.venv\Scripts\python.exe` 即可（SDK 名 `Python 3.10 (spark-batch-data-transformation-framework)`）。

## 配置示例

完整示例见 [`configs/bank_txn_summary.yaml`](configs/bank_txn_summary.yaml)：

```yaml
job: bank_txn_summary
spark:
  app_name: bank_txn_summary
  master: local[4]
  shuffle_partitions: 4
  conf:
    spark.sql.adaptive.enabled: "true"
sources:
  txn:
    type: csv
    path: ../data/bank_demo/dwd_txn.csv
    options: { header: true, inferSchema: true }
  merchants:
    type: csv
    path: ../data/bank_demo/merchants.csv
    options: { header: true, inferSchema: true }
transform:
  - id: dedup_txn
    type: deduplicate
    input: txn
    subset: [txn_id]
  - id: valid_txn
    type: filter
    input: dedup_txn
    condition: "amount IS NOT NULL AND CAST(amount AS DECIMAL(12, 2)) > 0 AND status = 'SUCCESS'"
  - id: typed_txn
    type: cast
    columns: { amount: decimal(12,2) }
  - id: txn_with_merchant
    type: join
    left: typed_txn
    right: merchants
    on: [merchant_id]
    how: left
    broadcast: true
  - id: merchant_summary
    type: aggregate
    group_by: [merchant_id, merchant_name, category]
    aggs:
      - { name: txn_cnt, func: count, field: "*" }
      - { name: total_amount, func: sum, field: amount }
quality:
  quarantine_path: ../data/processed/txn_summary_quarantine
  fail_on_error: true
  rules:
    - { id: required_columns, type: not_null, columns: [merchant_id, merchant_name, txn_cnt] }
    - { id: unique_merchant, type: unique, columns: [merchant_id] }
    - { id: positive_total, type: expression, condition: "total_amount > 0" }
sink:
  type: parquet
  path: ../data/processed/txn_summary
  mode: overwrite
```

说明：

- 相对路径相对于**配置文件所在目录**解析；`${VAR}` / `${VAR:-default}` 可注入环境变量。
- 步骤公共字段：`id`、`type`、`input` / `inputs`、`cache`、`description`；其余字段是该 Transformer 的参数（由 `params_model` 校验）。
- 例子中 `valid_txn` 的 `input` 指定了上游；不写 `input` 时默认取上一个步骤（或唯一 source）。
- `YAML` 中 `on` 作为 join 字段名可正常使用（配置加载器把 YAML 1.1 的 `on/off/yes/no` 布尔解析限制回 `true/false`）。

## 内置 Transformer

| 类型 | 作用 | 关键参数 |
| --- | --- | --- |
| `filter` | 按 Spark SQL 表达式过滤行 | `condition` |
| `select` | 选择/重排字段 | `columns` |
| `cast` | 字段类型转换 | `columns: {col: dtype}` |
| `rename` | 重命名字段 | `columns: {old: new}` |
| `drop_columns` | 删除字段 | `columns` |
| `with_column` | 新增/覆盖字段（SQL 表达式） | `name`, `expression` |
| `deduplicate` | 去重，可按 key 保留最新记录 | `subset`, `order_by` |
| `join` | 关联两个输入，支持 broadcast 提示 | `left`, `right`, `on`, `how`, `broadcast` |
| `aggregate` | 分组聚合 | `group_by`, `aggs`（count/sum/avg/min/max/count_distinct） |
| `repartition` | 调整分区数 / 按列分区 / coalesce | `num_partitions`, `columns`, `coalesce` |
| `limit` | 截取前 N 行 | `n` |
| `sql` | 跑整段 Spark SQL：上游输入自动注册为临时视图，支持多条语句（最后一条返回结果）、`sql_file`、额外视图映射 | `query` 或 `sql_file`，`views: {view: input}` |

`sql` 是最贴近"银行平台把既有 SQL 资产接进来"的组件：一条 step 就能完成窗口去重、CTAS/临时视图、维表关联和聚合，不需要为每种组合新增算子。

### 扩展自定义 Transformer

```python
from pydantic import BaseModel, Field
from pyspark.sql import functions as F
from spark_transform_framework import Transformer


class MaskPhoneParams(BaseModel):
    column: str = Field(min_length=1)
    keep_last: int = Field(default=4, ge=0)


class MaskPhoneTransformer(Transformer):
    name = "mask_phone"
    params_model = MaskPhoneParams

    def transform(self, inputs, params, ctx):
        df = next(iter(inputs.values()))
        col = F.col(params.column)
        masked_length = F.greatest(F.length(col) - F.lit(params.keep_last), F.lit(0))
        masked = F.concat(F.repeat(F.lit("*"), masked_length), F.expr(f"RIGHT({params.column}, {params.keep_last})"))
        return df.withColumn(params.column, masked)
```

注册方式有两种：

1. 代码注册：`registry.register("mask_phone", MaskPhoneTransformer)`；
2. 打包为插件，在 `pyproject.toml` 声明 entry point `spark_transform_framework.transformers`，`PipelineEngine(load_entry_points=True)` 自动发现。

## 数据质量

- 每条规则可设 `severity: error`（默认）或 `warn`。
- 所有行级规则被转成布尔 mask，一次 `agg` 同时算出总行数、每条规则违规数、隔离行数；error 级违规行进入 quarantine。
- `fail_on_error: true`（默认）时，若 error 规则失败：先写 quarantine，再抛 `DataQualityError`，**不写 sink**；`fail_on_error: false` 时写 clean 行到 sink 并保留 metrics。
- `row_count` 规则检查总行数上下限。

## 重跑语义：幂等、原子落盘、血缘

银行批量最常见的事故不是"跑不出来"，而是"重跑一遍数据翻倍"。这三块是配套的：

**1）幂等重跑（`idempotency`）**

```yaml
idempotency:
  key: "${BIZ_DATE}"     # 通常来自调度：业务日期、批次号
  strategy: skip         # skip: 已成功过就跳过；rerun: 只记账不跳过
```

- 框架把 `job + key + 配置指纹(spec_hash)` 写进运行台账 `<runs_dir>/ledger.jsonl`；三者都命中且历史状态为 `success` 时，**直接返回 `status: skipped`，不启动 Spark、不碰 sink**。
- 配置改过（比如过滤条件变了）指纹就变，不会误跳过——这一点比"只看 file existence"的写法安全。
- 命令行：`stf ledger <config>` 查台账；`stf run <config> --force` 强制重跑；`--idempotency-key 2026-12-01` 临时覆盖键。
- 实测：同一业务日期第二次提交，`SKIPPED ... reason=idempotency_key_already_completed`，sink 文件 mtime 不变。

**2）原子落盘（`sink.atomic_write: true`）**

先写同级 `<path>.__staging__`，成功后再替换正式目录；失败时正式目录保持上一次的完整结果，不会出现"删了旧数据、新数据写一半"的窗口。仅对 `mode: overwrite` + 本地路径生效，其他组合如实直写（不给假保证）。

**3）OpenLineage 血缘（`lineage.format`）**

```yaml
lineage:
  format: both            # internal | openlineage | both
  namespace: stf.bank.batch
```

- `internal`：框架自有 JSONL（轻量、好渲染）。
- `openlineage`：标准 RunEvent，`lineage/<run_id>.openlineage.jsonl`，一个任务两条事件（START、COMPLETE/FAIL），`runId` 由 `namespace/job/run_id` 派生 uuid5，可稳定关联。
- facet 只填能真话填的字段：输入 `dataSource` + `schema`，输出 `schema` + `outputStatistics.rowCount` + 自定义 `dataQualityMetrics`（规则数、干净行、隔离行、quarantine 路径），失败时带 `error.message`。
- 幂等跳过的运行**不发** OpenLineage 事件（没产生新数据，发了会让平台误判表已刷新）。

## 数据画像与数据故事


框架除了服务生产任务，也可以把一次真实运行“讲清楚”：

- `profile_dataframe()`：对每个源表和 sink 输出计算行数、Schema、空值率、近似 distinct、数值 min/max/mean/分位数/直方图、低中基数 Top 取值和样例行；`rows_to_records()` 在样例中保留 `null` 字段，方便排查隔离区问题行。
- `RunResult.sources` 与 `StepRunMetric`：当 `spark.collect_step_stats: true` 时，记录每个步骤的输入/输出行数、行数变化、耗时、物化耗时和 Schema；`schema_changes` 对比主输入展示新增/移除/类型变化字段（Join 会显示从维表带入的列）。
- `stf export-story <config> --output <file> [--benchmark <benchmark.json>] [--samples N] [--top-values N]`：一次导出前端可直接渲染的 JSON；会临时强制开启逐步骤统计，并在配置失败时仍保留 quarantine 样例行。逐步骤 count/cache 会带来额外开销，因此该开关默认关闭，仅演示/导出时打开。
- `examples/export_demo_story.py`：在正常运行之外，临时向合成交易数据注入 2 条未知商户交易（不修改原始 CSV），把质量拦截（2 行进入隔离区、sink 阻断）合并进同一份 `spark-story.json`。

## 性能实验（真实实测）

数据：`data/bank_demo/dwd_txn.csv` 是合成的银行交易数据，24,000 行，`merchant_id=M0001` 占约 30%；benchmark 将其放大 50 倍到 **1,200,000 行**（`local[4]`、`spark.sql.shuffle.partitions=16`、Spark 3.5.9）。每个实验先 warm-up，再随机顺序跑 3 次取中位数；耗时来自 wall clock，shuffle / spill / tasks 来自 Spark REST API。

**Join 策略：交易事实表 inner join 200 行商户维表，再按 category 聚合**

| 方案 | 中位耗时 | 相对基线 | Shuffle Read | Tasks |
| --- | ---: | ---: | ---: | ---: |
| Sort-Merge Join（关闭 broadcast、AQE 关闭） | 1,758 ms | 1.00x | 0.56 MB | 37 |
| Broadcast Join | 950 ms | **1.85x** | <0.01 MB | 21 |
| Broadcast Join + AQE | 958 ms | 1.84x | <0.01 MB | 6 |

**聚合倾斜：按 merchant_id 聚合（热点 key M0001 占 30% 交易）**

| 方案 | 中位耗时 | 相对基线 | Tasks |
| --- | ---: | ---: | ---: |
| 普通 GROUP BY | 1,015 ms | 1.00x | 20 |
| 两阶段加盐聚合（8 salt buckets） | 1,566 ms | 0.65x | 36 |

解读：

- 小维表 Join 用 broadcast 把大表 shuffle 消掉，收益直接体现在耗时和 shuffle 量上。
- 在这个数据规模 + 4 核本地环境下，**加盐聚合反而更慢**：SPARK 的 map-side partial aggregation 已经把 200 个 key 的中间结果压得很小，额外一轮 shuffle 和 8 倍 key 展开的开销超过了倾斜带来的长尾。所以加盐不是默认开关——要根据数据量、热点程度、并行度实测决定。这个“不盲上加盐”的结论本身就是框架想展示的工程判断。
- 完整结果和复现命令见 [`benchmark/results/benchmark.md`](benchmark/results/benchmark.md) 与 [`docs/benchmark.md`](docs/benchmark.md)。

## REST API

`stf serve` 启动后访问 `http://127.0.0.1:8000/api/docs` 查看 OpenAPI：

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查 |
| GET | `/api/transforms` | 已注册 Transformer 及参数 JSON Schema |
| POST | `/api/pipelines/validate` | 校验 pipeline 配置，返回执行计划 |
| POST | `/api/pipelines/run` | 提交并同步执行（本地/可信环境） |
| GET | `/api/runs` | 最近的运行结果 |
| GET | `/api/runs/{run_id}` | 某次运行结果 |

安全边界：默认绑定 `127.0.0.1`；可通过环境变量 `STF_API_KEY` 启用 `X-API-Key` 鉴权，通过 `STF_ALLOWED_BASE_DIR` 把数据路径限制在指定目录内。**不要把能执行任意配置的 API 直接暴露到公网**；如果要在线上展示，建议只暴露“配置校验 + DAG 预览 + 预计算样例结果”，执行放到受控环境。

## 测试与工程化

- `pytest -q`：44 个测试，覆盖配置校验、插件注册、DAG 拓扑/环检测、各 Transformer、质量规则与 quarantine、数据画像、数据故事导出、端到端 engine（sink、runs、lineage）、FastAPI 接口、SQL 组件、幂等台账与原子落盘、OpenLineage 事件。
- `.github/workflows/ci.yml`：Ubuntu + Java 17 + Python 3.11，安装依赖并运行 pytest。
- `Dockerfile` / `docker-compose.yml`：本地容器化运行 API。
- 代码结构见 [`docs/architecture.md`](docs/architecture.md)。

## 项目结构

```text
spark-batch-data-transformation-framework/
├── configs/bank_txn_summary.yaml   # 示例配置：合成银行交易批量流水线
├── data/bank_demo/                 # 合成银行演示数据（非真实数据）
├── benchmark/benchmark_skew.py     # 可重复性能实验脚本
├── benchmark/results/              # 真实实测结果 (benchmark.json / benchmark.md)
├── examples/export_demo_story.py  # 正常运行 + 脏数据演练，导出 spark-story.json
├── src/spark_transform_framework/
│   ├── spec.py                     # Pydantic 配置模型
│   ├── config.py                   # YAML/JSON 加载、环境变量、相对路径
│   ├── registry.py                 # Transformer SPI + 注册表
│   ├── builtins.py                 # 内置 Transformer
│   ├── dag.py                      # 依赖解析 + 拓扑排序
│   ├── quality.py                  # 数据质量规则与隔离区
│   ├── lineage.py                  # OpenLineage RunEvent 序列化
│   ├── engine.py                   # Spark 执行引擎 + metrics/lineage + 幂等台账
│   ├── profile.py                  # DataFrame 数据画像
│   ├── story.py                    # 数据故事快照构建/导出
│   ├── api.py                      # FastAPI 接口
│   └── cli.py                      # 命令行（validate/run/ledger/serve/export-story）
├── tests/                          # pytest + 本地 PySpark 单测
├── docs/                           # 架构、扩展与 benchmark 说明
├── Dockerfile / docker-compose.yml
└── .github/workflows/ci.yml
```

## 当前限制（有意保持最小版本）

- 仅支持批量处理，不包含 Structured Streaming；调度交给 Airflow / DolphinScheduler 等外部系统。
- Source/Sink 直接使用 Spark 支持的路径（本地 / HDFS / S3 等），没有做数据目录 catalog 管理。
- 配置里的 SQL 表达式只适合可信作者编写；如果开放给不可信用户，需要进一步做表达式白名单/沙箱。
- 幂等实现是运行台账+跳过、分区覆盖+staging 替换，不是事务级 MERGE；要求按主键更新的场景应接 Delta/Iceberg MERGE。
- 运行记录与台账默认落在本地 JSON/JSONL 文件；OpenLineage 事件已按标准格式落盘，但尚未内置 HTTP transport 直推 Marquez 等服务端。