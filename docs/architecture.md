# 架构与扩展说明

## 1. 设计目标

**Spark 批数据处理转换框架**（Spark Batch Data Transformation Framework）是针对 **Spark 批量数据转换** 的框架参考实现，重点不是再写一个 ETL 脚本，而是回答三个工程问题：

1. 新增一条批量转换链路时，如何少写重复代码、尽量只写配置？
2. 新组件（Transformer）如何像插件一样接入，并且能在提交 Spark 前发现参数错误？
3. 每次运行的质量、耗时、输入输出和血缘，如何被统一记录并暴露给平台？

## 2. 分层结构

| 层 | 代码 | 职责 |
| --- | --- | --- |
| 配置层 | `spec.py`, `config.py` | Pydantic 模型校验、`${ENV}` 插值、相对路径解析 |
| 插件层 | `registry.py`, `builtins.py` | Transformer SPI、参数模型、注册表、entry point 发现 |
| 编排层 | `dag.py` | 输入引用解析、拓扑排序、循环依赖检测、输出选择 |
| 执行层 | `engine.py` | SparkSession 管理、读取 Source、按 DAG 执行、写 Sink、幂等台账 |
| 质量层 | `quality.py` | 规则 mask、单次聚合收集指标、quarantine 隔离 |
| 血缘层 | `lineage.py` | 把一次运行序列化成 OpenLineage RunEvent（START / COMPLETE / FAIL） |
| 数据故事层 | `profile.py`, `story.py` | DataFrame 画像、逐步骤行数/Schema 追踪、导出供前端渲染的数据快照 |
| 接口层 | `cli.py`, `api.py` | 命令行（含 `export-story`）与 FastAPI REST 接口 |

## 3. 配置协议

### PipelineSpec

```yaml
job: bank_txn_summary
description: ...
version: "1.0"
spark:                     # SparkConfig
  app_name: bank_txn_summary
  master: local[4]         # 可省略；本地默认读 STF_MASTER 或 local[*]
  shuffle_partitions: 4
  conf:
    spark.sql.adaptive.enabled: "true"
source: ...                # 单 source 简写，别名固定为 source
sources:                   # 或者多个命名 source
  txn: { type: csv, path: ..., options: {...} }
  merchants: { type: csv, path: ..., options: {...} }
transform:                 # StepSpec 列表
  - id: ...
    type: ...
    input: ...             # 可选；默认取上一个步骤或唯一 source
    cache: false           # 可选：执行后 cache，结束时 unpersist
output: final_output       # 可选；默认取最后一个步骤 / 唯一 source
quality:                   # QualitySpec 或规则简写列表
  rules: [...]
  quarantine_path: ...
  fail_on_error: true
sink:                      # SinkSpec
  type: parquet
  path: ...
  mode: overwrite          # overwrite / append / error / ignore / overwrite_partitions
  partition_by: []
```

### 校验时机

- `PipelineSpec` 校验结构（必填字段、ID 规则、重复 step id、输出引用是否存在）。
- `TransformerRegistry.validate_step` 用每个插件的 `params_model` 校验该步骤的额外字段。
- `build_plan` 校验每个输入引用是否存在、是否存在循环依赖。
- **这些校验全部不需要启动 JVM/Spark**，所以 CLI 的 `validate` 和 API 的 `/api/pipelines/validate` 可以毫秒级返回。

### StepSpec 的“公共字段 + 插件参数”

`StepSpec` 声明 `id`, `type`, `input`, `inputs`, `cache`, `description`；其余字段放入 Pydantic 的 `model_extra`，通过 `step.params` 交给插件参数模型。例如：

```yaml
- id: txn_with_merchant
  type: join
  left: typed_txn
  right: merchants
  on: [merchant_id]
  how: left
  broadcast: true
```

其中 `left` / `right` / `on` / `how` / `broadcast` 会由 `JoinParams` 校验。

## 4. DAG 执行模型

1. 所有 source 别名和 step id 都是节点。
2. 每个 Transformer 实现 `resolve_inputs(step, default_input)`；默认是 `[step.input or previous_step]`，`JoinTransformer` 使用 `left`/`right`。
3. 根据输入引用建立依赖边，Kahn 拓扑排序；若存在环，抛 `ConfigError`。
4. 按拓扑顺序执行；每个步骤从 `inputs` 字典取上游 DataFrame，输出以 `step.id` 注册。
5. 最终输出由 `pipeline.output` 指定，否则推断为最后一个步骤（或唯一 source）。
6. `cache: true` 的步骤执行 `.cache()`，所有缓存 DataFrame 在运行结束的 `finally` 中 `unpersist()`。

## 5. 插件扩展

### 5.1 定义一个 Transformer

完整可运行示例见 [`examples/custom_transformer.py`](../examples/custom_transformer.py)：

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
        masked = F.concat(
            F.repeat(F.lit("*"), F.length(col) - F.lit(params.keep_last)),
            F.right(col, params.keep_last),
        )
        return df.withColumn(params.column, masked)
```

- `ctx` 类型是 `TransformContext`，包含 `job`、`step_id`、`run_id`、`spark`。
- 如果缺少字段，可以 raise `ConfigError`，引擎会保留清晰的错误信息。
- 返回值必须是 PySpark `DataFrame`；引擎会做类型检查。

### 5.2 注册插件

代码内注册：

```python
registry = default_registry()
registry.register("mask_phone", MaskPhoneTransformer)
```

第三方包发布时，在 `pyproject.toml` 中加入 entry point：

```toml
[project.entry-points."spark_transform_framework.transformers"]
mask_phone = "my_package.transformers:MaskPhoneTransformer"
```

`PipelineEngine(load_entry_points=True)` 会自动发现；CLI 默认开启 entry point 发现。

## 6. 数据质量实现

- 每条行级规则在 annotated DataFrame 上增加一个布尔 mask 列：
  - `not_null`: 任一列 isNull；
  - `unique`: `Window.partitionBy(cols)` 计数 > 1（用窗口避免额外 join）；
  - `range`: null 或超出上下界；
  - `accepted_values`: null 或不在允许集合中；
  - `expression`: 条件不为 TRUE（NULL 也视为不满足）。
- 一次 `agg` 同时返回总行数、每条规则的违规行数、以及违反任意 error 规则的行数。
- 只有 error 级规则会把行放入隔离区；warn 级只记录指标。
- `quarantine_path` 存在时，先写 quarantine；若 `fail_on_error: true` 且存在 error 违规，抛 `DataQualityError` 并**跳过 sink 写入**。
- 所有临时列在输出前 drop，sink 和 quarantine 的 schema 保持原样。

## 7. 运行指标与血缘

每次运行会生成：

- `RunResult`：run_id、status、started_at/finished_at、duration_ms、output_rows、每一步 `{step_id, transformer, inputs, duration_ms, cached}`、quality metrics。
- 若配置了 `runs_dir`，写 `runs/<run_id>.json`。
- 若配置了 `lineage_dir`，写 `lineage/<run_id>.jsonl`，事件包括 `source_loaded`、`step_completed`、`quality_checked`、`quarantine_written`、`sink_written`。
- `spark.collect_step_stats: true` 时，引擎会在每个 source 读取后和每个 transform 步骤后额外 count + 记录 schema，并 cache 中间结果以得到 `input_rows` / `rows_out` / `dropped_rows` / `materialize_ms`；默认关闭以避免生产任务的多余 action 开销。
- `stf export-story` 会临时开启逐步骤统计，结合 `profile.py` 的数据画像（空值率、近似 distinct、数值分位数/直方图、低中基数 Top 值、样例行）和 `story.py` 的步骤追踪，生成供前端渲染的 `spark-story.json`（可附带 `benchmark.json` 与隔离区演练结果）。

这些事件结构简单，后续可以替换为 OpenLineage / DataHub 等标准事件，或者落到数据库。

### 7.1 OpenLineage RunEvent

`lineage.format` 取 `both`（默认）或 `openlineage` 时，同一次运行还会写 `lineage/<run_id>.openlineage.jsonl`：

- 一个 run 两条事件：`START`（源表已知后）和 `COMPLETE` / `FAIL`（结束，带 `error.message`）。
- `run.runId` = `uuid5(NAMESPACE_URL, "{namespace}/{job}/{run_id}")`，与框架 run_id 可稳定互查。
- 输入数据集 facet：`dataSource`（CSV/Parquet/JSON + 路径）、`schema`（列名/类型/可空）。
- 输出数据集 facet：`schema`、`outputStatistics.rowCount`，outputFacet `dataQualityMetrics`（规则明细、干净行、隔离行、quarantine 路径）。
- job facet：`jobType=BATCH`、`integration=SPARK`、`processingType=BATCH`；run facet 记录 `appName`、`master`、框架 run_id。
- 幂等跳过的运行不写 OpenLineage 事件（没有新数据产出）。

### 7.2 幂等与原子落盘

- `idempotency.key`（一般来自调度变量）+ `spec_hash`（PipelineSpec 的 SHA256 前 16 位）+ `job` 三元组写入 `<runs_dir>/ledger.jsonl`。
- 命中历史 `success` 且指纹一致 → 直接返回 `status=skipped`，不创建 SparkSession，不动 sink；配置改动会改变指纹，避免误跳过。
- `sink.atomic_write: true` + `mode: overwrite` + 本地路径：写 `<path>.__staging__`，成功后 `shutil.move` 替换正式目录；失败时旧结果完整保留。非本地路径或其它 mode 不做此保证（如实直写）。

## 8. 性能优化点（已实现）

- `JoinTransformer` 支持 `broadcast: true`，显式广播小维表。
- `cast` / `filter` 使用 Spark SQL 表达式，依赖 Catalyst 优化器和谓词下推。
- `cache` 步骤可复用中间结果；结束后统一释放。
- Spark conf 支持通过 `spark.conf` 注入 AQE、倾斜 Join、动态分区覆盖等参数。
- `sink.mode: overwrite_partitions` 临时设置 `spark.sql.sources.partitionOverwriteMode=dynamic` 后恢复。

性能实验方法、结果和“不要盲上加盐”的结论见 [`docs/benchmark.md`](benchmark.md)。

## 9. 安全边界

- 不执行用户提交的任意 Python/Java 代码；只允许已注册 Transformer 和受限参数。
- 但配置中的 SQL 表达式（`filter` / `with_column` / `expression` 质量规则）会交给 Spark 解析，只应接受可信作者编写的配置。
- REST API 默认只监听 `127.0.0.1`；支持 `STF_API_KEY`（`X-API-Key`）和 `STF_ALLOWED_BASE_DIR` 路径限制。
- 公网展示时不要直接暴露 `POST /api/pipelines/run` 的任意配置执行能力；更推荐只展示配置校验、DAG 预览和已预计算的运行结果。
- 本地 Windows 环境：`JAVA_HOME` 指向 JDK 17、`HADOOP_HOME` 指向含 `winutils.exe` / `hadoop.dll` 的目录、`SPARK_LOCAL_IP=127.0.0.1`。

## 10. 已知限制

- 不支持流处理：框架有意聚焦 batch，不实现 Structured Streaming。
- 没有完整的元数据 catalog / SQL parser；配置是可信作者直接维护的 YAML/JSON。
- 幂等写入依赖 Spark 的 `overwrite` / `overwrite_partitions`；Delta/Iceberg MERGE 可作为后续扩展。
- REST API 使用内存字典保存最近 runs；生产可换数据库。