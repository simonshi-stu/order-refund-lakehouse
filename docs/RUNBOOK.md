# 数据字典与恢复手册

## 1. 数据字典

### 1.0 事件身份、坏行与时间比较规则

- **原始输入不修改**：每个原始 JSONL 文件按内容寻址并校验 SHA-256；拒收记录同时保存 `raw_file`、一基 `raw_line`、`raw_text`，可解析时另存 `raw_row`。
- **比较字段**：同 `event_id` 比较原始事件对象中除 `arrived_at`、`raw_file`、`raw_line`、`run_id`、`payload_sha256` 外的所有字段，包括 `amount_cents`、`kind`、`order_id` 和完整 `payload`。
- **时间归一化**：只把用于比较的 `event_time` 解析为带时区时间，再转成 UTC ISO-8601；例如 `2026-01-07T10:00:00+08:00` 与 `2026-01-07T02:00:00Z` 相同。`arrived_at` 不参与内容哈希，只用于选择最早有效投递；它和 `event_time` 都必须带时区。
- **判定**：同 ID 同归一化内容为 `duplicate`；仅到达时间变化也判重复；同 ID 金额或其他业务字段变化为冲突并拒绝，不覆盖已接受值；冲突会阻止发布。
- **坏输入**：JSON 解析失败记录 `JSON 解析失败：…`；合法但非对象的 `null`、数组、字符串、数字、布尔值记录 `记录不是 JSON 对象`。两种都只拒绝当前行，不中断整批，也不进入事实层。
- **业务日**：事实层仍保留原始 `event_time` 写法，业务日由同一时刻按 `Asia/Shanghai` 派生，不因去重归一化改变报表分区。

`lake_project.verify` 分别针对晚到重投、等价时区、金额冲突、合法非对象 JSON、坏 JSON 增加独立断言，并核对净额和原始文本。

### 1.1 原始事件 `raw_events`

| 字段 | 类型 | 约束与含义 |
| --- | --- | --- |
| `event_id` | string | 事件身份；同 ID 同内容为重复，同 ID 异内容为冲突 |
| `order_id` | string | 销售订单号；不是事件主键 |
| `booking_id` | string | 酒店预订号 |
| `kind` | string | `payment` / `refund` / `hotel_booking` |
| `amount_cents` | integer | 整数分；不使用浮点金额 |
| `event_time` | timestamptz | 事件发生时间，决定业务日 |
| `arrived_at` | timestamptz | 到达时间，决定增量水位和最早有效投递 |
| `source` | string | 来源域，销售和酒店分开 |
| `schema_version` | integer | 原始 schema 版本 |
| `payload` | object | 酒店 `room_id/check_in/check_out` 等扩展字段 |

坏行进入隔离证据，不进入事实层。分类互斥：`accepted + duplicate + rejected/conflict = total`。

### 1.2 销售事实 `sales_facts`

| 字段 | 含义 |
| --- | --- |
| `business_date` | `event_time` 按 `Asia/Shanghai` 映射的日期；Hive 分区列 |
| `event_id` | 唯一销售事件身份 |
| `order_id` / `kind` | 订单与付款/退款类型 |
| `amount_cents` | 原始非负整数分 |
| `signed_cents` | 付款为正、退款为负 |
| `event_time` / `arrived_at` | 发生与到达时间 |
| `source` / `schema_version` | 来源与版本 |
| `attributes` | 原始扩展字段 JSON；新增可空字段可保留 |
| `raw_file` / `raw_line` | 原始文件与一基行号 |
| `run_id` | 写入该原始行的采集运行 ID |
| `payload_sha256` | 去除传输字段后的内容哈希 |

### 1.3 酒店房晚事实 `hotel_nights`

| 字段 | 含义 |
| --- | --- |
| `stay_date` | 入住夜日期；Hive 分区列 |
| `booking_id` / `room_id` | 预订与房间 |
| `event_id` | 来源预订事件 |
| `room_nights` | 每晚一行、每行 1 间夜 |
| `check_in` / `check_out` | 右端为 `check_out - 1 day`，退房当天不计 |
| `raw_file` / `raw_line` / `run_id` | 行级血缘 |

### 1.4 发布目录

| 路径 | 含义 |
| --- | --- |
| `raw/batches/*.jsonl` | 不可变原始文件，文件名带内容哈希前缀 |
| `raw/batches/*.manifest.json` | 行数、SHA-256、来源、run_id 等清单 |
| `raw/batches/*.confirmed` | 原始文件持久化后的确认标记 |
| `quality/latest.json` | 行数守恒、唯一性、冲突等质量结果；`rejected_rows` 保存隔离原因与原始行 |
| `published/staging/<version>/` | 未切换的候选报表 |
| `published/CURRENT` | 当前有效版本指针 |
| `published/PREVIOUS` | 上一有效版本指针 |

## 2. 恢复手册

### 同批重跑

```bash
python -X utf8 -m lake_project.cli demo --root runs/lake-demo
```

内容哈希相同不会覆盖原始文件；下游按 `event_id` 去重，日报保持 5,000 分。

### 写原始文件后、确认前退出

```bash
python -X utf8 -m lake_project.cli worker --root runs/lake-crash --crash-after-raw
```

该命令故意以退出码 `73` 结束。再次投递同一批次，程序补确认并重放；不得手工修改 `.confirmed` 来掩盖崩溃。

### 同 ID 不同内容

先停止自动发布，检查 `quality/latest.json` 的 `rejected_rows`。冲突未解决时不得切 CURRENT；修复源数据或明确选择有效版本后，再重新构建和发布。

### 发布失败 / 错误版本回退

```bash
python -X utf8 -m lake_project.cli rollback --root runs/lake-demo
```

回退只切指针，不删除新旧版本目录。读者用独立连接读取 CURRENT，因此不会看到 staging 半成品。

### 迟到跨日回填

```bash
python -X utf8 -m lake_project.cli backfill --root runs/lake-demo --date 2026-01-06
```

只重建指定业务日分区；验收比较未受影响分区 SHA-256。退款仍记在 `event_time` 的业务日，不记在 `arrived_at` 的日期。

### 空批 / 全坏批

空批允许重跑，销售和酒店结果保持 0，不伪造金额。全坏批必须全部隔离且不发布新版本；若此前已有有效版，CURRENT 保持不变。

## 3. 依赖与实测边界

| 组件 | 本机版本/状态 | 用途 |
| --- | --- | --- |
| Python | 3.10+ | 采集、校验与验收 |
| DuckDB | 1.5.6 | SQL、Parquet、执行计划与独立读回 |
| tzdata | 2026.6 | Windows `Asia/Shanghai` 时区 |
| PostgreSQL / psycopg | 未配置 `LAKE_PG_DSN`，**跳过** | 真实 outbox 验收（隔离 schema） |
| Kafka / Debezium | **未实测** | L2 CDC 投递 |
| Spark | **未实测** | L2 分布式转换 |
| S3 / Iceberg | **未实测** | L2 对象存储与表格式 |

没有 PostgreSQL 时，除 outbox 一项外的验收都能在纯 DuckDB 下完成；outbox 检查会显示「跳过」，不计失败。真实 outbox 的交互练习在[数据库学习实验室](https://github.com/simonshi-stu/database-learning-lab)的数据湖课程里。

L2 按以下顺序在真实隔离环境复现，不阻塞 L0：

1. Kafka/Debezium：启动隔离 Kafka Connect，创建 source connector，从 outbox/WAL 产生事件；用消费者组重放并确认 `event_id` 幂等。
2. Spark：用 `spark-submit` 读取原始 JSONL，按相同校验/去重/业务日规则写 Parquet，再对 5,000 分基线对账。
3. S3/Iceberg：配置隔离 bucket、catalog 和 warehouse，建 Iceberg 表并执行 snapshot/rollback；核对分区文件和行级血缘。

以上三步没有在本机搭建，不能标为通过。
