# 订单与退款数据湖 · Order & Refund Lakehouse

一个可以在本机完整复跑的小型数据湖：把订单付款、退款和酒店预订事件，从不可变的原始文件一路加工成可对账的日报。重点不在数据量，而在数据湖里最容易出错的几件事：**重复投递、迟到数据、跨时区业务日、坏数据隔离、发布失败和回滚**。

所有数据都是合成的。只依赖 Python、DuckDB 和 tzdata，不需要 Kafka、Spark 或云存储。

![处理流程](docs/flow.svg)

## 快速开始

需要 Python 3.10 或更新版本。

```bash
python -m venv .venv
# Windows: .venv\Scripts\activate    macOS/Linux: source .venv/bin/activate
pip install -r requirements.txt

python -X utf8 -m lake_project.cli demo --root runs/lake-demo       # 用固定样本跑完整流程
python -X utf8 -m lake_project.cli inspect --root runs/lake-demo --date 2026-01-08   # 另开连接读回文件、执行计划和日报
python -X utf8 -m lake_project.cli verify                           # 跑完整验收矩阵
python -m unittest -v                                               # 单元测试（内部调用验收矩阵）
```

运行产物都写到当前目录的 `runs/`（已被 `.gitignore` 排除），可用环境变量 `LAKE_RUNS_DIR` 改位置。

## 固定样本与预期结果

样本只有 6 行事件，但故意放进了几个陷阱：1 月 7 日付款 9,900 分**重复投递了一次**；1 月 8 日付款 5,000 分；退款 9,900 分**在 1 月 8 日发生、1 月 9 日才到达**。付款和退款属于同一个订单，但事件 ID 不同。

预期值独立写在 [`lake_project/acceptance.py`](lake_project/acceptance.py)，不是从程序输出反推的：

| 验收项 | 预期 |
| --- | --- |
| 1 月 7 日销售净额 | 9,900 分 |
| 1 月 8 日销售净额 | -4,900 分（退款按发生日冲减） |
| 合计 | 5,000 分 |
| 不去重，或错误地按 `order_id` 去重 | 14,900 分，验收必须判失败 |
| 酒店 7 / 8 / 9 日间夜 | 1 / 2 / 1（退房日不计） |
| 查 1 月 8 日销售 | `Scanning Files: 1/2`，分区裁剪后只读 1 个文件 |

## 分层

```text
合成业务事件（销售 / 酒店）
  → raw/batches/*.jsonl            不可变原始文件，按内容哈希命名，带 manifest 和 confirmed 标记
  → 校验 / 隔离 / 按 event_id 去重   接受 + 重复 + 拒收 = 输入，行数守恒
  → silver/sales/business_date=…/*.parquet   业务日按 Asia/Shanghai 派生
  → silver/hotel/stay_date=…/*.parquet       每晚一行
  → published/staging/<version>/ → 质量门禁 → 切换 published/CURRENT
  → 另开 DuckDB 连接读日报并对账
```

![教学架构示意](docs/architecture.svg)

## 几个设计决定

| 问题 | 做法 | 为什么 |
| --- | --- | --- |
| 同一事件被投递两次 | 按 `event_id` 去重，比较时排除 `arrived_at` 等传输字段 | 按 `order_id` 去重会把同一订单的退款吞掉，净额变成 14,900 |
| 同一个 ID 内容不同 | 判为冲突，隔离且不覆盖已接受的值，不发布新版本 | 静默覆盖会让历史报表悄悄改变 |
| 退款晚一天到达 | 增量按 `arrived_at` 水位采集，金额记在 `event_time` 的业务日 | 不丢迟到数据，也不把退款算错日期 |
| UTC 时间跨日 | 业务日按 `Asia/Shanghai` 派生，原始写法保留 | 16:30 UTC 是上海的第二天 |
| 写原始文件后进程崩溃 | 先写文件、再写确认标记；重投同一批时补确认，内容哈希相同不重复写 | 至少一次投递 + 下游幂等，而不是假装能恰好一次 |
| 发布到一半失败 | 先写 staging，质量门禁通过后才原子切换 `CURRENT`，保留 `PREVIOUS` | 读者永远看不到半成品，出错可以一键回滚 |
| 迟到数据跨日 | `backfill` 只重算受影响的分区，验收比对其他分区哈希不变 | 回填不该牵连无关日期 |
| 报表数字从哪来 | 事实表每行带 `raw_file`、`raw_line`、`run_id` | 日报上任何一个数都能追回原始文件第几行 |

## 验收矩阵

`python -X utf8 -m lake_project.cli verify` 共 19 项。本机结果（Python 3.10，DuckDB 1.5.6）：**17 项通过、1 项跳过、1 项未实测、0 项失败**。完整输出见 [docs/evidence/lake-matrix.txt](docs/evidence/lake-matrix.txt)。

- 通过的 17 项覆盖：基线净额与分区裁剪、两种错误去重必须失败、同批重跑、晚到重投、等价时区、同 ID 金额冲突、合法但非对象的 JSON、坏 JSON、空批、全坏批、冲突时旧版仍可读、写文件后崩溃、迟到回填、UTC 业务日、新增可空字段、发布失败回滚、行级血缘。
- **跳过**：真实 PostgreSQL outbox。没设置 `LAKE_PG_DSN` 时跳过，不计失败。
- **未实测**：Kafka/Debezium、Spark、S3/Iceberg。这些只写了复现步骤，本机没搭环境，不能算通过。

## 命令一览

| 命令 | 作用 |
| --- | --- |
| `demo --root DIR` | 用固定样本跑完整流程并发布 |
| `inspect --root DIR --date D` | 另开连接读回分区文件、执行计划和日报 |
| `verify` | 跑验收矩阵，结果写到 `runs/lake-verify.json` |
| `worker --root DIR --crash-after-raw` | 模拟写完原始文件、确认前退出（退出码 73） |
| `backfill --root DIR --date D` | 只重算指定业务日并发布 |
| `rollback --root DIR` | 把 `CURRENT` 切回上一个有效版本 |

数据字典、目录结构和每种故障的恢复步骤见 [docs/RUNBOOK.md](docs/RUNBOOK.md)。

## 代码结构

```text
lake_project/
  core.py         采集、校验去重、分区写入、发布、回滚、回填
  fixtures.py     固定合成样本和各类坏批次
  acceptance.py   独立写死的预期值
  verify.py       19 项验收矩阵
  cli.py          命令行入口
  exercises.py    练习接口：用子进程运行学习者的代码（带超时，不是安全沙箱）
  student.py      练习里给学习者用的辅助函数
tests/            unittest 入口
docs/             架构图、数据字典与恢复手册、验收输出
```

## 交互练习

这个数据湖最早是[数据库学习实验室](https://github.com/simonshi-stu/database-learning-lab)里一条进阶路线的草稿，那条路线没有并入实验室主线，目前没有配套的交互练习。`exercises.py`（用子进程运行一段学习者代码并带超时）和 `student.py`（读原始批次、暂存并发布的辅助函数）保留在这里，可以直接 import 使用。

## License

[MIT](LICENSE)
