# 分批假设调查 Agent（开发版）

这个版本从 PostgreSQL 的 `transactions` 表读取已存储的交易。Kafka 和 Flink 可以停止，PostgreSQL 必须运行并包含数据。它使用 LangGraph 编排调查，当前不是完整的自动化案件系统。

## 运行前准备

1. 使用项目的 Python 环境，安装 `pyproject.toml` 中的依赖。
2. 真实模型运行时在项目根目录的 `.env` 中配置 `DS_key`；文件已经被 Git 忽略。不要把密钥写入代码或命令行。离线管线检查可以加 `--scripted`，它不会调用模型服务。
3. 设置 PostgreSQL 标准环境变量 `PGHOST`、`PGPORT`、`PGDATABASE`、`PGUSER`、`PGPASSWORD`。请使用包含需要调查的交易的数据库。
4. 使用实际存在的 dataset、bank、account 和时间范围。IBM 数据源的事件时间没有时区，因此传入不含时区的时间；范围是左闭右开 `[start, end)`。

仅用于开发验收时，可以显式设置 `AML_AGENT_SCRIPTED=1`，让 API 和 dispatcher 使用离线脚本决策；报告和前端会标明没有调用 AI 模型。默认不会启用，也不会在模型请求失败时自动切换。

```bash
.venv/bin/python -m graph_investigation_agent_for_aml.agent.cli \
  --dataset graph-investigation --bank 01 --account A \
  --start 2022-09-01T09:00:00 --end 2022-09-01T10:00:00 \
  --question 'Investigate concentrated incoming transfers and rapid onward payments.' \
  --output report.json
```

默认报告写入 `output_report/investigation.json`。可以用 `--output` 指定路径，也可以用 `--format markdown` 生成可读版本。报告仍会在失败或预算耗尽时输出：退出码 `0` 表示 Agent 正常结束，`1` 表示模型、工具或证据校验失败，`2` 表示预算耗尽而未正常结束。Markdown 最多列出 20 条交易，完整证据请使用 JSON 输出。输出包含原始交易证据，请按数据敏感程度保管。真实模型默认使用 DeepSeek 的 `deepseek-flash`，每次运行最多请求 20 次。达到上限会标记 `model_budget_exhausted`。模型请求失败时报告保留已有证据。

## 固定流程对照

在上述命令后加 `--compare-baseline`，会在同一数据库快照和相同工具、时间预算下，额外运行账户概况 → 交易 → 扩图 → fan-in → 快速转出的固定流程。报告的 `comparison` 包含两边的假设状态、交易 ID、工具调用次数、用时及证据校验错误。模型的 token 用量仅汇总供应商实际返回的 usage，无法从调用次数推算账单。

## LangGraph 如何运行

调查先读取账户概况和交易明细，并在该只读事务上导出 PostgreSQL 快照。模型结合告警 signal 或用户问题和基础证据，提出一批不同的假设；signal 是初步线索，不是犯罪结论。

每批最多 3 个假设，默认最多同时调查 2 个。LangGraph `Send()` 为每个假设启动独立的 `plan → tool → plan` 流程：它只接收案件信息、基础证据和自己的假设与工具结果，不读取同批其他假设的中间判断。每个流程使用独立数据库连接并导入同一快照。工具输出和假设引用在每个流程内校验后，再合并到报告；证据保留批次和假设编号。

一批结束后，规划节点查看已完成的假设、可用工具证据及其限制，决定是否提出下一批。此前的假设状态是模型解释，不是验证过的事实；没有不同的新假设时可提前结束。报告记录每个假设的状态、调查问题、工具结果、证据引用和停止原因。

默认最多 3 批、每批 3 个假设、每个假设 3 次工具调用，整个案件最多 15 次工具、20 次模型请求和 120 秒。工具预算包括开始时的两次基础查询。CLI 可通过 `--max-batches`、`--max-hypotheses`、`--max-hypothesis-tools`、`--max-concurrency`、`--max-tools`、`--max-model-calls` 和 `--timeout` 调整。达到预算会保留部分报告，未完成不表示没有风险。

API 和 dispatcher 使用对应的环境变量 `AML_AGENT_MAX_BATCHES`、`AML_AGENT_MAX_HYPOTHESES`、`AML_AGENT_MAX_HYPOTHESIS_TOOLS`、`AML_AGENT_MAX_CONCURRENCY`、`AML_AGENT_MAX_TOOLS`、`AML_AGENT_MAX_MODEL_CALLS` 和 `AML_AGENT_TIMEOUT`。默认值与 CLI 一致。

模型状态和简短证据解释由模型给出，程序检查引用是否有效，并校验图分析结果中的交易字段和部分时间、金额比较；无有效引用或状态被校验降级时，不保留该解释。这不等于证明模型解释正确，调查结果仍需分析员判断。

## 当前限制

- 这是首版 CLI。FastAPI 支持告警调查和按需调查，保存案件及报告，并允许分析师保存处置决定和备注。
- 输出包含由工具结果生成的摘要、结构化证据和调查建议；Markdown 报告采用固定模板，不包含模型生成的自由叙述。交易字段校验针对同一次扩图结果，不能代替独立来源核验。结果依赖模型实际选择的工具；未执行的工具不代表无异常。
- 可以添加 `--as-of 2026-10-30T12:00:00+00:00`，只读取该时刻或之前已经写入 PostgreSQL 的交易（按照 `stored_at`）。这不重建真实世界的历史可得性：历史 CSV 在今天重放时，入库时间是今天，而不是原交易发生的日期。没有来源系统的历史可得时间时，不能据此声称回测没有未来信息泄漏。固定流程对照已提供；曾对四个人工标注的合成账户案例进行小规模真实模型对照（原始夹具已移除），但不能据此推断实际场景中的模型效果。详见 [评估记录](EVALUATION.md)。
- 时间预算在节点之间检查；模型请求和数据库语句的超时不超过各自上限或当时剩余预算。Python 计算、连接建立和系统调度仍可能使总耗时超过预算，因此不是严格的整体墙钟时间上限。
- 模型会收到本次案件参数和工具结果。只应发送你有权交给所选模型服务商处理的数据。报告记录截断和工具失败；查询源数据完整性仍需另行确认。
