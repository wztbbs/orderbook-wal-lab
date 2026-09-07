# 分析与归因 Agent（analytics/）

`analytics/` 是订单簿事件流的独立分析消费者，与 `accounts/` 平级。它把撮合事件沉淀为分钟级统计和盘口快照，并在此基础上提供一个面向业务人员的自然语言归因查询 Agent。

核心原则：**LLM 只负责提出查询计划和组织文字，代码负责校验、执行和传递数字；最终答案中的数字必须来自代码查询结果。**

- 分析要查什么数据由 LLM 提案（生成一份执行计划 JSON），但计划必须先通过代码的静态校验，
  校验不过就拒答或降级，不会带着错误计划去碰数据库；
- 所有取数由预先登记的**只读 SQL 工具**完成；规划和执行阶段不让 LLM 参与数字计算，
  结论阶段只允许 LLM 引用步骤输出中的原始数字；
- 最终结论里出现的每个数字都要能在某一步查询结果里**原样找到**，找不到就在答案末尾附
  ⚠️ 警告段，而不是悄悄放行。当前校验偏保守，按字符串原样比对，不做复杂的数值等价归一化
  （例如不主动把 `1.0` 与 `1.00` 视为同一数字）。

## 数据流入与投影构建

```text
撮合引擎 ──PublishLog──► Relay ──► EventStore（事实源，落库）
                          ├──► accounts.StreamSink  ──► 账户域（结算）
                          └──► analytics.StreamSink ──► Stream ──► Aggregator
```

注意：EventStore 写入是异步的，`Relay` 投递给 EventStore 表示事件已进入写入队列，
不代表 SQLite 事务已经提交。

- `analytics/sink.go` 把池化的 `*orderlog.OrderBookLog` 逐条翻译成值拷贝的 `analytics.Event`，
  保留 OrderBookLog 的全部字段（含 `TradeID`/`OldPrice`/哈希链字段），投进进程内事件流。
  当前实现使用进程内 channel 承载事件流，在单路 Relay 投递场景下保持 FIFO；
  它不是独立 MQ，也不提供跨进程持久化；
- `Aggregator`（`analytics/store/aggregator.go`）在独立协程消费，采用单写者模型，
  每批一个事务写入 SQLite（`data/analytics.db`）。消费端纪律与撮合/账户侧同构：
  `consumer_offsets` 做幂等去重、seq 缺口检测、哈希链校验，任一失败即失败即停
  （fail-stop，停机拒写）；恢复走 `Reset`：保留 Agent 留痕表，清空分析影子表，
  然后从 EventStore 的 `order_book_events` 全量重放重建（不是从命令 WAL 重建）。

### 影子表（aggregator 的输出）

| 表 | 角色 |
|---|---|
| `market_stats` | 市场级**分钟桶**聚合：成交笔数、base/quote 成交量、taker 主买/主卖额、挂单/撤单/改单/拒绝计数 |
| `market_stats_users` | 市场、分钟、角色、用户维度的活跃事实表；role 取 `taker` / `maker` / `placer`，`INSERT OR IGNORE` 幂等，用于 active_users 等指标去重 |
| `user_stats` | 用户级分钟桶：挂单/撤单/改单/拒绝、主动与被动成交量、自成交计数 |
| `book_snapshots` | 盘口快照：best bid/ask、spread（bps）、mid ±10/±100bps 深度带（每市场每秒至多一行，节流） |
| `consumer_offsets` | 消费位点（幂等、缺口、哈希链三合一） |
| `analysis_run` / `step_run` / `answer_feedback` | Agent 运行审计记录（见下文「留痕」） |

盘口快照由内存态**影子订单簿**（`analytics/store/shadowbook.go`）产出：按
open/match/cancel/amend 事件重建每个市场的挂单状态。它不重新撮合，只按事件结果更新
本地盘口；事件顺序和哈希链仍由 Aggregator 校验。

为避免 SQLite REAL 精度问题，十进制一律以 udecimal 字符串存 TEXT 列，聚合计算在 Go 侧
完成（read-modify-write，依赖单写者模型保证无并发写）。

## 一次 Ask 请求的执行流程

入口 `Agent.Ask`（`analytics/agent/agent.go`），单次提问总预算 60s。整条链路中 LLM 与
代码的边界如下：

```text
        LLM 泳道                          代码泳道
──────────────────────────   ──────────────────────────────────────────
                             用户问题
                                 │
  ① 生成执行计划 JSON  ─────►   Validate 静态校验
  （repair 改图，≤2 次） ◄────   （校验失败则带错误明细回喂）
                                 │
                                 ├─ repair 耗尽 → 固定模板兜底 → 拒答（refused）
                                 ▼
                             按依赖拓扑执行只读 SQL 工具
                             （逐步留痕 step_run）
                                 │
  ② 根据步骤输出撰写结论 ◄────   问题 + 各步骤查询结果
                                 │
                             Grounding 数字接地校验
                                 ▼
                             返回答案（ok / ok_with_ungrounded）
```

详细规则：

```text
第一层：规划（LLM，最多 1 + 2 次）
用户问题
  │
  ▼
Planner.Plan：把工具目录拼进 system prompt，LLM 只输出执行计划 JSON
  │  （步骤间用 {{S<id>.<field>}} 引用上游产出，≤12 个节点）
  ▼
Validate（纯代码）：工具白名单 / 必填参数 / 依赖无环 / 引用有出处
  │  校验不过 → 把错误明细喂回 LLM 改图（repair，最多 2 次）
  ▼
降级链：repair 耗尽 → 尝试固定模板兜底（能解析出市场+时间窗+指标关键词时）
      → 解析不了 → 明确拒答（status='refused'，诚实地说不会）

第二层：执行（纯代码，不调 LLM）
按依赖关系做拓扑排序后执行计划（当前实现使用 Kahn 算法）：
  每步先解析 {{Sx.field}} 引用 → 调用对应只读 SQL 工具 → 每步留痕 step_run

第三层：结论（LLM，1 次）+ 事实校验
prompt 只带问题 + 各步骤输出，明令"只许引用给定结果里的数字，原样照抄"
  │
  ▼
Grounding 校验（纯代码）：结论中的每个数字必须原样出现在某步查询结果里，
对不上则末尾附 ⚠️ 警告段（status='ok_with_ungrounded'）
```

**LLM 调用次数上限是 4 次**（1 次规划 + ≤2 次 repair + 1 次结论），由流程结构保证，不靠自觉。

补充两点边界：

- **降级模板不绕过安全边界**：固定模板由代码硬编码生成（工具与参数结构固定，只填充
  解析出的市场、时间窗、指标），其安全性来自构造而非校验，因此不再走 Validate；
  但它同样只能调用白名单内的只读工具，执行与留痕路径与 LLM 计划完全一致。
- **执行失败的行为**：任一步执行失败，整次 run 标记为 `exec_failed`，不继续执行后续步骤；
  已完成步骤仍保留 `step_run` 留痕，可事后排查。
- **Grounding 的能力边界**：它只保证结论数字来自查询结果，不证明归因叙述本身一定正确；
  深层因果判断仍依赖工具设计和问题约束。

### 执行计划与校验

计划是有向无环图（DAG）：每个节点声明 `{id, tool, params, depends_on}`。一个极简示例：

```json
[
  {"id": "S1", "tool": "confirm_metric_change",
   "params": {"market": "BTC-USDT", "metric": "volume",
              "t1_start": "1757062800", "t1_end": "1757149200",
              "t2_start": "1756976400", "t2_end": "1757062800"},
   "depends_on": []},
  {"id": "S2", "tool": "top_drilldown",
   "params": {"market": "BTC-USDT", "metric": "cancels",
              "t_start": "1757062800", "t_end": "1757149200", "n": "5"},
   "depends_on": ["S1"]}
]
```

`Validate`（`analytics/agent/plan.go`）在访问数据库之前拦下所有结构错误：

- 节点 id 唯一，格式为 `S` 后跟数字，例如 `S1`、`S2`；
- 工具在白名单内、必填参数齐全；
- `depends_on` 存在且无环（Kahn 拓扑判定）；
- `{{Sx.field}}` 引用只能指向本步骤直接或间接依赖的上游节点——不能引用"未来的"步骤，
  也不能引用没有依赖关系的旁路步骤；执行前解析引用时遵守同一约束；
- 节点总数 ≤ 12。

同样的输入永远生成同样的校验结论；校验不过的计划一个 SQL 都不会执行。

### 工具目录（白名单）

`analytics/tools/` 注册了 6 个工具，全部是只读 SQL，输入输出为 `map[string]string`，
数字用 udecimal 精确计算，列名来自硬编码映射（绝不拼接外部输入）：

| 工具 | 干什么 |
|---|---|
| `confirm_metric_change` | 某市场指标（volume/trades/active_users/opens/cancels）在本期窗口与上期窗口之间的变化，输出 delta 与变化率；两个窗口均由参数显式指定 |
| `factor_decompose` | 成交额变化的算术归因分解：活跃用户、人均笔数、单笔均额等因子对变化的贡献（算术分解，非严格因果证明） |
| `top_drilldown` | 窗口内 top N 用户下钻（按撤单数/撤单量/成交量，n ≤ 50） |
| `user_behavior_profile` | 用户画像：撤单率、自成交占比、报单频率 |
| `compare_baseline` | 用户当前窗口 vs 前 N 个等长基线桶，输出 mean/std/z_score（异常检测） |
| `book_quality_series` | 盘口质量时序概要：spread/深度的 first/last/mean 与方向（improving/worsening/flat） |

新增分析能力通常从注册新工具开始；同时需要补充工具描述（供规划 prompt）、参数校验和
golden 用例，才能稳定进入 Agent 可用范围。

### 留痕（trace）

每次提问落一行 `analysis_run`（问题、计划 JSON、结论、终态），每个执行步骤落一行
`step_run`（解析后的实参、输出、成败）。终态枚举：`ok` / `ok_with_ungrounded` /
`refused` / `exec_failed` / `llm_failed`。

注意：`analysis_run` / `step_run` / `answer_feedback` 是**运行审计记录**，不属于可重建
投影——`Reset` 只重建分析影子表，默认保留这些留痕表，运维清理时不要误删。

## 评测与质量回路（analytics/evals/）

两条互补的评测线：

- **Golden 集（发版门禁，离线确定）**：Golden 集使用脚本化 `MockClient`，驱动完整 Ask
  链路。每个用例断言终态、工具调用白/黑名单、`step_run` 行数和关键数字接地情况
  （数字既在答案里、又能在步骤输出里找到），以及 ⚠️ 警告段与终态一致。它用于离线发版
  门禁，不依赖外部 LLM。种子数据精心设计成所有数字可精确算出。当前 5 个用例：场景归因、
  用户撤单异常（z=3）、盘口质量、幻觉数字防御（混入无出处数字必须被标记）、越界问题拒答。
- **运行时反馈闭环**：`feedback.go` 把用户 ±1 评分 + 归因标签写进 `answer_feedback`
  （必须挂在真实 run 上，便于回放现场）。标签直接对应"修哪一层"：
  `intent_wrong`→prompt、`capability_missing`→tools、`plan_wrong`→校验/模板、
  `data_wrong`→store、`conclusion_overreach`→grounding。修好的 bad case 毕业进
  golden 集防复发。

另有 `TestGoldenLive` 真实 LLM 冒烟测试，默认跳过，设 `ANALYTICS_EVAL_LIVE=1` 启用。

## LLM 客户端配置

抽象是最小接口 `ChatClient{Chat(ctx, system, user)}`（`analytics/agent/llm.go`），天然可 mock。
生产实现走 OpenAI 兼容的 `/v1/chat/completions`（temperature=0，HTTP 超时 55s），
环境变量配置：

```bash
export ANALYTICS_LLM_BASE_URL=https://...    # 默认 api.openai.com
export ANALYTICS_LLM_API_KEY=sk-xxx          # 未配置时 Ask 返回明确错误
export ANALYTICS_LLM_MODEL=...               # 默认 gpt-4o-mini
```

测试与 golden 集默认使用脚本化 `MockClient`，整个 Agent 链路可离线确定性运行。

## 设计取舍：为什么不是 ReAct / 自由规划

这里的 plan 本身就是 DAG，但**图的执行规则由代码把持**：LLM 只能在白名单工具内提案，
数字传递、校验、执行、事实核验全在代码侧。原因是这个场景面向"数字必须准确、链路可查"
的归因分析——最危险的不是"暂时答不了"，而是给出一份看起来合理但数字错误的结论。
因此宁可保留明确的 `refused` 出口，也不让 LLM 在运行中决定下一步查什么。

三种编排方式的边界对比：

| 方案 | 优势 | 代价 | 适用 |
|---|---|---|---|
| 固定模板 | 最稳定，可提前完全校验 | 覆盖面窄，模板外一律拒答 | 高频、标准化问题 |
| ReAct / 自由规划 | 灵活，能答长尾问题 | LLM 参与中间决策与数字转述，不可控、成本高 | 专业用户、探索性分析 |
| 本方案（LLM 生成 plan + 代码校验执行） | 介于两者之间：能组合白名单工具，数字与执行仍由代码控制 | 依赖校验器与 grounding 兜底；能力上限受工具目录约束 | 数字归因、链路可查的场景 |

更系统的取舍讨论（固定模板 vs 动态 DAG、什么情况下该引入运行时可改图、引入时如何兜底）
可参考同思路项目文档：dynamic-dag-design.md 与 eval.md（merchant_business_analysis_agent
仓库 docs/ 目录），本实现与其中"LLM 提案、代码审批"的兜底方案一致。

## 已知简化点

- Agent 暂无 HTTP/CLI 入口，目前只在测试中被构造（`agent.NewAgent(db, catalog, llm)`）；
  `main.go` 只接了 Aggregator 的数据沉淀链路；
- 结论校验只做数字可接地，深层因果断言（数对但话说错）未覆盖；
- 执行按拓扑层内串行，未做层内并发；
- 降级模板只有一套固定三步（确认环比 → 因子分解 → top 下钻）。
