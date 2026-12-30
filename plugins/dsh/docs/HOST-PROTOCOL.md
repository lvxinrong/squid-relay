# DSH 插件 host RPC 协议 v1

[插件 README](../README.md) · [Go Adapter](../../../internal/adapter/dsh/README.md)

本协议只用于**同一个本机用户**的 DSH 插件（服务端）与 Relay Go Adapter（客户端）之间的私有 Unix domain socket。它不是 Relay 的 PluginGateway，也不是公共 IPC；不承载 Manager/Workspace/角色/凭据，不提供审批、继续执行、读取附件等旁路操作。

## 传输与限制

- 路径：插件配置 `hostSocket`（默认 `~/.squid-relay/run/dsh-host.sock`）。父目录 0700，socket 0600，lease 文件 `<hostSocket>.lease.json` 0600。
- 分帧：4 字节大端无符号长度（UTF-8 JSON 正文的字节数）+ UTF-8 JSON 对象。单帧上限 `maxFrameBytes`，默认 1048576（1 MiB），可配置 1…67108864。
- 请求/响应：每个连接按序处理；客户端通常每次 RPC 新建一条连接、读写一帧后关闭；服务端也支持同一连接顺序多帧。
- 拒绝：零长度帧、超限、截断、非法 JSON、非对象正文、外层/参数未知字段、未知方法、空 id、不匹配 id、同时含 result/error 的响应。畸形帧直接关闭连接；可识别 id 的无效请求返回 `INVALID_REQUEST`。
- 错误响应：`{"id":"...","error":{"code":"INVALID_REQUEST|FORBIDDEN|CONFLICT|WORKER_BUSY|UNAVAILABLE|OUTCOME_UNKNOWN|INTERNAL","message":"..."}}`。`message` 只作固定占位，不含正文/路径/异常原文。

## 帧形状

请求：

~~~json
{"id":"adapter-verify","method":"verify","params":{"binding_id":"B1","session":{"terminal_type":"dsh","host_id":"H1","project":"/fixture/worker","session_id":"A"}}}
~~~

成功响应：

~~~json
{"id":"adapter-verify","result":{}}
~~~

错误响应：

~~~json
{"id":"adapter-dispatch","error":{"code":"WORKER_BUSY","message":"worker busy"}}
~~~

所有 `session` 必须恰好包含 `terminal_type`、`host_id`、`project`、`session_id` 四个非空字符串，`terminal_type` 必须为 `dsh`，`project` 必须为规范绝对路径。插件每次从宿主上下文/绑定状态核对，不信任调用方自报。

## 方法

### `hello`

请求参数：`{}`

结果：

~~~json
{"protocol":1,"host_id":"dsh-...","instance_id":"uuid","pid":123,"version":"0.1.0","started_at":1700000000000}
~~~

### `verify`

请求参数：`{"binding_id":"B1","session":{...}}`

行为：区分两种核实：①已绑定授权：`binding_id` 与本地保存的绑定引用、四项会话身份、`host_id` 完全一致；②**当前显式绑定动作进行中**的候选身份核验：Core 在提交绑定前用候选 `binding_id` 与本次 `bind` 的会话身份调用 Verify，插件仅在该会话存在正在执行且未结束的显式 `/relay bind` 动作、且四项身份完全匹配当前宿主/会话时放行；该在途授权仅在内存中，不落盘，命令结束/失败立即清除，且不授权任何其他 RPC。无对应绑定动作的陌生候选 `binding_id` 一律 `FORBIDDEN`。无论哪种路径，都继续核对真实宿主会话：若会话已加载，核对实时转换后的规范工程路径与原始会话；若未加载，通过 `sessionQuery.observeSession` 只读核对持久会话 header 的工程路径与普通会话属性。身份不符/错宿主/错项目/错会话返回 `FORBIDDEN`；数据库/查询不可用返回 `UNAVAILABLE`。

成功结果：`{}`

### `inspect`

请求参数同 `verify`。

结果：

~~~json
{"state":"idle|busy|approval|missing|unknown|offline"}
~~~

- `idle`：目标原生 Agent 已加载、`status==="idle"`、inbox 两个队列均空、无待交互输入/暂停。
- `busy`：已加载但 `status==="running"` 或 inbox 有待处理项（含未唤醒的注入上下文）。
- `approval`：已加载且存在待交互输入（`pendingInput` 含 approval/question/other）或 `agent/paused` 等待。
- `missing`：目标会话当前未加载为活 Agent（包括已持久化但未打开/已关闭），绝不视为空闲。
- `unknown`：无法判定的其他情况（当前实现中主要作为契约保留值）。
- `offline`：本 RPC 不从插件返回；Go Adapter 根据显式 lease 证据映射。

### `dispatch`

请求参数：

~~~json
{"binding_id":"B1","session":{...},"dispatch_id":"D1","mode":"dispatch"}
~~~

行为：核对绑定与会话身份；对同一 `(binding_id, dispatch_id)` 幂等：
- 已有记录且模式/会话/previous 一致：返回原结果与原 `prompt_id`，不重复入队。
- 模式或 previous 不一致：`CONFLICT`。
- 未发送失败记录（`not_sent`）：可在目标空闲时用同一 `prompt_id` 重试一次发送。

首次发送：在 `agent.runMaintenance` 原子空闲所有权内同步检查 Agent/会话仍匹配、状态非 running、无暂停、inbox 为空；持久化占用记录后调用 `agent.followup(signalMessage)`。忙、维护中、未加载一律 `WORKER_BUSY`，无入队、无唤醒。信号消息只包含唯一 text 与 source：

~~~json
{"id":"<native MessageId = prompt_id>","role":"user","content":[{"type":"text","text":"[squid-relay] mode=dispatch dispatch_id=D1"}],"source":{"kind":"squid-relay","mode":"dispatch","dispatch_id":"D1"}}
~~~

成功结果：

~~~json
{"dispatch_id":"D1","disposition":"received","prompt_id":"<MessageId>"}
~~~

可能的宿主返回：`disposition` 为 `received`（带 `prompt_id`）、`rejected` 或 `unknown`（不带 `prompt_id`）。

### `resume`

请求参数：

~~~json
{"binding_id":"B1","session":{...},"dispatch_id":"D2","previous_dispatch_id":"D1"}
~~~

行为：同 `dispatch` 的原子空闲门与幂等/冲突检查；信号 `source.mode="resume"`，`source.dispatch_id="D2"`，content 只含 mode 与 dispatch_id。`previous_dispatch_id` 只保存在插件状态/Core，不进入宿主信号；必须非空且不等于 `dispatch_id`。结果形状同 `dispatch` 的 `Offered`。

### `evidence`

请求参数：

~~~json
{"binding_id":"B1","session":{...},"dispatch_id":"D1"}
~~~

纯读取核对，不发送信号、不调用 `accept`、不打开/恢复 Agent、不启动模型。优先读取活会话 `ownEvents()`；否则用 `sessionQuery.observeSession` 只读持久会话日志（冷读时 DSH 可能在内存补齐 crash-orphan 的 `turn/end interrupted`，不落盘）。

结果字段（除 `dispatch_id`/`observation` 外可省略）：

~~~json
{
  "dispatch_id":"D1",
  "observation":"not_sent|received|running|completed|stopped|offline|unknown",
  "mode":"dispatch|resume",
  "prompt_id":"<MessageId>",
  "awaiting_approval":true,
  "approval_episode":"approval:<sessionId>:<session seq>",
  "collection_blocked":true,
  "reason":"mixed_input|missing_answer|history_missing|history_incomplete|history_invalid|ambiguous_prompt|duplicate_prompt|turn_blocked|attachments...",
  "terminal":{
    "turn_id":"3",
    "prompt_id":"<MessageId>",
    "mode":"dispatch|resume",
    "outcome":"REPLIED|ERROR|INTERRUPTED",
    "answer":"仅 REPLIED 使用，原样保留空白与换行",
    "evidence":"仅 ERROR/INTERRUPTED 使用的脱敏固定码"
  }
}
~~~

语义摘要：

- 仅当唯一 `prompt_id` 精确匹配到原生 `user/message`（同 source mode/dispatch_id），且所在回合已 `turn/end` 时才给出 `terminal`。
- `turn/end.reason.kind` 映射：`completed`→`REPLIED`（必须存在非空最终 text）；`error`→`ERROR`（evidence 仅含 sanitized code）；`max-tokens`→`ERROR` evidence `turn_end:max-tokens`；`aborted`/`interrupted`→`INTERRUPTED`（evidence 只含固定 kind，不带上游 hook reason 文本）；`blocked`/`forked` 不给回执。
- 最终答案：目标回合最后一条持久 `assistant/message` 的 text block 直接拼接（不 trim），忽略流式 `agent/assistant-stream`、其他会话/回合、中间工具文本。
- 目标回合出现其他人类用户输入（`user/message` source kind `user`/`retry` 或另一 `squid-relay` 消息）→ `collection_blocked: true, reason: "mixed_input"`，不给 `terminal`。
- 记录存在但完整日志里找不到唯一 prompt → `observation: "unknown"`, `collection_blocked: true`；`status: not_sent` 且无日志痕迹 → `not_sent`。
- `completed`/`stopped` 必带 `mode`；`awaiting_approval` 只在 `pendingInput` 明确含 `approval` 时为 true；`approval_episode` 用会话 seq 保持等待期间/插件重启后稳定，以便 Adapter 去重。

## Lease 文件与显式离线

~~~json
{"schema":1,"protocol":1,"host_id":"dsh-...","instance_id":"uuid","pid":123,"status":"running","started_at":1700000000000,"version":"0.1.0"}
~~~

正常关闭时写 `status:"stopped"` 与 `stopped_at` 并删除 socket；`state.json` 保留。Go Adapter 只在以下正面证据下判定**显式离线**：lease 合法且 `status==="stopped"`，或 lease `status==="running"` 且记录的 PID 已不存在（Unix `kill(pid,0)` 返回 ESRCH；EPERM 视为存活）。socket 缺失但 PID 存活、socket 无 lease、lease 损坏或 IPC 错误均不足以证明离线，按 `UNAVAILABLE` 处理。显式离线用于 Verify 返回 `ErrHostOffline`、Inspect 返回 `state:"offline"`、Recover 返回 `observation:"offline"` 与 Adapter `host_offline` 报告；同段离线的报告请求号包含 lease 的 `instance_id`，新实例/新段自动得到新请求号。

## 安全与日志

- 协议连接仅当前用户可访问（目录 0700、socket 0600）；不监听 TCP。
- 插件不把 `evidence` 中的 `answer` / `evidence` / 正文写入日志或状态文件；仅原样经私有协议交给 Go Adapter 组装 `Receipt` 并调用 Collector。
- 插件日志固定带 `component=squid-relay-dsh` 与版本，只输出操作、结果、错误码、关联 ID、尝试次数与耗时（毫秒）。
