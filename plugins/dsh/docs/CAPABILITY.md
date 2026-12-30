# DSH 0.4.1-alpha.1 宿主能力核实

[插件 README](../README.md) · [协议](HOST-PROTOCOL.md) · [交付报告](../REPORT.md)

核实对象：本机运行中的 DeepSeek Harness Desktop，`cordis_inspect` Runtime.getVersion 返回 **0.4.1-alpha.1**（安装位于 `/Applications/DeepSeek Harness.app/Contents/Resources/app.asar/dsh/node_modules/@deepseek-ai/`）。以下源码位置均只读核对，未修改宿主。

## 逐项能力表

| 要证明什么 | 本机 DSH 机制与源码依据 | 最小验证 / 反例 | 结论 |
| --- | --- | --- | --- |
| 取得稳定实例、规范工程路径和原生会话 ID | `ctx.agents.get(id)`/`ctx.sessions.get(id)`（`dsh-agent` / `dsh-session-store`）；`Session.header.id`、`SessionHeader.cwd` 规范绝对路径（`dsh-session/src/types.ts:98-148`）；`workingDirectory.get(session)`（`dsh-working-directory`）；profile 路径推导 `host_id` | 同工程 A/B 使用不同 `session_id`；焦点在 B 时按 A 的 live Agent 定向；重启/卸载重装后 `host_id` 不变 | **离线通过（模拟宿主）**；真实桌面通过 source 接口核对，待统一冒烟 |
| 区分同工程两个原生会话 | `Agent.id === SessionId`（`dsh-agent/src/types.ts:16-19, runtime-types.ts:225-240`）；插件只按精确 live Agent 对象操作 | W01 绑定 A 后向 A 投递，B 普通聊天/伪造信号不取材、不启动；焦点与 cwd 不参与寻址 | **离线通过** |
| 送到已打开、用户可见的 A | `Agent.followup(UserMessage)` → durable inbox `agent/inbox/spliced` → driver 在 A 中原生回合执行；不创建/恢复 Agent（`dsh-agent-loop/src/agent.ts:168-187, 237-259`） | 焦点在 B 投递 A；W06 关闭 A（未加载）后 Dispatch 返回 WORKER_BUSY，不新建 Agent、不启动模型 | **离线通过**；真实桌面可见性待统一冒烟 |
| 区分空闲、忙、未加载、审批、离线、未知 | live `Agent.status`、`Agent.inbox`（`runtime-types.ts:134-156, 78-131`）；`sessionController.state.pendingInput`（`dsh-api-session-controller/src/state/controller.ts:134-171`）；`agent/paused`/`agent/resumed`；lease/pid；冷会话 `sessionQuery.observeSession` | W06：忙、维护中、待处理 inbox、未加载、审批等待分别 Inspect/Dispatch；无 lease socket 失败只报 UNAVAILABLE，不编造离线 | **离线通过**；维护窗口 Inspect 限制见下 |
| 在首次模型调用前阻断输入 | `agent/pre-step` waterfall 的 `PreStepDecision`：`{kind:'reject'}` 使该回合以 `turn/end reason=blocked` 结束且无模型请求（`dsh-agent/src/runtime-types.ts:142-150, 404-416`；`dsh-agent-loop/src/agent.ts:291-345`） | W02/W03：未绑定、畸形、混杂、过期/撤权、缺正文、附件、模式错、接单失败或丢包均零模型启动；W01 合法材料仅首次 `enter` | **离线通过（模拟宿主按同一状态机执行）**；真实宿主启动前阻断/真实模型启动计数待统一冒烟 |
| 拒绝忙时排队、发出瞬间转忙不迟发 | `Agent.runMaintenance(task)` 在已有 turn/维护时同步抛错，空闲时原子占位；插件在该回调内同步完成最终检查 + `agent.followup`（`runtime-types.ts:258-267`；`agent.ts:206-227`） | W06 初始忙、事务中转忙、维护中均有零入队/零 accept/零模型启动，原任务结束后无迟发 | **离线通过** |
| 证明回合已结束并取回完整原答 | 持久 session events：`turn/start`、`turn/end`（含 reason）、`user/message`、`assistant/message`、`agent/inbox/spliced`（`dsh-session/src/types.ts:200-234, 354-464`）；流式 `agent/assistant-stream` 非持久来源 | W05：A 目标回合结束才取证；B 同文、无关回合、工具中间文本、流式片段均不交卷；空白/换行原样保留；混入人类输入/空最终文本返回 collection_blocked | **离线通过** |
| 核实原投递与恢复收件，不重投/不重放材料 | 持久 inbox splice 日志 + 插件占用状态；`sessionQuery.observeSession` 只读冷日志（`dsh-api-session-controller/commands.ts:280-293` 与源码注释）；Go Adapter 确定性 request_id | W04 重复信号/并发/重启重放拒绝且不二次 accept；W07 驱动前崩溃后重启只执行一次，历史截断保持 unknown/collection_blocked 不交卷；Go 测试验证 submit 重试同号、重启同号 | **离线通过** |
| 断线、离线与提醒去重 | lease `instance_id`/`status`/`pid` + Unix `kill(pid,0)` 显式证据；Adapter 独立报告重试队列 | W09 两段离线各有独立且稳定的 report request id；同段跨重启同号去重；报告失败可先核实后补交；显式离线后停止轮询 | **离线通过** |
| 连续异常只提醒一次、展示与核实顺序 | Core 负责提醒与持久幂等；插件/Adapter 只提交同号 report，不自行通知 | 插件待补报 W09 跨重启同号；Go Adapter collector 对同号重复 report 去重、测试调换报告失败与 Verify 成功顺序 | **离线通过**（Core 通知去重不在本仓基线实现范围，由集成方接入） |
| 绑定码不进入模型/历史/日志 | `commands.register` 支持 `recordInput:false`，命令日志 `command/run` 不带 args（`dsh-commands/README.md:30-52, 93-95`，`dsh-commands/src/types.ts:93-119`）；handler 只返回固定文案；未决绑定仅保存码 SHA-256，不存明文 | W01/W02/W10 及绑定丢包回归：合成一次性码哨兵不在模型输入、会话事件、命令结果、插件日志、state.json 中出现 | **离线通过** |
| 首次绑定前候选 Verify 与绑定授权隔离 | Core bind 先创建候选绑定并调用 Adapter `Verify`，通过后才提交（集成方 Core `internal/core/request.go` probe / `manager.go` bind 流程）；插件仅在当前显式 `/relay bind` 动作进行中允许完整匹配会话身份的候选核验，不落盘、不授权取材或投递 | 独立 Core 联合用例（实际 Core+SQLite+Adapter+插件命令）：`Verify(candidate=true,target=A)` 通过、`bind=success stored=true starts=0`；本地回归覆盖无绑定动作陌生 candidate、错宿主/项目/会话、失败后无可用授权，仅 A 保存且 B 正常聊天 | **离线通过（含独立 Core 联合复验）** |
| 绑定回包丢失同号恢复、重载可恢复 | `request_id` 跨重试稳定；插件 `pending_binds` 持久化原 request_id+码哈希+四项会话身份；成功原子写入绑定并清除；不同码/跨身份不得复用；明确拒绝清未决、传输未知保留 | loss 0/1/3 回归与独立 probe：request 数 1/2/4，distinct 均 1，remote=1，local=true，starts=0，绑定后 Verify 通过；未决时重载插件重试同号成功；明文码不落盘；成功后重复注册拒绝 | **离线通过（含独立 Core/插件 probe 复验）** |
| 显式用户动作绑定；普通聊天不受影响 | `/relay bind` 命令由用户输入触发；插件唯一全局 pre-step 监听器只分流 `source.kind==="squid-relay"` 消息，其余 `next()` | W01/W02/W10：未绑定/绑定会话普通消息原样交给模型；安装/启动/卸载重装不自动注册 | **离线通过** |
| 定向触达通道可信来源 | 信号 source kind `squid-relay` 为插件私有 merge-extensible source（`dsh-llm/src/message.ts:128-161`）；会话持久化校验只要求 source.kind 非空字符串（`dsh-session/src/validation.ts:290-316`） | 普通文本提及 dispatch_id 不触发，伪造 source 内容不符/无占用记录被 reject 且零 accept | **离线通过** |

## 关键源码位置

- `@deepseek-ai/dsh-agent/src/runtime-types.ts`：`Agent` 运行面（`followup/steer/inject/send/wake/cancel/runMaintenance/whenIdle`）、`agent/pre-step`、`agent/paused/resumed`、`agent/status` 契约。
- `@deepseek-ai/dsh-agent-loop/src/agent.ts`：pre-step 调用顺序、claim/reject/turn-end、`runMaintenance`、driver 状态机。
- `@deepseek-ai/dsh-session/src/types.ts`、`validation.ts`：Session event/UserMessage/assistant 事件形状、turn 结束原因、消息 source 校验。
- `@deepseek-ai/dsh-commands/README.md`、`src/types.ts`：用户 slash 命令面、`recordInput:false`、命令日志事件。
- `@deepseek-ai/dsh-api-session-controller/src/state/controller.ts`：`sessionController.state` 的 `pendingInput` 与 running/queue 读取。
- `@deepseek-ai/dsh-working-directory`：规范工程目录与远程执行主机选择。
- `dsh-doc` 技能（运行中安装提供）：Host 插件 bundle 清单、`engines.dsh`、`apply/inject/effect` 规范、展示元数据要求。

## 未证实 / 能力缺口

1. **真实客户端安装与界面**：本轮禁止真实 profile 安装与真实模型请求；插件加载、插件管理器展示、图标/详情页、真实会话中的可视投递未在真实客户端验证，标注为「未验证」。
2. **真实宿主启动前阻断与模型启动计数**：离线模拟宿主按 DSH 源码状态机验证 `reject` 零模型请求；真实桌面上的模型启动次数、排队行为需统一冒烟独立核对。
3. **附件**：PluginGateway 契约无附件内容读取接口，DSH 附件服务需要宿主本地已有附件引用；当前对非空 `attachment_refs` fail-closed 阻断（`injection_blocked`），标记为「不支持（本版本）」。
4. **维护任务期间独立 Inspect**：DSH 公共 `Agent.status` 在 `runMaintenance` 期间保持 `idle`。插件 Dispatch/Resume 的原子 `runMaintenance` 门会拒绝（`WORKER_BUSY`），但 Inspect 在该极短窗口可能报 `idle`。安全上不会排队/打断/迟发；若需 Inspect 精确到维护态，待 DSH 暴露只读维护状态后在插件补充。
5. **远程执行主机会话**：`workingDirectory.host(session)` 非空时工程路径不是本机规范绝对路径，当前拒绝绑定；标记为「不支持」。
6. **审批状态来源**：仅当 DSH 明确报告待交互输入（`pendingInput` 含 `approval`）或暂停事件时才上报 `awaiting_approval`；没有审批事件监听者的无界面场景不会凭空上报。
7. **同一原生会话角色固定/跨重装**：插件只实现 Worker，不提供角色切换或 Manager 能力；同一会话重复绑定在插件本地拒绝，卸载重装后 `host_id` 确定性保持，但最终跨重装/跨角色授权约束必须由 Core 执行（集成待验）。
