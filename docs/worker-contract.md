# Worker 接入契约

[接入手册与验收表](../WORKER.md) · [结构定义](../internal/contract/messages.go) · [角色权限](../internal/contract/method.go) · [校验规则](../internal/contract/validate.go) · [固定样例](../tests/rl107/fixtures/README.md)

适用于 Relay 一期本机 Worker。本文规定通信语义和验收目标。字段与大小写按当前源码。宿主需要自己提供身份、执行和结果证据。遇到公共接口无法表达的事实，提交最小反例，保持未决。

## 1. 身份和授权

| 值 | 从哪里取得 | 使用范围 |
|---|---|---|
| `session` | 每次从受信宿主上下文取得 `terminal_type`、稳定 `host_id`、规范绝对路径 `project`、原生 `session_id` | 四项均非空，逐次与绑定核对。会话 ID 不能充当凭据，目录、PID、会话名称、当前焦点均不能单独定位 |
| `code` | Manager 建板后调用 `worker.register`，用户在选定的可见会话显式输入一次性码 | 只用于绑定。必须在模型启动前截住，禁止进入提示词、普通历史、日志或安装包。不可自行签发 |
| `binding_id` | `bind` 成功时由 Core 返回 | 插件核对原会话后保存引用。工作区与工位归属由 Core 解析。重连重新验证，失效后拒绝 |
| `dispatch_id` | Manager 显式下发后由 Core 分配。宿主投递信号携带此编号与模式 | 与绑定组成 `Delivery`。同一次投递重试不能换号。模型输入不承担身份传递 |
| `task_id / round_id / version` | 普通 `accept` 成功响应里的 `material` | 三者组成固定 `Revision`。原样传回，不按最近一版推算 |
| `request_id` | 每次逻辑请求的发起方生成非空稳定编号 | 同操作重试复用，同号改内容冲突。不同操作用不同编号。IPC 序号与连接代号由通信层管理 |
| `prompt_id / turn_id` | 宿主实际受理记录、对应主回合记录 | 关联宿主投递和终态。不得从正文、时间先后或待交回执反推 |

一个终端提供一个插件。仅显式绑定会话成为 Worker。**同一原生会话首次注册成功后角色固定**，不能再注册、换角色或换工位。注销撤销授权，换角色新开干净会话。有效原绑定重连或原请求幂等重放不构成第二次注册。新注册、跨角色、撤权后重放与重装绕过要分别验证。跨角色和跨重装限制是验收目标，不能只凭插件本地标记宣布已实现。

Manager 身份以专属工作区为界。Worker 无权冒用 Manager 工作区或凭据。信任本机用户，主要防误投、串会话和 Agent 误操作。不能把隐藏参数说成能防同一系统用户的恶意进程。

## 2. 两个方向，三组接口

### 插件 → Relay

[PluginGateway](../internal/adapter/gateway.go) 的共同参数为 context、request_id、当前宿主 Session，再加下表输入。入口按固定的 Plugin 身份解码。禁止插件调用 submit、直接访问黑板或数据库。

| 方法 | 输入 → 成功结果 | 调用条件 |
|---|---|---|
| `bind` | `{session, code} → {binding_id, session}` | 仅用户主动绑定。内外 Session 一致且返回同一身份。丢响应只重试原请求 |
| `accept` | `{binding_id, dispatch_id} → {binding_id, dispatch_id, resume, material?}` | 首次处理专用投递。接单成功即 Core 提交，不能用再次接单获得第二次执行许可 |
| `read` | `{binding_id, dispatch_id, task_id, round_id, version} → Material` | 仅查授权投递固定版本。返回版本全匹配，正文非空。不能枚举未来任务，也不能作为新的启动入口 |
| `report` | `{binding_id, dispatch_id, kind} → {}` | 只允许 `accept_blocked`、`injection_blocked`。记录阻塞，不交卷、不改判任务失败 |

### Core → 终端 Adapter

实现 [TerminalAdapter](../internal/core/adapter.go)。每次调用携带 context 和原 request_id，响应不得一直等到模型结束。下表为 Go 语义，[协议向量](../tests/rl107/fixtures/terminal.json)给出线上形状。

| 方法 | 输入 → 输出 | 约束 |
|---|---|---|
| `Verify` | Binding → error | 核实真实宿主、工程和会话。明确离线才映射为离线。缺凭据、IPC 断开、实例有歧义都不足以证明离线 |
| `Inspect` | Binding → SessionState | 按需查 `idle / busy / approval / offline / missing / unknown`。仅明确 idle 可进入发送前复核 |
| `Dispatch` | Target → Offered | 对原绑定定向送普通任务。返回原 dispatch_id、disposition 和可用的 prompt_id |
| `Recover` | Target → Observation | 只核实同一单并恢复收件。禁止再次投递、启动模型、重放材料或自动续做 |
| `Resume` | TargetResume → Offered | 确认中断后由 Manager 显式决定。同一轮、同一绑定、全新 dispatch_id，关联上一投递，独立接单，无原材料 |

`Target` 的内部 IPC 字段是 `binding`、`binding_id`、`dispatch_id`。`binding` 含 Core 保存的完整 Binding，内外两个 binding_id 必须相等。`TargetResume` 另带非空且不同于本次编号的 `previous_dispatch_id`。这两个结构只用于 Core 向通信子进程发出的命令。插件接单、事件、证据与回执继续用原 Delivery。

五种调用都按本次 Binding 的 `session.terminal_type` 选择唯一实现。通信子进程不维护绑定编号到终端类型的映射，也不遍历试投。每个插件入口和收件方只可使用注册时分配给自己的终端身份。Core 在当前连接代次内按完整 Session 和绑定关系核实归属。相同终端的同一原生会话串行，不同会话或终端可并行。

- `Offered.disposition` 为 `received / rejected / unknown`。received 只表示宿主受理。明确未送达才用 rejected。已发出但结果未知时保留原号。
- `Observation.observation` 为 `not_sent / received / running / completed / stopped / offline / unknown`。历史不足用 unknown。completed 和 stopped 必须携带与原单一致的 `mode`，仍需独立提交回执。核实本身不产生执行权。

### 通信子进程装配与恢复

1. 在 `internal/adapter/<terminal>/` 实现宿主操作和收件逻辑，在 `plugins/<terminal>/` 实现宿主侧入口。在 `cmd/relay/<terminal>.go` 提供 `registration`。工厂接收已限定终端的 PluginGateway 和 Collector，返回实现五种方法的 Adapter、`serve` 和 `close`。各端负责自己的错误转换、会话锁、监听、回合核实和补报。
2. 在 [terminals.go](../cmd/relay/terminals.go) 的 `registrations` 增加一项。需要 TOML 顶层配置段时在同文件 `terminalSettings` 声明原始字段，由本端初始化时读取和校验。重复注册报冲突，未知终端拒绝。当前静态注册 Kimi Code 和 DSH。新增终端无需调整 Core、桥接、IPC 或其他终端。
3. 启动时各端独立准备入口，已有绑定码也能使用。配置语法或全局配置错误仍会阻止启动。单端初始化失败时，后续针对该端的有效请求可触发一次重新初始化。同端并发请求共享进行中的尝试，健康端不重载。`worker.register` 在 Core 分配工位前准备目标入口，失败可原号重试。已发码但未绑定时，原请求可重新取得原码。绑定成功后不得重新发码。入口就绪不证明宿主在线。
4. `serve` 应在取消时主动关闭监听和已接入的连接。服务意外返回时停止接收该端新调用，待已进入的调用结束后由 `close` 释放资源并处理未决收件。Kimi 在公共连接仍有效时为未决投递报告 `collection_blocked`，丢回包仅按原请求号补报一次。公共连接失效则由下一代连接按原单核实。初始化失败没有宿主离线证据，禁止据此上报 `host_offline`。
5. 修复配置或套接字占用后，Manager 对未决单调用 `dispatch.recover`。先 Verify，再按原绑定和原投递读取宿主历史。证据充分时补交原回合回执，证据不足保持未决。恢复过程中不得启动执行。续做仍需显式 `dispatch.resume`。

[DSH](../cmd/relay/dsh.go) 使用固定的本机入口。Relay 监听 `~/.squid-relay/run/dsh.sock`，插件监听同目录的 `dsh-host.sock`。插件可直接使用默认配置，当前每个 Relay 实例连接一个本机 DSH 插件实例。只有 Worker 能在已打开的会话显式绑定。请先用无附件任务，非空附件会阻止执行。

[TestI1DSH](../tests/rl107/dsh_test.go) 让 Kimi 和 DSH 在同一工作目录共用原生会话编号，焦点留在另一个 DSH 会话。两端同时执行时重建通信子进程，应各收回一次原答。另一次让 DSH 中断并显式续做，应有三份回执和一次提醒。测试使用正式 Relay 及两个插件，DSH 宿主和 KAP 均为替身。

离线复验沿用 [I3 环境准备](rl-107-run.md)。从项目根目录运行下列两条命令。额外测试端和关闭监听的故障开关只在独立测试副本内加入，测试构建使用模拟 KAP、真实 Kimi Adapter 和临时 HOME。两条命令均应退出 0，失败保留输出所列临时目录。

```sh
sh tests/rl107/testdata/rl108/run.sh normal
sh tests/rl107/testdata/rl108/run.sh race
```

### Adapter → Relay

[Collector](../internal/adapter/gateway.go) 同样逐次传入 context、request_id 和独立 Session。只有 Adapter 可以提交成果。插件与 Adapter 的 report 权限不互通。

| 方法 | 输入 | 证据要求 |
|---|---|---|
| `Report` | Delivery 加 kind | 仅 `awaiting_approval / host_offline / collection_blocked`。只有明确的宿主证据才能细分原因。未知状态不编造审批，不自动批准 |
| `Submit` | 独立的 TurnEvidence 和业务 Receipt | 原生终态已确定，目标会话、投递、模式、回合、结果一致。成功才表示回执持久化 |

`TurnEvidence` 包含 binding_id、dispatch_id、id、outcome、mode 和宿主提供的 prompt_id。id 为原生回合 ID，必须等于回执的 turn_id。mode 从真实信号取得，取值 dispatch 或 resume。宿主没有原生 prompt_id 时，必须证明等价的唯一关联，否则保持未决。多条候选、混合输入、流式片段和最近一条聊天都不足以交卷。

| Receipt.outcome | 交付内容 |
|---|---|
| `REPLIED` | 非空原答 answer，保持空白、换行和提问原貌。“我没做完”也属于回复，业务验收交给 Manager |
| `ERROR` | 宿主明确执行错误，给出非空脱敏 evidence，不填 answer |
| `INTERRUPTED` | 宿主明确中断，给出非空脱敏 evidence，不填 answer。断线或超时本身不能推出中断 |

## 3. 报文示例

使用[严格 JSON 信封](../internal/contract/wire.go)。插件采用本机私有 Unix socket 时，按[插件帧约定](../tests/rl107/fixtures/README.md)在 UTF-8 JSON 前加 4 字节大端无符号长度，按字节读满，拒绝零长、越界、截断、重复字段、未知字段和无关调用。帧长上限、套接字位置与可访问权限需在该终端交付中写明。不要把通信子进程的内部 IPC 当作插件入口。其他宿主桥也必须保留同样的身份与权限校验。

以下为合成帧体，不含长度前缀。终端名、路径和编号只作示例。外层 session 每次从宿主独立取得，禁止夹带 caller、workspace_id、连接代号或 turn。每行一个请求，最后一行演示另一次投递的失败分支。

```jsonl
{"session":{"terminal_type":"dsh","host_id":"H1","project":"/fixture/worker","session_id":"A"},"request":{"request_id":"Q1","method":"bind","payload":{"session":{"terminal_type":"dsh","host_id":"H1","project":"/fixture/worker","session_id":"A"},"code":"EXAMPLE_ONLY"}}}
{"session":{"terminal_type":"dsh","host_id":"H1","project":"/fixture/worker","session_id":"A"},"request":{"request_id":"Q2","method":"accept","payload":{"binding_id":"B1","dispatch_id":"D1"}}}
{"session":{"terminal_type":"dsh","host_id":"H1","project":"/fixture/worker","session_id":"A"},"request":{"request_id":"Q3","method":"read","payload":{"binding_id":"B1","dispatch_id":"D1","task_id":"T1","round_id":"R1","version":"V1"}}}
{"session":{"terminal_type":"dsh","host_id":"H1","project":"/fixture/worker","session_id":"A"},"request":{"request_id":"Q4","method":"report","payload":{"binding_id":"B1","dispatch_id":"D2","kind":"accept_blocked"}}}
```

响应只有 result 或 error 之一，必须匹配原 request_id。下面分别是普通接单成功和另一个无权限请求被拒。

```jsonl
{"request_id":"Q2","result":{"binding_id":"B1","dispatch_id":"D1","resume":false,"material":{"task_id":"T1","round_id":"R1","version":"V1","body":"检查空目录初始化。","attachment_refs":["ref1"]}}}
{"request_id":"Q5","error":{"code":"FORBIDDEN","message":"不允许此操作"}}
```

## 4. 在模型启动前作决定

| 实际输入 | 处理 |
|---|---|
| 普通用户消息、未绑定会话的普通操作 | 原样交还宿主。不得查黑板、绑定、取材、注入或唤醒任何其他会话。全局入口若无法避免触发，只做最小分流 |
| 用户主动绑定 | 校验宿主与范围，消费绑定动作，结果仅给用户。成功和失败都不作为模型任务 |
| 有效普通投递 | 校验目标与唯一信号，原子占用本次投递，再 accept。返回 Delivery 匹配、resume=false、Revision 与材料完整才允许首次注入 |
| 有效续做 | 信号为 resume，接单结果 resume=true、无 material。只允许本次续做，不重复注入原任务 |
| 未授权、身份缺失、专用信号畸形或与普通输入混杂 | 拒绝该控制请求，零取材、零放行。仅在宿主明确的控制入口解析，普通文本提及编号不构成投递 |
| 同号并发或重复到达 | 用绑定与投递号作持久互斥，校验原模式。重启后状态不明也不签发第二次许可，禁止按超时清锁后重投 |
| accept 失败或丢回包 | 阻断启动，能上报时发送 accept_blocked。若 Core 已接单，由 Core 归为 injection_blocked。不得回滚或另起一单 |
| 缺材料、版本不符、附件不可验证或注入失败 | 阻断本次信号，已接单时报告 injection_blocked。只允许原有效调用在可证尚未执行时取回原版。不能证明就保持未决 |
| 处理器没能启动、超时、崩溃 | 由宿主保证不把裸信号送入模型。做不到或看不到启动计数，标明能力缺口，不能按通过交付 |

任务投递信号只传模式与 dispatch_id，材料、凭据、绑定详情和历史均不得塞入信号。信号载体由终端选择，需能识别来源、精确匹配、区分续做和普通消息。普通接单已带材料，read 不是每次必调。版本由 Core 选择，插件必须独立对照**收到的信号模式**校验响应。持久占用与放行之间崩溃时宁可上报未决，也不自行补启动。

## 5. 出错、重连与日志

按[稳定错误码](../internal/contract/errors.go)分支，不能根据错误文案猜测。变更重试沿用原号和内容，仍须通过当前授权。成功重放只取回已提交结果。新的独立异常使用新请求号。

| 错误码 | 下一步 |
|---|---|
| INVALID_REQUEST | 停止，检查结构、必填项与版本，不放行 |
| FORBIDDEN | 停止，核对实际会话与当前授权，不借其他绑定重试 |
| CONFLICT | 查询原单及版本，核对同号内容，禁止换号覆盖 |
| WORKER_BUSY | 拒绝本次投递，零排队、零打断，不自动补投 |
| UNAVAILABLE | 记录通信不可用，区分宿主与传输层故障。无法排除已送达时核实原号 |
| OUTCOME_UNKNOWN | 核实原投递，只恢复收件。禁止自动 send 或 resume |
| INTERNAL | 留脱敏诊断并保留原号，不能推断执行失败或再次执行 |

Adapter 断开时停止旧连接的监听与写入。重连后先 Verify，按原单 Recover。未确认报告或已取得的回执可沿用原请求号和原内容补交，不能重复投递。明确离线后停止宿主轮询，尚未确认的离线报告可独立补交，确认或关闭即停。用户恢复宿主后由 Manager 显式核实。未知状态、权限变化与终态分开记录。

Core 负责异常提醒。一个工位连续异常只提醒一次，全部有证据解除后再发生才重新提醒。仅 received 不能解除注入受阻，不能用普通 running 推断审批已解除。正常回执不弹窗。插件不另起通知系统。

只记录排障所需的时间、组件版本、操作、可安全记录的关联编号、状态、错误码、次数和耗时。禁止记录一次性码、密钥、令牌、原始宿主事件、消息正文、附件、回执原文或未脱敏异常。调试输出与协议通道分离。离线用合成敏感标记检查日志、错误输出与发布包。
