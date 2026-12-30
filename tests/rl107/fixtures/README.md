# RL-107-I0 · 离线契约样例

基线 `develop 1d22f8d`，Go 1.27.5。仅供测试。公共定义在 `internal/contract` 和 `internal/adapter/gateway.go`，`c` 表示 contract。测试数据均为虚构值。运行 `go test -count=1 ./internal/... ./tests/rl107/fixtures`。消费方可用外部测试包（如 `core_test`）导入本包。

## C1　生命周期

以下是 D、C 和 I1 要实现或接入的签名。I0 不引入 IPC 依赖。`Link` 固定 Core 侧编译边界，`LinkSteps()` 给出同一父进程内按顺序执行的输入、预期拒绝码及执行后有效 E。0 表示无有效连接。

```go
// supervisor
func StartParentLocked(ctx context.Context, cfg ParentConfig, lock *InstanceLock) (*Parent, error)
// ParentConfig 字段
OnConnected    func(link context.Context, epoch uint64, conn *ipc.Conn) error
OnDisconnected func(epoch uint64) error
// core
func (e *Engine) Attach(link context.Context, epoch uint64, a TerminalAdapter) error
func (e *Engine) Detach(ctx context.Context, epoch uint64) error
```

main 在开库前取锁，关库后释放。借锁不归 Supervisor 回收，锁无效、路径不符或缺回调返回 ErrInvalidConfig。Supervisor 验证子 PID 后单独分配递增非零 E，先开双向读循环，再同步 OnConnected。I1 以该 Conn 构造代理，调用 Attach。未成功不上行，不等待宿主核实完成。回调不持连接管理锁。相同活跃代和同一代理重复挂接无副作用，换连接或抢占活跃代冲突。空代理或零代 INVALID_REQUEST。

断开、停止或挂接失败先关准入并取消 link，再同步 OnDisconnected，以独立清理上下文 Detach。重复或旧代 Detach 不影响新代，清理失败不得发布新代。Core 在 FIFO 执行、回调、提交与发出前检查同代及 link。旧代不借新连接。`TestFailedAttachCleanup` 只演示失败返回和清理参数。实际连接、锁、回收与旧代隔离留待 C/D/I2。

## C2　五个反向方法

签名直接使用 `internal/core/adapter.go` 的 TerminalAdapter。共同入参为 context、原 request_id 和表中输入。`terminal.json` 每行场景独立，给出完整内层请求、成功和失败响应。`TestTerminalVectors` 用现有 relaytest.Terminal 作为最小调用方，逐一检查实际参数、角色、响应和调用次数。

| 方法 | 输入 | Go 输出 | 线上的 result / 异常样例 |
|---|---|---|---|
| Verify | Binding | error | Verification，成功 `{}`，明确离线 `{"offline":true}`，身份不符 FORBIDDEN |
| Inspect | Binding | SessionState, error | Inspection，通信不可用 UNAVAILABLE |
| Dispatch | Delivery | Offered, error | D1 受理，回包丢失 OUTCOME_UNKNOWN |
| Recover | Delivery | Observation, error | D2 完成，mode=resume，原号不符 CONFLICT |
| Resume | ResumeInput | Offered, error | D2 关联 D1，忙时 WORKER_BUSY |

只有 Core 可发，Meta 空。请求号贯穿响应，每次传输另用 seq。Verify 的明确离线由 I1 译为 core.ErrHostOffline，IPC 错误不能推出离线。Go JSON v2 使用 `offline,omitzero` 保持成功空对象。旧内存 Terminal.Verify 只解析空对象，离线形状由 TestVerificationWire 单验。受理不证明接单。发送后不确定只按原号核实，Recover 禁止再次执行。

## C3 / C4　可信身份与拒绝边界

插件 UDS 使用四字节大端长度，以下为帧体。外层 Session 取自实际宿主，内层仍由 DecodeRequest 按固定角色解析。

```json
{"session":{"terminal_type":"kimi-code","host_id":"H1","project":"/fixture/worker","session_id":"S1"},"request":{"request_id":"A","method":"accept","payload":{"binding_id":"B1","dispatch_id":"D1"}}}
```

同一回合的独立 Submit 元数据和业务请求示例如下。第一行是 IPC RequestMeta，第二行是业务体。二者须分开产生，禁止从后一行补齐前一行。

```jsonl
{"session":{"terminal_type":"kimi-code","host_id":"H1","project":"/fixture/worker","session_id":"S1"},"turn":{"binding_id":"B1","dispatch_id":"D2","id":"T2","outcome":"REPLIED","prompt_id":"D2","mode":"resume"}}
{"request_id":"U","method":"submit","payload":{"binding_id":"B1","dispatch_id":"D2","turn_id":"T2","outcome":"REPLIED","answer":"  original\n"}}
```

| 输入 | 拒绝层与结果 | I0 覆盖 |
|---|---|---|
| 旧裸请求、外层夹带 workspace_id | PluginServer 严格解外层，INVALID_REQUEST | 私有帧替身与真实 DecodeObject |
| 缺 Session 或空字段 | 插件入口 / IPC，INVALID_REQUEST。严格 JSON 解码仍需补查缺字段 | 零值对照及入口替身 |
| Plugin Submit、Adapter Accept、Manager Dispatch、伪造用户命令 | DecodeRequest 角色白名单，FORBIDDEN | 公共包 |
| 业务体自填 turn、mode、connection、workspace_id | DecodeRequest 严格解码，INVALID_REQUEST | 公共包 |
| Plugin 或 Adapter 传 Workspace、非 Submit 带 Turn | IPC 元数据校验，FORBIDDEN。epoch 只来自父端，外层未知字段按协议错误处理 | 待 D 验证实际包 |
| Manager 无凭证或无效凭证 | MCP Verify 拒绝，不进入 IPC | Credentials 替身 |
| 凭证 B 请求 A 的 D1、同目录错会话、Bind 码与入口不符 | Core 由绑定与工作区授权，FORBIDDEN。首次 Bind 还要核实宿主和一次性码 | 固定归属替身，未验证真实 HMAC 和存储 |
| Submit 缺证据、旧元数据缺 mode、非法枚举 | IPC 和 Core 各自校验，INVALID_REQUEST | CheckTurnEvidence |
| 合法枚举和原投递相反、错 Turn、错 Outcome、错 Prompt | Core 与独立事实比对，FORBIDDEN，不写稿 | Collector 替身 |
| Recover 的 completed/stopped 无 mode、未知状态、错原号或错模式 | CheckObservation 形状错 INVALID_REQUEST，原号或模式冲突 CONFLICT。Core 按 unknown 保留未决 | 公共包 |

Manager 只带 Workspace。Plugin 只带 Session。Adapter 只带 Session，且仅 Submit 另带 Turn。`type TurnMeta = contract.TurnEvidence` 与 `type Turn = contract.TurnEvidence` 可分别用于 IPC 和 Core。别名不能再定义本地方法，原 `TurnMeta.isZero` 可改为和零值比较。两层仍须各自校验，公共 shape 检查不证明授权。Kimi 的 prompt_id 即使受理迟到也必须等于 dispatch_id。Mode 从唯一原生信号提取，Core 从持久 Previous 独立推导。核实成功本身不构成交卷或解禁，只有已隔离执行经确证结束才可按 Core 规则释放。

## C5 / C6　测试替身及后续验收输入

用户终端 `relay start` 后在自选工作区手动执行插件命令注册 Manager。注册请求仅含原号和实际目录，父端独立确认角色、目录及共享范围。无自动注册，无第二条终端注册命令。首次注册不依赖业务 MCP Bearer，接通后所有请求含发现均调用 `Verify(context.Context,string) (c.WorkspaceID,error)`。Worker 仍在指定会话用一次性码绑定。`TestManagerBoundary` 用合成注册回调和凭证表，真实接入另验。

`NotifyFunc.Notify(context.Context,c.WorkspaceID,c.WorkerID) error` 只接受工作区和工位，无状态，不接正文、原因和答复。Core 在事务后串行异步发送，先通知，复核仍属同一异常后才记成功。失败可补，展示后记账前崩溃允许重复。以下是 C/I1 的输入与期望，I0 只验证来源权限与出口，不运行实际去重或桌面服务。

| 顺序或故障 | 预期 |
|---|---|
| 同工位接单超时 → 接单受阻 → 离线，原因尚未全部解除 | 一次成功提醒，所有原因仍可查。超时仅 Core 产生 |
| A 持续异常期间 B 注入受阻 | B 独立提醒。工位数按工作区隔离 |
| 全部有据解除后再次等待授权或收件受阻 | 新一次提醒。Relay 不代为批准 |
| 明确 ERROR 或 INTERRUPTED 且 Pending 已清 | 未处理仍可补提醒。不能仅凭 Pending 判断 |
| 正常 REPLIED 自述失败，或通信进程自行重启 | 零新增提醒，不唤醒 Manager |
| 离线报告第一次发送失败 | 停查宿主，原号补报已观察的事实，确认后停报，不再 Offer |
| 展示失败后重启 / 旧展示迟到后已进入新一次异常 | 补仍需处理的未确认提醒，旧结果不能确认新异常 |

以上样例只钉住边界。无真实客户端、主进程、插件注册、数据库写入或桌面调用。
