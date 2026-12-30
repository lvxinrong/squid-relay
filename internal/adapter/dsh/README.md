# internal/adapter/dsh

[Worker 手册](../../../WORKER.md) · [插件 README](../../../plugins/dsh/README.md) · [Host RPC 协议](../../../plugins/dsh/docs/HOST-PROTOCOL.md)

DSH 终端的 Go 侧宿主适配器。[dshTerminal](../../../cmd/relay/dsh.go) 实现 `core.TerminalAdapter`，将 Target 和 TargetResume 转为宿主所需的 Delivery 和 ResumeInput，通过私有 Unix socket 与 DSH 插件通信，并用 `adapter.Collector` 提交 `TurnEvidence + Receipt` 与 Adapter 侧 `Report`。不读取 Relay 数据库/黑板，不接受或转发 Manager 请求。

## 构造与配置

~~~go
type Config struct {
    SocketPath     string                 // 必填：与插件 hostSocket 相同
    Collector      adapter.Collector      // 必填：集成方的 Collector IPC 代理
    MaxFrameBytes  int                    // 默认 1<<20
    RequestTimeout time.Duration          // 默认 5s（每次 host RPC/Collector 调用）
    PollInterval   time.Duration          // 默认 500ms（收件轮询）
    RetryDelay     time.Duration          // 默认 500ms（Submit/Report 退避基数）
    MaxRetryDelay  time.Duration          // 默认 5s
    Logger         *slog.Logger           // 可选；只接收脱敏字段
}

func New(cfg Config) (*Adapter, error)
func (a *Adapter) Close() error
func (a *Adapter) RememberBinding(b c.Binding) error
~~~

- `SocketPath` 为空、`Collector` 为 nil 或帧上限非法时 `New` 返回错误。
- `RememberBinding` 供集成方在 Adapter 重建后用受信任的 Core 绑定记录恢复 `binding_id → Session` 路由；常规路径由 `Verify` / `Inspect` 自动记忆。同一 `binding_id` 对应不同 Session 时返回 `FORBIDDEN`。
- **取消/关闭**：`Close()` 取消生命周期 context，停止所有轮询/Submit/Report 重试并等待 goroutine 退出；幂等。集成方代理的 Core 连接断开或子进程退出时调用 `Close()`（先关闭准入，再取消并等待）。
- **重连**：Adapter 重建后 binding 映射为空，按契约先由 Core 调用 `Verify`（或集成方调用 `RememberBinding`）恢复映射，再对未决投递调用 `Recover`。不得遍历其他 Adapter 试投；未知 binding 的 `Dispatch/Resume/Recover` 返回 `FORBIDDEN`，保持未决由 Core 决定。

## TerminalAdapter 行为

| 方法 | 调用插件 | 结果与错误映射 |
| --- | --- | --- |
| `Verify` | `verify` | 成功 nil。身份/绑定不符返回 `FORBIDDEN`；插件错误码原样映射；**显式离线**返回 `ErrHostOffline`（集成方按 `errors.Is(err, dsh.ErrHostOffline)` 映射为 Core 的离线语义）；其他 IPC 错误返回 `UNAVAILABLE`。 |
| `Inspect` | `inspect` | 透传 `idle/busy/approval/missing/unknown/offline`；非法状态返回 `INVALID_REQUEST`。显式离线返回 `c.Offline, nil`；非显式通信错误返回 `UNAVAILABLE`，不冒充离线。 |
| `Dispatch` | `dispatch` | 只传 `binding_id/session/dispatch_id/mode=dispatch`。成功返回 `Offered`（received 必须带 `prompt_id`）；收到 `received` 启动异步收件 watcher。响应丢失（请求已写出）返回 `OUTCOME_UNKNOWN`，未写出/连不上返回 `UNAVAILABLE`；宿主忙等稳定错误码原样返回。 |
| `Resume` | `resume` | 校验收发编号非空且不同于 `dispatch_id`；传 `binding_id/session/dispatch_id/previous_dispatch_id`；其余同 Dispatch，收到的 watcher 使用 `mode=resume`。 |
| `Recover` | `evidence` | 纯核实，不重投/不启动模型。返回 `Observation`（`dispatch_id/observation/mode`）；`completed/stopped` 必须带合法 `mode`。显式离线时返回 `Observation{observation:"offline"}` 并入队 `host_offline` 报告；非显式通信错误返回 `UNAVAILABLE`。若 `evidence` 带来 `terminal` 或 running/received/completed/stopped 及有效 mode，会启动/恢复 watcher 完成收件或报告。 |

所有方法均不等待模型回合结束，使用调用方 `context.Context` 的超时/取消。

## 收件（watcher）与报告

- `Dispatch/Resume` 收到 `received` 后启动后台 watcher，按 `PollInterval` 调用宿主 `evidence`（从 `lifetime` 派生独立 context，不阻塞 Core 调用）。
- watcher 核对 `dispatch_id`、`mode`、`prompt_id` 一致性；仅 `terminal` 完整且符合契约时构造**独立的** `c.TurnEvidence` 与 `c.Receipt`：
  - `TurnEvidence.Delivery` 与 `Receipt.Delivery` 来自原 `Delivery`；`TurnEvidence.ID == Receipt.TurnID`；`TurnEvidence.PromptID/Mode` 来自宿主证据并与此前 Offered/信号模式一致；`TurnEvidence.Outcome == Receipt.Outcome`；经 `contract.CheckTurnEvidence` 形状校验。
  - `REPLIED` 要求非空 `answer`（不 trim，保留空白/换行）；`ERROR`/`INTERRUPTED` 要求非空 `evidence` 且不填 `answer`。
  - 任何模式/编号冲突、终态形状非法、混合输入/缺答/历史不足（插件 `collection_blocked`）→ 不提交回执，经 Collector 发送一次 `collection_blocked` 报告。
- **Submit 重试**：`request_id = dsh-<sha256("submit", binding_id, dispatch_id) 前 16 字节 hex>`，跨重试、跨 Adapter 重建保持稳定；`UNAVAILABLE/OUTCOME_UNKNOWN/INTERNAL`/传输错误按 `RetryDelay` 指数退避（上限 `MaxRetryDelay`）重试同号同内容，成功才停止；`FORBIDDEN/INVALID_REQUEST/CONFLICT` 视为永久失败，停止并报告 `collection_blocked`。同一 Adapter 内以 `finished` 集合避免重复收件。
- **Report 重试与去重**：独立于 watcher 的后台 goroutine，按相同退避策略重试直到 Collector 返回 nil 或永久错误；同一 Adapter 内同一 `request_id` 只入队一次。请求号派生：
  - `collection_blocked`：`("report", binding_id, dispatch_id, "collection_blocked", sanitized_reason)`
  - `awaiting_approval`：`("report", binding_id, dispatch_id, "awaiting_approval", approval_episode)`
  - `host_offline`：`("report", binding_id, dispatch_id, "host_offline", offline_fingerprint)`，fingerprint 来自 lease 的 `instance_id` + `stopped`/`dead`，同段跨重启稳定，新实例/段不同。
- 显式离线时 watcher 停止宿主轮询并报告一次 `host_offline`；已经排队的离线报告不因随后 Verify/Recover 成功而丢失，仍按原号补交（测试覆盖“报告与核实先后调换”）。
- 对 `awaiting_approval` 只观察上报，不调用任何批准接口，不自动批准。

## 离线判定

见 [Host 协议文档](../../../plugins/dsh/docs/HOST-PROTOCOL.md#lease-文件与显式离线)。`detectOffline` 读取 `<SocketPath>.lease.json`：`status=="stopped"` 或 `status=="running"` 且 PID 已不存在（Unix `kill(pid,0)` 返回 ESRCH；EPERM 视为存活）才是显式离线。其余 socket 缺失/拒绝连接/IPC 断开/lease 损坏都返回 `UNAVAILABLE`（或按方法返回 `OUTCOME_UNKNOWN`），不编造离线。非 Unix 平台无法验证 PID，`processAlive` 保守返回存活，不产生显式离线。

## 日志

可选 `*slog.Logger`；只记录 `binding_id`、`dispatch_id`、`mode`、`outcome`、`kind`、`attempt`、`elapsed_ms`、`error_code` 等脱敏字段；不记录正文、原答、证据原文、凭据或原始宿主事件。测试验证 `ANSWER_SENTINEL` 不出现在日志中。

## 测试与集成说明

~~~sh
go test -count=1 ./internal/adapter/dsh
~~~

测试覆盖：严格分帧/重复字段/未知字段/截断/超时/ID 不匹配；Verify/Inspect 状态与显式/非显式离线、死/活 PID/损坏 lease；Dispatch/Resume 参数与错误码、OutcomeUnknown、无 binding 拒绝；Recover 终态与 REPLIED/ERROR/INTERRUPTED、精确原答与空白、混合输入 collection_blocked、非法证据；Submit/Report 重试同号与永久失败；两段离线与重启请求号稳定性；Close 取消；日志不泄漏原答。均为离线模拟，实际 Core 与 Collector IPC 另由 [双端测试](../../../tests/rl107/dsh_test.go) 覆盖。真实 DSH 客户端待统一冒烟。

集成方需要提供 `adapter.Collector`（负责把 `Submit`/`Report` 经通信子进程 IPC 交给 Core，并在 Core 确认落库后才返回 nil），并在构造时传入与插件一致的 `SocketPath`。公共装配（`cmd/relay` 的 child/bridge）由集成方维护，本包不复制、不修改。
