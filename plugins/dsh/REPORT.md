# RL-108-DSH 交付报告

[插件 README](README.md) · [宿主能力核实](docs/CAPABILITY.md) · [Host 协议](docs/HOST-PROTOCOL.md) · [Go Adapter](../../internal/adapter/dsh/README.md)

## 双端离线联调

实际 Core、SQLite、MCP、通信子进程和 DSH 插件在模拟宿主上通过了双端并发、通信子进程重建和显式续做。以下 W01–W10 记录来自插件独立开发阶段。真实桌面仍待统一冒烟。

## 第二轮返修（2026-12-30，第一轮退修）

插件独立开发阶段的两个首绑问题已修复。

1. **首次绑定无法完成（阻塞）— 已修复**
   - 原因：Core bind 先以候选 `binding_id` 调用 Adapter `Verify`，通过后才落库并返回；旧插件 `verify` 要求已有本地绑定，而绑定只在回包成功后保存，形成死锁。旧 FakeRelay 的 `handleBind` 省略了该回调，未覆盖真实流程。
   - 修复：插件区分「已绑定授权」与「显式绑定动作进行中的候选身份核验」。仅当前会话正在执行 `/relay bind` 的内存在途动作、且四项身份与当前 live/stored 原生会话完整匹配时，`verify` 才允许候选绑定号通过；该授权不落盘、不授权 `inspect/accept/read/dispatch/resume/evidence`，命令结束/失败立即清理。已绑定 `verify` 仍核对实际 `binding_id`+身份；陌生候选、错宿主、错项目、错会话仍 `FORBIDDEN`。
   - 回归：FakeRelay 的 `handleBind` 现在先回调插件 host `verify`（与 Core 同序）再提交；新增 `tests/bind.test.mjs` 覆盖 A/B 同工程焦点 B、仅 A 保存、B 普通聊天、陌生人/错身份拒绝、失败后无可用授权、模型启动 0 次。独立 Core 联合用例 `TestDSHFirstBind` 已通过：`Core -> Verify(candidate=true, target=A) returned <nil>`，`plugin: bind=success stored=true starts=0`。
2. **绑定回包丢失后再次操作换号（高）— 已修复**
   - 原因：旧 `bindSession` 每次命令执行生成新 `request_id`；提交后连续丢 3 次回包时首次已生效，再次输入原码生成第二个请求号，Core 对新号拒绝、本地无法取回。
   - 修复：状态新增 `pending_binds`（仅 0600 状态文件内，原子持久化原 `request_id`、一次性码 SHA-256 `code_hash`、四项会话身份与时间戳；**不存明文码**）。同身份再次输入同一码沿用原请求号（重载插件后仍可恢复）；不同码/跨身份/身份不符拒绝复用且不覆盖首份未决；Relay 明确拒绝错误清理未决，传输/结果未明保留；成功后 `commitBinding` 在同一原子写入中保存绑定并删除未决；成功后重复注册仍在本地拒绝。状态损坏/非法未决条目/明文 code 字段 fail-closed。
   - 回归：`tests/bind.test.mjs` 覆盖丢 0/1/3 次回包（请求数 1/2/4、distinct 均 1、remote=1、local=true、starts=0、绑定后 Verify 成功）、未决时重载宿主/插件后原码同号恢复、不同码不换号、跨会话/身份不重用、明文码不落盘、失败后候选 Verify 失效。独立 probe 复验三组全部通过：loss 0/1/3 均 `requests=1/2/4, distinct=1, remote=1, local=true, starts=0`。

独立复验覆盖了正式 Core 首绑、丢失回包和插件重启后的同号重试。

## 顶部摘要

- **版本**：插件 `squid-relay-dsh@0.1.0`，终端标识 `dsh`，DSH 兼容范围 `^0.4.1-alpha.1`（本机运行版本 0.4.1-alpha.1）。
- **宿主机制**：DSH Host 插件 bundle（无第三方依赖、无构建步骤）；`/relay bind <code>` 用户命令面绑定；`ctx.agents.get(session_id)` 精确定向；`agent.followup` + 持久 inbox 送达仅含 mode+dispatch_id 的专用信号；`agent/pre-step` waterfall 在模型启动前校验/替换/阻断；`agent.runMaintenance` 原子空闲门拒绝忙时排队；持久 session events（`turn/start`、`turn/end`、`user/message`、`assistant/message`、`agent/inbox/spliced`）关联原生 MessageId（prompt_id）与原生回合号（turn_id）；`sessionQuery.observeSession` 只读恢复冷日志；私有 Unix socket host RPC + lease 文件供 Go Adapter 核实/投递/取证。
- **变更文件**：新增 `plugins/dsh/`（清单、入口、lib 运行时、locale、icon、docs、离线测试）与 `internal/adapter/dsh/`（Go Adapter、测试、README）；第二轮修改 `lib/service.js`、`lib/state-store.js`、`tests/fake-relay.mjs`、`tests/helpers.mjs`，新增 `tests/bind.test.mjs`，更新 README/CAPABILITY/HOST-PROTOCOL/REPORT；未修改 14 项公共基线文件（SHA256 校验全部 OK）。
- **复跑命令**：
  - `cd plugins/dsh && npm test`
  - `go test -count=1 ./internal/adapter/dsh`
  - `go test -count=1 ./internal/contract ./tests/rl107/fixtures`
  - `sh tests/rl107/testdata/rl108/run.sh race`
  - 离线/沙箱 Go 缓存：`GOCACHE=$(mktemp -d) go test -count=1 ./internal/adapter/dsh`
  - 打包：`cd plugins/dsh && npm_config_cache=$(mktemp -d) npm pack --dry-run --json`
- **结果**：插件离线测试 **53 passed / 0 failed**（含 W01–W10、绑定回调/丢包重试、协议、安全、打包；第二轮新增 8 个绑定用例）；Go Adapter 测试全部通过（8 个顶层测试，含 14 个协议子用例；`go vet` 与 `go test -race` 亦通过）；基线契约/样例测试通过；14 项基线校验 OK；独立 `recheck.sh` 七项全 0（含实际 Core 联合首绑与丢包 probe）。W01–W10 均为**离线通过（模拟宿主/模拟 Relay）**；真实 DSH 安装、真实投递、真实模型启动与排队行为**未验证**（按要求留统一冒烟）。
- **待验证 / 集成方事项**：真实 profile 安装与插件管理器展示；真实桌面启动前阻断与模型启动计数；Core 的异常提醒去重/会话角色固定跨重装约束；附件读取协议（当前非空 `attachment_refs` 阻断）；维护期独立 Inspect 精确度。

## 变更文件

### 插件包 `plugins/dsh/`

- 清单与入口：`package.json`、`cordis.patch.yml`、`index.js`、`icon.svg`、`locale/en.json`、`locale/zh.json`。
- 运行时：`lib/config.js`、`lib/framing.js`、`lib/state-store.js`、`lib/identity.js`、`lib/signal.js`、`lib/gateway-client.js`、`lib/host-socket.js`、`lib/evidence.js`、`lib/service.js`。
- 文档：`README.md`、`REPORT.md`、`docs/CAPABILITY.md`、`docs/HOST-PROTOCOL.md`。
- 离线夹具与测试：`tests/fake-host.mjs`、`tests/fake-relay.mjs`、`tests/helpers.mjs`、`tests/unit.test.mjs`、`tests/bind.test.mjs`、`tests/w01_w04.test.mjs`、`tests/w05_w08.test.mjs`、`tests/w09_w10.test.mjs`、`tests/security.test.mjs`、`tests/packaging.test.mjs`。

### Go Adapter `internal/adapter/dsh/`

- `errors.go`：`ErrHostOffline`、终端/协议版本常量。
- `protocol.go`：4 字节大端分帧、严格 JSON（重复字段/未知字段/尾随数据/截断/超长）、host RPC 客户端、请求结果/证据形状校验。
- `lease.go`、`lease_unix.go`、`lease_other.go`：lease 解析与显式离线证据（stopped 或 PID 不存在；非显式保持 UNAVAILABLE）。
- `adapter.go` 实现宿主调用，`server.go` 处理插件入口，`cmd/relay/dsh.go` 适配 Core 的五种方法。
- `collect.go`：异步 evidence watcher、独立 TurnEvidence/Receipt 构造与同号重试、awaiting_approval/offline/collection_blocked 报告队列与去重、确定性请求号。
- `adapter_test.go`、`collect_test.go`、`fake_test.go`、`README.md`。



## 验证环境与证据性质

- 本机：macOS arm64；Go 1.27.5；Node v24.9.0；DSH Desktop 0.4.1-alpha.1（通过 `cordis_inspect` Runtime.getVersion 与安装包源码只读核对，见 `docs/CAPABILITY.md`）。
- 插件测试使用自建 `FakeHost`（模拟 DSH Agent/持久 Session 日志/inbox splice/pre-step waterfall/runMaintenance/commands/sessionController/sessionQuery/agent paused）与 `FakeRelay`（模拟 Relay PluginGateway 绑定码/一次性消费/accept 幂等提交/丢包故障注入/report 去重）。
- Go 测试使用 Go 模拟 host Unix socket 服务端与 fake Collector。
- **这些计数是离线模拟宿主观测，不等于真实 DSH 客户端/真实模型计数**。真实客户端与真实模型启动次数、排队行为未验证，不能据此宣称真实通过。

## W01–W10 逐例结果与计数

| 用例 | 结论 | 离线实际计数与断言 |
| --- | --- | --- |
| W01 绑定取材 | 离线通过（模拟）：`w01_w04.test.mjs` | 同工程 A/B，焦点在 B。bind 提交 1、仅 A 保存 binding；B 用同 dispatch 被 `FORBIDDEN`，0 accept/0 模型；向 A 投递 D1：host 受理 1、prompt_id 1、accept 提交 1、首次注入并放行 1、模型启动 A=1/B=0；模型输入仅固定材料正文（空白原样），不含信号文本/绑定码；重复 Dispatch D1 返回同 prompt_id，不新增 accept/模型；证据 REPLIED 原答空白换行原样。 |
| W02 未授权 | 离线通过（模拟）：`w01_w04.test.mjs` | 过期码、错宿主码、错会话码、缺参数、未知子命令均拒绝且 0 绑定提交；A 绑定后本地重复绑定 0 次网关 bind 调用；清除本地绑定后同会话重装新码被 Relay `FORBIDDEN`、0 绑定保存；未绑定 B 收到伪造信号 pre-step reject、0 accept/0 模型，B 普通聊天正常 +1；A 畸形信号 reject、0 accept；A 同批混入普通输入 reject、0 accept；A 普通聊天原样 +1；撤权后 D-REVOKED 被 accept `FORBIDDEN`，实现 accept_blocked 报告 1、模型启动 0、accept 提交 0、材料未进入 user/message。 |
| W03 材料失败 | 离线通过（模拟）：`w01_w04.test.mjs`（7 子用例） | 缺正文/纯空白正文/非空附件 ref/缺 revision 各：accept 提交 1、injection_blocked 报告 1、模型启动 0、阻塞状态不回滚、重复投递不再次 accept；信号与 accept 模式不符：accept 提交 1、injection_blocked 1、模型 0；accept 前失败：同号请求重试 3 次、提交 0、accept_blocked 报告 1（报告重试同号成功 1）；提交后丢响应 1 次：同号重试命中已提交结果（replay 1）、提交仍 1、模型 1；连续丢响应 3 次：提交 1（不回滚）、accept 调用 3 同号、injection 放行 0、accept_blocked 1、重复投递不再 accept；提交前丢请求 1 次：重试成功，提交 1、模型 1；report 响应丢失：同号重试成功、reports 去重为 1。 |
| W04 重入 | 离线通过（模拟）：`w01_w04.test.mjs` | 同 D1 两路并发 dispatch：仅 1 个信号入队、1 次 accept 提交、1 次模型启动；重复 Dispatch 返回同 prompt_id；同 dispatch 变 mode → `CONFLICT`；同请求号改内容（直接向 Relay 重放 accept 同 request_id 换 dispatch）→ `CONFLICT`，原提交/原 accept 结果不被覆盖，同号同内容重放返回首份材料；完成后伪造同号信号 re-delivery → 0 accept/模型不变；宿主重启后本地绑定与占用保留、重复 Dispatch 同 prompt_id、重放伪造信号 reject、模型 0、accept 提交仍 1；关闭会话后冷证据仍取回原回执且 0 新模型。 |
| W05 原会话收件 | 离线通过（模拟）：`w05_w08.test.mjs` + `unit.test.mjs` | A 先有同文无关回合，再投递目标回合（turn_id=2）；流式帧 `STREAM_INTERMEDIATE_SENTINEL` 发送但证据不含；B 并发普通回合返回相同文本不影响；A 后续无关回合同文不影响；证据只取目标回合最终原答（首尾空白/换行保留）。工具多步回合取最后一条 assistant/message 最终文本，中间工具文本不交卷。同回合人类 steering 2 步后证据 observation=completed、terminal 缺失、collection_blocked=true、reason=mixed_input（不交卷）。Go 测试验证 Submit 的 TurnEvidence/Receipt 字段一致且原答空白保留。 |
| W06 忙碌 | 离线通过（模拟）：`w05_w08.test.mjs`（5 子用例） | 初始忙：Inspect=busy，Dispatch=`WORKER_BUSY`，accept 0，原回合结束后模型仍 1（无迟发），无信号入队；待处理 inbox 上下文/维护中：均 `WORKER_BUSY`，0 accept/0 模型/0 入队；发出瞬间已转忙：`WORKER_BUSY`、模型 1 仅为原回合、0 accept；未加载会话：Inspect=missing（非 idle）、存储会话 verify 成功、Dispatch=`WORKER_BUSY`、未创建/恢复 Agent、模型 0、accept 0；审批等待：Inspect=approval，用户释放后回到 idle。 |
| W07 恢复 | 离线通过（模拟）：`w05_w08.test.mjs` + Go `collect_test.go` / `adapter_test.go` | 插件：hold driver 下 Dispatch 已受理（模型 0、accept 0、持久 inbox 1 条），重启后打开会话 wake 继续：模型 1、accept 提交 1、重复 Dispatch 同 prompt_id 不重复 accept/模型；日志截断后 evidence=unknown、collection_blocked=true、无 terminal、不重新打开 Agent、模型保持 1。Go：Submit 失败 2 次后第 3 次成功，3 次同 request_id 同内容；Adapter 重建后同 delivery 复用同 Submit 请求号；报告失败与 Verify 成功顺序调换仍同号补交；两个独立离线段 request_id 不同，同段跨重启同号；显式离线后停止轮询。 |
| W08 续做 | 离线通过（模拟）：`w05_w08.test.mjs`（3 子用例） | D1 模型 1/accept 1；D2 resume（同 binding/session/前序 D1）：新 prompt_id、accept 提交 2、模型 2，模型输入仅为续做指令 `请继续完成之前的任务。`，不含原 `ORIGINAL_MATERIAL_SENTINEL`；原 user/message 材料仍只有 1 份；D1 与 D2 各自证据完整（D2 mode=resume，D1 mode=dispatch），accept request_id 不同；重复 resume D2 同 prompt_id 不再 accept/模型；D2 换前序或换 mode → `CONFLICT`；忙时 D3 resume → `WORKER_BUSY`，accept 提交仍 2、D3 仍 pending；resume 信号收到带材料的非 resume 响应 → injection_blocked 报告 1、accept 提交 1、模型 0。 |
| W09 异常 | 离线通过（模拟）：`w09_w10.test.mjs`（2 用例）+ Go `collect_test.go` / `adapter_test.go` | 插件：accept 后注入失败并报告持续不可用：待补报告持久化 pending，期间 evidence=stopped/无 terminal（核实先于报告成功）；重启插件且 Relay 恢复后补报成功 1 条，多次报告尝试同 request_id，reports 去重 1；重复投递该阻塞单不再新增报告、模型 0；两个独立阻塞投递 D1/D2 各 1 条 injection_blocked、accept 提交 2、模型 0。Go：两段独立离线（lease instance A/B）各产生 1 条 host_offline 且 request_id 不同；同段跨 Adapter 重启同号；同段重试/再次 Recover 不重复报告；Approval 报告失败重试 2 次同号成功；永久 Submit 失败只提交 1 次并报 1 条 collection_blocked；显式离线报告不因随后核实成功丢失。 |
| W10 生命周期 | 离线通过（模拟）：`w09_w10.test.mjs`（3 用例）+ `security.test.mjs` + `packaging.test.mjs` + Go 日志测试 | 绑定/完成一次后：state 0600、stateDir 0700、lease/socket 0600；state 与日志均不含绑定码/正文/原答哨兵。同进程重复加载同 hostSocket 被拒绝（仍 1 个 pre-step 监听/1 个 command）。卸载：lease=stopped、socket 删除且连接失败、listeners=0、commands=0、普通聊天模型 +1；重载：仅 1 入口、绑定保留、host_id 稳定、D1 同 prompt_id 不重复 accept、D2 新单只 accept 1 次（累计 2）、哨兵仍不泄漏。状态损坏：加载拒绝且原文件不变、无监听/命令/socket、普通聊天正常（+1）。卸载删除自有 state/lease/socket 后重装：`host_id` 确定性不变、绑定为空、原生会话历史保留、无自动 bind/模型。Go：日志不含原答哨兵；严格畸形帧/重复字段/未知字段/截断/超ID拒绝；协议/安全测试通过。 |

## 额外离线测试与失败证据

- 插件测试：`53 passed / 0 failed`（`npm test`，Node test 计父子用例；含 unit、bind 首绑/丢包/重载、W01–W10、安全、打包）。Go Adapter：`go test -count=1 ./internal/adapter/dsh` 全部通过（约 0.65s），含 14 个严格协议子用例、显式/非显式离线、死/活 PID/损坏 lease、Dispatch/Resume/Recover、REPLIED/ERROR/INTERRUPTED、混合输入、Submit/Report 重试与去重、两段离线、重启请求号稳定、Close 取消、日志脱敏。独立复验脚本 `recheck.sh`：node/pack/full/vet/race/joint/probe 七项退出码均为 0。
- 基线：`go test -count=1 ./internal/contract ./tests/rl107/fixtures` 通过；`shasum -a 256 -c .../SHA256SUMS` 14 项全部 OK。
- **失败证据**：无遗留离线测试失败。真实客户端安装/展示、真实会话投递、真实模型启动次数与忙时排队行为未执行，属于**未验证**项；不以离线通过宣称真实通过。附件不可验证与维护期 Inspect 窗口为已知能力缺口，已在 README/CAPABILITY 记录。

## 能力缺口与未支持项

1. 非空 `attachment_refs` 在 DSH v1 中不可验证内容：一律阻断 `injection_blocked`，零模型启动（**不支持/阻断**）。
2. 未加载会话不自动 resume：Inspect `missing`、Dispatch `WORKER_BUSY`（**按契约不支持隐藏会话**）。
3. 显式离线依赖插件 lease（`stopped` 或死 PID）；无 lease/活 PID 的 IPC 断开按 `UNAVAILABLE`（**按契约不冒充离线**）。
4. DSH `runMaintenance` 期间 `Agent.status` 仍为 idle：Dispatch/Resume 原子门安全拒绝；独立 Inspect 极短窗口可能报 idle（**残留精度缺口，安全路径已兜底，待真实宿主验证**）。
5. 远程执行主机会话拒绝绑定（**不支持**）。
6. 真实客户端安装与展示、真实模型启动计数/排队、Core 角色固定跨重装与提醒去重由集成方/统一冒烟验收（**未验证**）。

## 通信子进程装配

- **终端标识**：`dsh`；插件目录 `plugins/dsh/`（bundle 包名 `squid-relay-dsh`，入口 `./index.js`，`engines.dsh: ^0.4.1-alpha.1`）；Go 包 `github.com/lvxinrong/squid-relay/internal/adapter/dsh`。
- **配置来源**：插件行 `config`（默认 `pluginSocket=~/.squid-relay/run/dsh.sock`、`hostSocket=~/.squid-relay/run/dsh-host.sock`、`stateDir=$DSH_PROFILE_DIR/squid-relay-dsh` 或 `~/.dsh/squid-relay-dsh`）；Go `dsh.Config.SocketPath` 必须等于插件 `hostSocket`；`Collector` 必须是能把 `Submit/Report` 经通信子进程 IPC 交给 Core 并在持久确认后返回 nil 的适配器。当前内置装配连接一个本机实例。
- **入口地址/连接**：插件作为客户端连接 Relay 插件入口 UDS `pluginSocket`（4 字节大端长度帧，外层 `{session,request}`，仅 bind/accept/read/report）；插件作为服务端监听 `hostSocket`（4 字节大端长度帧，maxFrameBytes 默认 1 MiB，协议见 docs/HOST-PROTOCOL.md）；Go Adapter 以 `dsh.New(Config{SocketPath, Collector})` 构造。
- **路由所需绑定信息**：Go Adapter 需要 `binding_id → {terminal_type=dsh, host_id, project, session_id}` 映射；先 `Verify`/`Inspect` 或 `RememberBinding` 恢复映射后再对未决 `Recover`；缺少映射返回 `FORBIDDEN` 保持未决，不得遍历其他 Adapter 试投。
- **Host 离线语义**：`Verify` 在 lease 明示 stopped/死 PID 时返回 `errors.Is(err, dsh.ErrHostOffline)`（集成方映射为 Core 的离线语义）；非显式 IPC 错误返回 `UNAVAILABLE`。`Inspect` 显式离线返回 `c.Offline, nil`，非显式返回错误 `UNAVAILABLE`。`Recover` 显式离线返回 `Observation{offline}` 并异步补报 `host_offline`。
- **关闭顺序**：Core/通信子进程 detach 时先停止外发 → 取消旧 link/连接 → `Adapter.Close()`（取消 watcher 与报告重试并等待退出）→ 插件停用/卸载先清理自己的计时器/监听/命令/在途请求，关闭 host socket、写 lease stopped、删除 socket，保留 `state.json`；删除状态不能代替 Core 撤权，不可清空状态强行启动。
- [终端装配](../../cmd/relay/dsh.go) 同时提供插件入口和 Collector。监听意外退出时按原投递报告收件受阻，公共连接重建时由 Core 核实未决任务。
