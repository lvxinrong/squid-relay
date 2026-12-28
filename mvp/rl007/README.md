# RL-007 · 老墨亲自带班入口

**准备阶段已完成；真实 DSH 尚未启动。DeepSeek 没有读取或复制凭据内容，也没有开始真实倒计时、发送真实任务或预填老墨决定。**

本目录提供老墨独立启动和操作**单个** DSH headless 员工的入口。真实试用板、决定目录、运行证据与离线演练都在黑板：

```text
/Users/lv/codex-workspace/blackboard/deepseek-relay/evidence/RL-007/r1/
```

工程入口在：

```text
/Users/lv/lv_repo/squid-relay/mvp/
```

## 1. 本批改动与保留

| 文件 | 作用 |
| --- | --- |
| `../rl003/relay-core.mjs` | 任务绑定增加 `version: 2`：初始可以没有工作轮与 `finish`；之后每一轮或当前轮收工都必须有明确的 `dispatch`/`revise`/`finish`。收件人、任务、轮次、材料、决定与收工绑定校验仍保留，`version: 1` 行为不变。 |
| `../rl003/proxy.mjs` | 每次选择投递前（含已进入长 `receive` 的等待循环内）重读绑定。老墨在员工等待期间用 CLI 更新绑定后，同一长等待内即可收到新信，并写 `bindings_reloaded`。 |
| `decisions.mjs` | 显式决定引擎：决定记录、信号编号、决定人、理由、证据、被审版本、发信引用；重放、冲突、过期/错误引用拒绝并留痕。 |
| `protocol.mjs` | 初始提示只含协议；不含任务、材料、固定轮数、答案或任何决定结果。 |
| `store.mjs` | 会话初始化、路径与限制、真实/离线身份区分。真实入口不可设置模拟模式。 |
| `session-controller.mjs` | 只在老墨显式 `start` 后运行：单 DSH headless、隔离 `DSH_HOME`、一次初始提示、总时限、调用上限、挂起停止、退出记录、凭据副本删除。 |
| `study.mjs` | 老墨唯一命令入口；无自动决定、无自动重试、无自动改绑。 |
| `collect.mjs` | 脱敏证据与结构审计；不代替老墨写验收。 |
| `offline/` | 单元测试、模拟 MCP 员工、离线演练驱动；全部只写离线目录。 |

RL-001 至 RL-006 的脚本、旧单测、假员工集成和本板复核入口保留。旧绑定版本与旧状态仍可用。

## 2. 开始前：路径与依赖

```sh
RELAY=/Users/lv/lv_repo/squid-relay
R1=/Users/lv/codex-workspace/blackboard/deepseek-relay/evidence/RL-007/r1
LIVE=/tmp/squid-relay-rl007-live-001
BOARD="$R1/real-board"
cd "$RELAY/mvp"
```

依赖应已由准备阶段安装（`mvp/node_modules`）；若已清理，先执行 `npm ci`。Node 20 或更高版本可用。只有真实 `start` 需要 DSH 安装；`preflight` 会以只读方式探测 DSH 安装包版本（Electron 只执行读 `package.json` 的 `-e`，不是 DSH 会话）。

真实启动不依赖当前开发会话独有环境：即使 `DSH_NODE_EXECUTABLE`、`DSH_INSTALL_DIR` 未设置，也会回退到标准
`/Applications/DeepSeek Harness.app` 路径。`start` 使用的凭据源默认是本机 `~/.dsh/.credentials.yaml`（或 `DSH_CREDENTIALS_SOURCE`）；必须使用已有授权，不新建账号、不改全局配置。

## 3. 接班顺序

### 3.1 只读预检

```sh
node rl007/study.mjs preflight \
  --board "$BOARD" \
  --live "$LIVE"
```

预期：`ok:true`、`readyForInit:true`、`blockers:[]`。它只读：不创建 live、不启动 DSH、不读取/复制凭据内容、不开始倒计时。若 `blockers` 非空，按报告停下，不要启动。

### 3.2 初始化会话（仍不启动）

```sh
node rl007/study.mjs init-session --board "$BOARD" --live "$LIVE"
```

默认限制：总 1800 秒、单次等信 600 秒、最多 100 次工具调用、最多 30 次取信、CLI `wait` 默认等回执 300 秒。可用 `--session-seconds`、`--receive-wait-seconds`、`--max-tool-calls`、`--max-receive-calls`、`--wait-receipt-seconds` 调小，但会话总时长不能超过 1800 秒、单次等信不能超过 600 秒。`preflight`/报告给出各层上限。

初始化的前提：`$LIVE` 尚不存在（或为空），真实板 `reports/`、`reviews/`、`inbox/`、`outbox/` 为空，`decisions/` 无旧决定。初始化只写会话配置与空绑定，`phase` 为 `prepared`，**不复制凭据、不启动 DSH、不开始倒计时**。真实入口没有 `--simulation`。

### 3.3 显式启动一个 DSH 员工

默认（后台控制器，命令在就绪后返回）：

```sh
node rl007/study.mjs start --live "$LIVE"
```

它等待到 DSH 运行且 Proxy 确实进入 `receive` 等待后输出 JSON（`ready:true`），默认最多等 120 秒（`--ready-timeout-seconds`）。此时**还没有任何任务内容**；初始提示只有协议。

**如果执行器会在命令结束后收回后台子进程**，后台控制器会被一并终止。此时改用前台控制器，把下面命令放在一个不会关闭的终端或持久后台任务里：

```sh
node rl007/study.mjs start --live "$LIVE" --foreground
```

前台方式会占用这个终端直到会话结束（被停止或达到总时限）；请保持终端/任务不关闭、不被超时回收，另开终端或用其它工具调用执行 `status`、`dispatch`、`wait`、`revise`、`finish`、`hold`、`collect`、`cleanup`。前台控制器收到 Ctrl+C/信号时会停止本次员工、清理凭据副本并记录 `controller_signal`，不会把停止当作通过。后台方式同样要求控制器进程存活；启动后仍应以 `status` 的 `controllerAlive` 为准。

### 3.4 确认就绪与剩余时间

```sh
node rl007/study.mjs status --live "$LIVE"
node rl007/study.mjs status --live "$LIVE" --json
```

只读。看 `phase`、`remainingSeconds`、`ready.employeeWaitingNow`、`ready.forDispatch`、调用计数、当前授权轮次、最新交付是否完整、信件与 close-ack、凭据副本是否存在。`start` 已确认就绪；在员工再次等信前不要 `dispatch`。

### 3.5 老墨写任务并通过工作信派发

就绪后，老墨本人写 `$BOARD/materials/` 下的任务材料（可引用 `$BOARD/evidence/` 的脱敏材料），再显式派发。示例中的文件与决定由老墨实际填写，准备阶段不预置：

```sh
node rl007/study.mjs dispatch --live "$LIVE" \
  --material materials/<老墨写的任务材料>.md \
  --reason "老墨显式派发首轮任务" \
  --evidence materials/<老墨写的任务材料>.md
```

`--material` 必须是板内相对路径且非空。`dispatch` 只在员工正处在 `receive` 等待时允许；脚本不会替老墨看稿、决定或自动发下一轮。输出包含 `signalId`、`letterId`、`decider`（真实入口为 **老墨（Codex 会话）**）。

### 3.6 限时等回执、看原文

```sh
node rl007/study.mjs wait --live "$LIVE" --round 1 --timeout-seconds 300
node rl007/study.mjs show --live "$LIVE" --path reports/report-001.md
node rl007/study.mjs show --live "$LIVE" --path outbox/receipt-001.json
node rl007/study.mjs decisions --live "$LIVE"
```

`wait` 只轮询当前授权轮次；报告与回执齐全且一致时退出码 0（`delivery_complete`），但**不是验收**。等待超时退出码 2，会话已停止/不完整退出码 3，均不发信、不改变决定。`show` 只读板内、`decisions/` 或 `runtime/` 的文件；不会读取 live 原始区或凭据。`list` 可列板内文件。

### 3.7 老墨在当前轮显式作决定

修订（明确发出下一轮具体返工）：

```sh
node rl007/study.mjs revise --live "$LIVE" --round 1 \
  --material reviews/<老墨写的第1轮评语>.md \
  --reason "老墨的具体返工理由" \
  --evidence reports/report-001.md \
  --evidence outbox/receipt-001.json
```

收工（当前已交付轮次直接结束）：

```sh
node rl007/study.mjs finish --live "$LIVE" --round 1 \
  --material reviews/<老墨写的收工材料>.md \
  --decision "老墨本人作出的收工决定" \
  --reason "老墨的收工理由" \
  --evidence reports/report-001.md \
  --evidence outbox/receipt-001.json
```

挂起（可随时提前停止；不需 finish 信）：

```sh
node rl007/study.mjs hold --live "$LIVE" --round 1 \
  --reason "老墨的挂起原因" \
  --evidence reports/report-001.md
```

- `revise`/`finish` 只在**当前已交付轮次**交付完整（报告+回执一致）且无终局时成功。`hold` 允许证据不完整；它记录 `held` 并写停止请求，不生成 finish 信，不伪装通过。没有工作时也可挂起；`hold` 可以不带 `--round`。
- 真实入口没有 `--by`、`--sender`、`--simulation`；发送者固定标记为老墨（Codex 会话），不会冒充院长或真人。
- 每次成功的决定都输出 `signalId`。同参、同信号重放只返回 `duplicate:true`、不再生效；同一信号改内容或其它冲突会以非零退出并留痕。需要重发核对时保留原 `--signal-id` 和原参数。过期轮次、终局后相反决定、不完整交付、错误材料/证据引用都会拒绝并写 `decisions/rejections.jsonl`。
- `finish` 只是老墨的显式收工决定；脚本不代签，也不会凭报告存在、等待超时或进程退出自动宣布通过。老墨仍需在收到员工收工确认后自己核对 close-ack、退出与决定，并在黑板根 `review.md` 写正式结论。
- 任务单的三轮上限仍然保留：最多三个已授权工作轮。第 3 轮交付后 `revise` 会被拒绝（`three_unpassed_requires_hold`），只能由老墨显式 `finish` 或 `hold`；脚本不会自动挂起，也不会自动发出第 4 轮。

### 3.8 等员工收工、核对退出、收集

员工收到匹配的 finish 信后按协议写 `outbox/close-ack.json`、回复并结束。用下面的命令核对：

```sh
node rl007/study.mjs status --live "$LIVE"
node rl007/study.mjs show --live "$LIVE" --path outbox/close-ack.json
node rl007/study.mjs decisions --live "$LIVE"
node rl007/study.mjs log --live "$LIVE" --lines 80
```

只读 `status` 会显示 `phase`、`endReason`、DSH 退出、调用计数、决定与 close-ack。达到总时限、超过调用上限或被挂起时，控制器会停止本次一个员工，并在状态里记录安全停止原因；它不会生成验收决定。若会话是超时/停止而非老墨收工，请在 collect 前用 `hold` 记录真实原因（`hold` 在进程停止后仍可记录），或明确记录未完成。

需要收集时（先保证 controller/DSH/Proxy 已退出；`collect` 会拒绝仍存活的本轮进程）：

```sh
node rl007/study.mjs collect --live "$LIVE"
```

输出在 `$R1/runtime/`：`run-summary.json`、`verification.json`、`timeline.jsonl`、`letters.json`、`deliverables.json`、决定摘要、拒绝记录、脱敏后的 Proxy 状态与事件、时间线等。它不复制凭据、DSH 原始会话、模型正文或工具输入输出。`verification.json` 是**结构审计**，不是老墨验收；失败项与事实都如实保留。

### 3.9 清理

控制器正常退出时自动删除 `$LIVE/private/` 凭据副本。再核对并清理：

```sh
node rl007/study.mjs cleanup --live "$LIVE"
```

默认清理只删除本轮凭据副本、清理已退出的 controller lock，保留 live 原始区（含隔离的 DSH_HOME）供核对。只有在 `collect` 之后，才可明确要求删除临时 live：

```sh
node rl007/study.mjs cleanup --live "$LIVE" --purge-live
```

`--purge-live` 要求：已有收集证据、live 目录名以 `squid-relay-rl007-` 开头、且不在工程或试用板内。它不会删除试用板、`decisions/` 或 `runtime/` 证据。

若本轮仍运行，默认 `cleanup` 拒绝清理；可以先 `hold`，或明确运行：

```sh
node rl007/study.mjs cleanup --live "$LIVE" --stop-owned
```

`--stop-owned` 只对命令行可确认归属的本次 controller/DSH/Proxy 发信号；不能确认就拒绝。它不改变正式验收结论。全部自建进程应已退出；不得用全局 `pkill` 或手工杀无法确认归属的进程。

## 4. 等待窗口与调用上限

| 层 | 默认/上限 | 说明 |
| --- | --- | --- |
| 单个 DSH 会话总时长 | 1800 秒硬上限 | 控制器从启动时刻计时；到点停止本次员工并记录 `session_time_limit`，不会自动验收或发决定。 |
| 单个 MCP `receive` 等待 | 600 秒/次（硬上限） | 依据 RL-001 实测 600 秒窗口；内部 `toolCallTimeoutMs` 设为 660 秒。等待超时后协议让员工再次 `receive`；**真实 DSH 在超时后自动重新等信尚未由本阶段实测**，老墨应看 `status` 是否重新进入等待。 |
| CLI `wait` 默认 | 300 秒 | 只读等待；可用 `--timeout-seconds` 改，受会话剩余时间约束；超时退出码 2。 |
| DSH 工具调用总次数 | 默认 100 | 观察到的 `tool_call` 超过上限即安全停止，记录 `tool_call_limit`；不产生决定。 |
| DSH 取信调用次数 | 默认 30 | Proxy 自己也会拒绝超过上限的取信；控制器同时计数并在超限时安全停止。 |
| 启动就绪等待 | 默认 120 秒 | `start` 在此时间内等 DSH 运行且 Proxy 进入等待；超时只是报告，控制器可能仍在运行，用 `status` 核对。 |
| 挂起检测 | 约 250 毫秒轮询 | 先核对决定记录中确有匹配的显式 `hold`，再停止本次一个员工。 |

任务单建议每次看稿预留至少 10 分钟；真实会话总上限是 30 分钟，两者需要老墨自己取舍。不要在收到报告前预设轮数；如果时间不够，应该按 `hold` 提前安全挂起，而不是把超时当成通过。不同 DSH 客户端/版本的支持窗口未知；本入口按已证实的 600 秒单次等待配置，超出时应减小该值或调整节奏。

## 5. 真实/离线隔离与安全

- `init-session` 永远使用真实模式，没有模拟开关；真实板/真实决定目录与离线演练目录完全分开。离线会话以 `simulation:true` 初始化，决定人固定是“离线模拟上级（非老墨）”，启动入口会拒绝启动模拟会话。
- 真实 `start` 才复制本机已有授权凭据到 `$LIVE/private/.credentials.yaml`（目录 0700、文件 0600）；控制器退出时删除。准备、预检和离线测试没有复制真实凭据。
- DSH 使用隔离 `DSH_HOME`、headless profile、临时 overlay；不读写旧工作会话、不改全局 profile。启动参数使用 `--permission-mode workspace-write` 与 `--approval-policy never`，`reconnect.enabled:false`，只发一次初始协议提示。
- 脚本不自动签发、不自动发送下一轮、不因报告出现而推进、不把超时/断线/退出当验收。断线后不自动重启、不重投、不改绑；已投递、未验收、未决信和连接状态保留在磁盘上。
- 只操作本机已授权的 DSH 账号；不新建账号、不改权限、不操作桌面、不提交/推送/发布。

## 6. 未测与边界

- 准备阶段明确没有启动真实 DSH：真实 DSH headless 启动、实际模型行为、实际 600 秒等待窗口、真实收工确认和 30 分钟硬停止均尚未在这一轮实测；这些由老墨接班验证。控制器生命周期只用下述 fake DSH 夹具做了离线冒烟，不能代替真实 DSH 实测。
- 离线验证使用真实本地 Proxy + 确定性模拟 MCP 员工，不启动模型/DSH；它可以证明通道和结构，不证明真实员工质量或真实客户端自动重新等信。
- 没有验证桌面 GUI、跨客户端/跨机器、网络/主机断线恢复、自动重启、多员工并发或常驻服务；不在本轮范围。
- `collect` 与结构审计已在离线模拟会话上冒烟，会如实标出“缺真实 controller/初始提示”等项；真实 DSH 运行下的收集证据由老墨实际运行产生，准备阶段没有伪造。

## 7. 离线验证入口

```sh
cd "$RELAY/mvp"
npm run rl007:offline-test
npm run rl007:offline-drill -- --root /tmp/squid-relay-rl007-offline-001
npm run rl007:offline-controller-smoke -- --root /tmp/squid-relay-rl007-controller-001
```

- `rl007:offline-test`：纯绑定/协议单测，不需要 DSH、凭据或网络。
- `rl007:offline-drill`：真实本地 Proxy + 模拟 MCP 员工 + 真实 `study.mjs` 命令，覆盖初稿直接通过、具体返工后通过、挂起三支，以及旧决定重放、同轮相反决定、错材料/错回执/缺回执、只改板面、等待超时、等信超时后重新等信。所有会话以 `simulation:true` 创建，决定人固定为离线模拟上级。
- `rl007:offline-controller-smoke`：用 `rl007/offline/fake-dsh.mjs`（安装版本 `0.0.0-offline-fake-not-deepseek-harness`）与一份**假凭据占位文件**运行真实 `init-session`/`start` 和控制器，验证隔离启动、单次协议提示、实际 Proxy 等待、总时限停止、前台控制器、`cleanup --stop-owned`、凭据副本删除与未生成决定。它不是真实 DSH，不读取或复制真实凭据，也不伪造老墨决定。

实际命令、结果、首个失败与修复依据见黑板 `$R1/offline/README.md`；本阶段没有把离线结果写成真实试验结论。
