# squid-relay · RL-001 至 RL-007 最小原型

这是从第一轮可行性验证继续到双员工、断线可观测性、黑板试用区与老墨亲自带班入口的最小实现，不是一个完整信箱或服务。

> RL-002 的“两封信、两次读板、两次回执”增量实现与离线测试见 [`rl002/README.md`](rl002/README.md)。RL-001 的四个脚本保持不变。

> RL-003 的“连续三轮工作、收工决定、离线未决信”增量实现见 [`rl003/README.md`](rl003/README.md)。RL-001 与 RL-002 的脚本和证据入口保持不变。

> RL-004 的“两个工位、前置修复、并行会话”见 [`rl004/README.md`](rl004/README.md)；RL-005 的“只停 Proxy A、B 继续、工作/连接分开”见 [`rl005/README.md`](rl005/README.md)；RL-006 的“独立黑板试用区、两版排查卡与脚本演练”见 [`rl006/README.md`](rl006/README.md)。真实上级验收仍以黑板为准。

> RL-007 的“动态轮次绑定、老墨独立入口、单 DSH 控制器、脱敏收集与离线复验”见 [`rl007/README.md`](rl007/README.md)。本轮准备阶段没有启动真实 DSH、没有读取或复制凭据；真实试用、逐轮决定与验收由老墨亲自执行。RL-001 至 RL-006 的旧单测、假员工集成与本板复核入口保留。

## RL-004 至 RL-006 · 本批入口

离线回归不启动真实 DSH、不读取真实凭据：

```sh
cd mvp
npm ci
npm run rl002:offline-test
npm run rl003:offline-test
npm run rl004:offline-test
npm run rl004:offline-fix-proxy
npm run rl004:offline-fix-save
npm run rl004:offline-fake
npm run rl005:offline-test
npm run rl005:offline-scenarios
npm run rl005:offline-fake
npm run rl006:offline-test
node rl006/offline-fake-employee.mjs /tmp/squid-relay-new/rl006-fake <BOARD>/evidence
```

真实运行入口（各自需要全新空目录；每轮只有一次真实记录，已完成，不要覆盖旧证据）：

- `rl004/trial.mjs` → `evidence/RL-004/r1/real/`：同一模型两个 DSH 会话，四份结果、交错投递与收工。
- `rl005/trial.mjs` → `evidence/RL-005/r1/real/`：只停经归属核验的 Proxy A，A 交付待验收、B 继续；随后用 `rl005/status.mjs` 只读重开。
- `rl006/trial.mjs` → `evidence/RL-006/r1/run/` 与 `evidence/RL-006/r1/pilot/`：真实 DSH 员工在独立试用区交初稿、读修订信交第二版、按演练指令收工。`evidence/RL-006/r1/pilot/README.md` 有供院长/老墨查信、看证据、发决定的本地入口说明。

## RL-007 · 老墨亲自带班入口

本批新增 `rl007/`，并修改共享的 `rl003/relay-core.mjs`、`rl003/proxy.mjs`：

- 任务绑定支持 `version: 2`：初始可没有已授权轮次与收工绑定；只有老墨明确发出 `dispatch`/`revise`/`finish` 后，下一轮或当前轮收工才被授权。`version: 1` 旧约束、收件人/任务/轮次/材料/决定校验与旧用例保留。
- Proxy 在员工已经进入的长 `receive` 等待中重读 `task-bindings.json`；老墨在等待期间明确写下的新绑定会在同一调用内生效，并记录 `bindings_reloaded`。
- `rl007/study.mjs` 是老墨唯一入口：`preflight`、`init-session`、`start`、`status`、`show`、`dispatch`、`wait`、`revise`、`finish`、`hold`、`decisions`、`collect`、`cleanup` 等。它只显式传递、等待、结构校验、记录和清理，不自动决定、不代签、不把超时当通过。
- `rl007/decisions.mjs` 把每次上级决定写成带信号编号、决定人、理由、证据、被审版本与发信引用的记录；同参重放不重复生效，冲突/过期/错误引用拒绝并写入 `rejections.jsonl`。
- `rl007/offline/` 用**真实本地 Proxy + 模拟 MCP 员工 + 真实入口命令**跑初稿通过、具体返工后通过、挂起三支及旧决定重放、相反决定、错材料/回执、只改板面、等待超时等负例。模拟上级只存在于离线目录。

离线回归（不需要 DSH、不读凭据；集成测试需先安装依赖）：

```sh
cd mvp
npm ci
npm run rl007:offline-test
npm run rl007:offline-drill -- --root /tmp/squid-relay-rl007-offline-001
npm run rl007:offline-controller-smoke -- --root /tmp/squid-relay-rl007-controller-001
```

`rl007:offline-controller-smoke` 只使用 `rl007/offline/fake-dsh.mjs`（安装版本 `0.0.0-offline-fake-not-deepseek-harness`）和假凭据占位文件测试控制器生命周期，不启动真实 DSH，不读取或复制真实凭据，也不生成任何真实决定。

真实接班入口、试验目录、等待窗口与调用上限、授权与清理说明见 [`rl007/README.md`](rl007/README.md)；本阶段交接报告在黑板 `evidence/RL-007/r1/README.md` 与根 `report.md`。真实试用板在黑板 `evidence/RL-007/r1/real-board/`，本阶段保持为空任务。**真实 DSH 未启动，等待老墨。**

## 组成

| 文件 | 作用 |
| --- | --- |
| `proxy.mjs` | 独立 MCP stdio Proxy，只暴露一个长等待工具 `receive()`。调用进入等待后写 `runtime/proxy-waiting.json`；信到后只返回信封的 `taskId`、`round`、`material` 三个字段。Proxy 不读黑板、不生成回执。 |
| `messenger.mjs` | 独立的纯程序信使，不调用模型。看到 Proxy 确认等待后开始计时；满规定时长才生成新随机标记，写入新版任务单 `blackboard/task.v2.md`，再写只含任务号、轮次和材料引用的信封；最后只核对员工写的回执头，不替员工读板或生成回执。 |
| `trial.mjs` | 试验启动器。准备一块全新的临时黑板，先拉起信使，再用隔离的 `DSH_HOME` 启动一个真实 DeepSeek Harness `headless` 会话加载 MCP 工具。它只向会话发一次初始任务，不写回执。 |
| `export-evidence.mjs` | 把一次运行脱敏成可复核证据：合并时间线、保留 DSH 生命周期与工具事件、去掉原始会话 ID、不复制对话正文和凭据。 |

依据任务单，本轮只验证一次等待，不实现持久化队列、状态机、多员工、自动重连、Runner 或其他工程集成。

## 环境

- macOS，本机已安装 DeepSeek Harness Desktop，且本机登录态可调用模型；
- `DSH_NODE_EXECUTABLE`、`DSH_INSTALL_DIR` 指向运行中的 DSH 安装（DSH shell 中已提供）；
- Node.js 20 或更高版本；
- `mvp/` 下执行 `npm install`，安装锁定版本的 `@modelcontextprotocol/server@2.2.0`。

隔离启动会：

1. 在本次专用临时目录下创建独立的 `dsh-home`、`sessions` 与 profile，不写全局 profile；
2. 只在临时目录设置 `--patch` overlay，启用账户模型路由与 MCP server；
3. 将现有本机凭据存储复制为 `private/.credentials.yaml`（权限 600）供该隔离会话使用，客户端退出后删除该副本；
4. 不读写现有工作会话，不修改全局配置。

## 复跑

每次使用一个全新的运行目录；已存在的目录会被拒绝。

### 1. 短时接线模拟（不计入 RL-001 结论）

```sh
cd /Users/lv/lv_repo/squid-relay/mvp
npm install
node trial.mjs \
  --mode simulation \
  --run-dir /tmp/squid-relay-rl001-r1/runs/sim-new \
  --wait-seconds 15 \
  --round 1
```

### 2. 真实等待实测

```sh
cd /Users/lv/lv_repo/squid-relay/mvp
node trial.mjs \
  --mode real \
  --run-dir /tmp/squid-relay-rl001-r1/runs/real-new \
  --wait-seconds 600 \
  --round 1 \
  --task-id RL-001-R1
```

`trial.mjs` 会一直等待子进程结束，真实运行约 10 分钟。请从一个专门的临时目录执行；不要在已有证据目录上复跑。

### 3. 导出脱敏证据

```sh
node export-evidence.mjs \
  --run-dir /tmp/squid-relay-rl001-r1/runs/real-new \
  --out-dir /path/to/evidence/RL-001/r2
```

## 时间线判读

一次成功运行应能依次看到：

1. `messenger_armed` 早于 `client_spawned`；
2. Proxy 的 `wait_started` 是必等时长的计时起点；
3. `board_v2_written`、`letter_sent` 在 `wait_started` 后至少 600 秒（真实模式）；
4. `tool_return` 与 DSH 的 `mcp__relay__receive` 工具结果在投信后出现；
5. 同一个 DSH 会话随后调用 `read` 读取 `blackboard/task.v2.md`，再调用 `write` 写 `mailbox/outbox/receipt-001.json`；
6. 信使的 `receipt_verified` 与员工回执字段相符。

`export-evidence.mjs` 会把这些判据写进 `verification.json`。模拟运行的结论会标为 `simulation-only`，不会当作真实 600 秒实测通过。

## 边界

- 本轮客户端是本机 DSH 的 `headless` 一次性会话（隔离 `DSH_HOME`），不是桌面窗口；MCP 工具调用本身让会话在这 600 秒里保持存活。
- 不验证宿主休眠、GUI 重载、Proxy/客户端崩溃恢复、未决信件重投或多员工接入。
- 只保留脱敏证据；原始 DSH 会话日志、凭据副本和临时运行目录在收尾时清理。
