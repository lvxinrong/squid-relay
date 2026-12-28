# RL-005 · 一位员工 Proxy 断线，另一位继续

这个阶段验证的是**断线后还能从进程之外查清事实**：A 已交付并进入下一次等待后，只停止核对过归属的 Proxy A；A 的交付保持待验收、后续信保持未决；B 在原会话继续完成新任务。工作状态和连接状态由只读状态工具分开显示。

## 文件

| 文件 | 作用 |
| --- | --- |
| `recovery.mjs` | 只读重开持久化信箱/报告/回执/等待/Proxy 事件，对恢复场景给出「已知、未知、需人工决定」；自动动作为空。 |
| `status.mjs` | 只读状态 CLI：顶层分开 `work` 与 `connection`，不写文件、不发信、不推断 DSH 会话状态。 |
| `trial-supervisor.mjs` | 脚本上级/外部故障观测者：写绑定、核验交付、记录外部退出时间与最后确认动作，只对归属全部核验通过的 Proxy A 发信号；保存 A 后续信和 B 新任务，调用独立状态进程重开记录。 |
| `trial.mjs` | 真实双会话故障演练启动器：隔离 `DSH_HOME`、两客户端并行启动、一次初始提示、有限条件与调用上限；证据完成后显式清理本轮进程。 |
| `offline-fake-fault.mjs` | 真实主管 + 两个真实本地 Proxy + 假 MCP 员工（无 DSH）的离线故障集成。 |
| `offline-test.mjs`、`offline-scenarios.mjs`、`fixtures.mjs` | 6 项离线单元测试和四类恢复场景的文件夹具报告。 |
| `export-evidence.mjs` | 脱敏并独立核对真实证据：35 项检查、归属、退出、未决信、B 续作、8 个只读重开进程等。 |

## 状态入口（只读）

```sh
node rl005/status.mjs --root <RUN_ROOT>
node rl005/status.mjs --root <RUN_ROOT> --employee a --json > status.json
```

`work` 列出每任务的交付、验收状态（`acceptance`）和未决信；`connection` 列出 Proxy 状态、记录的外部观测、DSH 进程存在性、`sessionRecovery: "unknown"`。`status.mjs` 不写文件，不启动或重启进程，不自动验收。`supervisor.mjs` 的 `records_reopened_read_only` 事件里 `writesPerformed: true` 是“所有读取进程都确认没有写入”的断言结果；权威字段是每个状态文件的 `reader.writesPerformed: false`（见本板 RL-005 证据 README）。

## 离线回归（不启动 DSH、不读真实凭据）

```sh
cd mvp
node --test --test-reporter=tap rl005/offline-test.mjs
node rl005/offline-scenarios.mjs /tmp/squid-relay-new/recovery-scenarios
node rl005/offline-fake-fault.mjs /tmp/squid-relay-new/offline-fake-fault
node rl005/status.mjs --root /tmp/squid-relay-new/offline-fake-fault
```

四类场景：提交重试（同编号两次写入仍各 1 份）、交付写入与通知之间中断（有报告无回执）、取信后未确认（Proxy 已消费但无 `tool_return`）、员工从未进入等待（信件未消费）。每类只给已查记录、尚不能判定的事实和需人工决定的操作；没有自动重投、补写或验收。

## 唯一一次真实断线演练（已执行）

```sh
node rl005/trial.mjs --root /tmp/squid-relay-new/run-rl005-real-001 \
  --task-id RL-005-R1 --condition-timeout-seconds 90 \
  --client-timeout-seconds 180 --max-tool-calls 25 --max-receive-calls 8
node rl005/export-evidence.mjs --root /tmp/squid-relay-new/run-rl005-real-001 \
  --out-dir /tmp/squid-relay-new/export
```

实际：A 完成第一轮并进入 `receiveIndex=2` 等待后，只停 Proxy A（PID/命令行/工作目录/父子关系/启动事件全部核对）；A 第一轮 1 报告 + 1 回执保持 `acceptance: pending`，A2 后续信未决；B 在同一会话接收新的 `RL-005-B2` 任务并交付 2 份报告/2 份回执；没有自动重启、重连、重派或代批，没有发任何收工信。脱敏证据和 35 项独立检查在本板 `evidence/RL-005/r1/`。

## 边界

- 只验证本机 DSH headless 的两个会话和一个 `SIGTERM` 故障；未验证网络/主机/磁盘故障、GUI、其他客户端或自动恢复。
- Proxy A 退出时，外部立即观测到 DSH A 仍存活；随后 DSH A 因 `MCP connection closed` 工具错误自行退出。两者是分别观测到的独立事件，**不能从 Proxy 退出推断 DSH 会话退出**；会话恢复状态始终为 `unknown`，未尝试重启/重连。
- 程序路由/绑定校验是应用层隔离，不是 OS 文件权限隔离。
