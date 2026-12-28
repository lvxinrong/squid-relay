# RL-006 · 在 Relay 自己的黑板上试用

用一名真实 DSH 员工在独立试用区完成一张《DSH 值班与断线排查卡》：读 RL-004/005 脱敏汇总，交初稿；脚本演练上级按预设结构规则核对并发一次修订要求；员工读新信交第二版，再按演练收工决定结束。真实上级验收仍待院长/老墨。

## 文件与角色

| 文件 | 作用 |
| --- | --- |
| `config.mjs` | 任务/信件编号与明确标注的脚本演练标签。 |
| `rules.mjs` | 预设结构规则：一页卡四节、第二版增加证据出处、引用 B 仍能工作的本地证据；不做真实质量判断。 |
| `messenger.mjs` | 纯信使：最小信封校验、`pilot/inbox` 原子保存、同编号去重/冲突、记录发送者标签；不导入规则、不判断报告、不自行决定。 |
| `prepare-pilot.mjs` | 在指定试用区建立 `task.md`、`evidence/` 本地摘录、`board-note.md`、README；不覆盖已有报告或信件。 |
| `trial-supervisor.mjs` | 脚本演练上级/独立复核：写脚本复核文件与 `decisions-log.jsonl`；在初稿交付并等待后只改 `board-note.md` 做 5 秒探针；发一次修订和一次演练收工。 |
| `trial.mjs` | 真实单 DSH 启动器：真实独立 `DSH_HOME`、`inbox/outbox` 与真实本地 Proxy，一次初始提示。 |
| `pilot-cli.mjs` | 给院长/老墨的复用入口：只读查状态/信/证据；显式人工发送工作信或收工决定。 |
| `export-evidence.mjs` | 核对并脱敏导出运行证据；24 项检查。 |
| `offline-test.mjs`、`offline-fixtures.mjs`、`offline-fake-employee.mjs` | 6 项单元测试、确定性卡片夹具、真实 Proxy + 假 MCP 员工的端到端离线流程（不启动 DSH）。 |

## 独立试用区

真实试用区位于本板 `evidence/RL-006/r1/pilot/`，有 `task.md`、`report.md`、`report-v2.md`、`review-v1.md`、`review.md`、`evidence/`、`inbox/`、`outbox/`，以及 `messenger-log.jsonl`、`decisions-log.jsonl`、`board-note.md`。`review-v1.md`/`review.md` 都写明是脚本演练，不是老墨/院长的真实验收；真正验收在本板正式 `review.md`。

## 本地入口（不启动员工/Proxy）

```sh
node mvp/rl006/pilot-cli.mjs status --pilot <PILOT> --state <STATE>
node mvp/rl006/pilot-cli.mjs letters --pilot <PILOT> --state <STATE>
node mvp/rl006/pilot-cli.mjs show --pilot <PILOT> report-v2.md
node mvp/rl006/pilot-cli.mjs evidence --pilot <PILOT>
# 人工发送必须写明 by；工具不判断质量、不自动批准/返工/挂起，也不启动进程
node mvp/rl006/pilot-cli.mjs send-work --pilot <PILOT> --task-id <TASK> --round <N> --letter-id <ID> --material <REL> --recipient employee-rl006 --by "<name or role>"
node mvp/rl006/pilot-cli.mjs send-finish --pilot <PILOT> --task-id <TASK> --round <N> --letter-id <ID> --material <REL> --decision "<text>" --recipient employee-rl006 --by "<name or role>"
```

`<STATE>` 可用本板 `evidence/RL-006/r1/run/proxy-runtime`（真实运行的脱敏持久化状态）；不传时默认找 `<PILOT>/../run/proxy-runtime`。员工已按演练结束；以后人工 `send-*` 只会把信留在 `inbox/`，保持未决，是否重新接入由人决定。

## 离线测试（不启动真实 DSH/不读凭据）

```sh
cd mvp
node --test --test-reporter=tap rl006/offline-test.mjs
node rl006/prepare-pilot.mjs --pilot /tmp/squid-relay-new/pilot \
  --evidence-root <BOARD>/evidence
node rl006/offline-fake-employee.mjs /tmp/squid-relay-new/fake \
  <BOARD>/evidence
```

离线假流程使用真实本地 Proxy 与真实脚本主管，但员工是假 MCP 进程：三封信 L001/L002/L003、只改板面探针、两版/两回执/收工确认、CLI 只读检查，全部通过；`realDshStarted=false`、`credentialsRead=false`。发送入口只在临时假试用区冒烟过，没有改动真实试用区。

## 唯一一次真实试用（已执行）

```sh
node rl006/prepare-pilot.mjs --pilot <NEW_PILOT> --evidence-root <EVIDENCE_ROOT>
node rl006/trial.mjs --pilot <NEW_PILOT> --run-dir <NEW_TMP> \
  --condition-timeout-seconds 180 --client-timeout-seconds 240 \
  --max-tool-calls 30 --max-receive-calls 8 --board-probe-seconds 5
node rl006/export-evidence.mjs --pilot <NEW_PILOT> --run-dir <NEW_TMP> \
  --out-dir <EVIDENCE_DIR>/run
```

只在一个全新试用区与全新临时根运行。实际 DSH headless `0.4.0-alpha.2`、`deepseek-flash`，26 次工具调用、3 次取信、一个会话、一次初始提示、无人工补发；三封信逐条可追溯。初稿四节齐全且 1558 字符，但缺 H1 标题（预设 `hasTitle` 未通过）；`review-v1.md` 记录未通过项并发唯一一次修订要求（补证据出处、B 仍能工作的引用）。第二版 2279 字符、17 项预设检查全过，补上标题与出处。只改 `board-note.md` 的 5 秒探针期间 DSH 工具调用 15→15、Proxy 等待调用/报告/outbox 均未变；随后才发修订信。

24 项独立检查与脱敏证据见本板 `evidence/RL-006/r1/run/`，试用区见 `evidence/RL-006/r1/pilot/`。**真实上级验收尚待院长/老墨；正式多项目接入留待院长决定。**
