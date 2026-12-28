# RL-003 第 1 轮 · 连续三轮工作与离线未决信最小原型

在 RL-001/RL-002 的独立 Proxy、纯程序信使、临时黑板和隔离 DSH headless 会话之上增量实现。前两轮脚本和证据入口保持不变。

> RL-004 为此共用的 `relay-core.mjs`、`proxy.mjs`、`messenger.mjs`、`mailbox-io.mjs` 加了按任务绑定校验收工和并发保存的原子去重（修复 RL-003 验收反例）；旧状态、旧回放与 RL-003 证据仍保留。实现说明与回归见 [`../rl004/README.md`](../rl004/README.md)。

> RL-007 在同一个 `relay-core.mjs` 增加 `task-bindings.json` 的 `version: 2` 动态绑定：初始可以没有已授权工作轮与 `finish`，之后只能由上级显式决定追加当前轮收工或下一轮工作；`version: 1` 的“必须预置全部轮次和收工”约束保持不变。`proxy.mjs` 在员工已经阻塞的长 `receive` 调用中每次选择前重读绑定，因此等待期间由老墨明确写入的收工/下一轮绑定可在同一调用内返回；拒绝仍按原规则留痕。RL-007 的入口与离线验证见 [`../rl007/README.md`](../rl007/README.md)。

## 文件

| 文件 | 作用 |
| --- | --- |
| `relay-core.mjs` | 纯逻辑：work/finish 信封、收件人过滤、重复信与过期轮次过滤、三轮答案验算、报告/回执/收工确认校验。 |
| `mailbox-io.mjs` | 本地 JSON 信箱读取、按 letterId 幂等保存、重读盘快照；不写回执、不读凭据。 |
| `proxy.mjs` | MCP stdio Proxy：每封最多返回一次，跳过重复/过期/错收件人/无效信；收工后不再投工作信；不知道也不返回总轮数。 |
| `messenger.mjs` | 上级脚本/纯程序信使：首单、第一次修订、第二次修订、一次收工决定；每轮核验报告与回执，满足“回执核验成功 + 员工再次等待”后才生成下一版；预设一次至少 30 秒等待。 |
| `trial.mjs` | 真实 A 实验启动器：隔离 `DSH_HOME`、一次初始提示、唯一一个客户端；总时限、工具调用上限和接收调用上限独立于员工提示；无重试。 |
| `export-a.mjs` | A 证据脱敏与独立核对：重算三轮答案、核对回执、调用编号、等待时长、保存至回执核验耗时和重复执行数。 |
| `mailbox-reader.mjs` | B 实验只读信箱读取端，每次启动从磁盘重新读取。 |
| `run-b.mjs` | B 实验：确认客户端与 Proxy 退出后投递新任务，记录保存与重复保存被阻止，两次启动读取端核对未决信与上一任务交付/收工记录。 |
| `export-b.mjs` | B 证据脱敏与独立核对。 |
| `offline-test.mjs` | 单元测试：回归 RL-002 用例，并覆盖重复信、过期轮次、错收件人、旧回执、收工后残留信、重读盘。 |
| `offline-fake-employee-test.mjs` | 假员工集成测试：用本机 MCP Client SDK 驱动 Proxy/信使，不启动 DSH/真实模型，不读凭据。 |

## 离线测试

不启动真实客户端，不读取账户凭据。

```sh
cd /Users/lv/lv_repo/squid-relay/mvp
npm install
npm run rl003:offline-test
node rl003/offline-fake-employee-test.mjs \
  --run-dir /tmp/squid-relay-rl003-r1/offline-fake-new \
  --round-delays-seconds 1,1,0
```

## 真实 A 实验

必须使用全新的空运行目录。默认总时限 360 秒、工具调用上限 40、接收调用安全上限 12；三个轮次后过渡等待为 `30,5,0` 秒。

```sh
node rl003/trial.mjs \
  --run-dir /tmp/squid-relay-rl003-r1/runs/a-new \
  --task-id RL-003-R1 \
  --session-alias employee-rl003 \
  --round-delays-seconds 30,5,0 \
  --client-timeout-seconds 360 \
  --max-tool-calls 40 \
  --max-receive-calls 12
```

员工提示和工具返回不包含总轮数、未来决定或答案。上一级脚本内部按预设剧本发送三份工作材料，第三轮核验且员工再次等待后才发送收工决定。

## 导出 A 证据

在 B 投递新任务之前导出，保持 A 的信箱/报告快照为四封信、三份报告、三份回执与一份收工确认。

```sh
node rl003/export-a.mjs \
  --run-dir /tmp/squid-relay-rl003-r1/runs/a-new \
  --out-dir /path/to/evidence/RL-003/r1/A
```

## 真实 B 实验

只在 A 正常收工且客户端、Proxy 均已退出后执行。不会启动新会话或生成接单/交付回执。

```sh
node rl003/run-b.mjs \
  --mode after-a \
  --run-dir /tmp/squid-relay-rl003-r1/runs/a-new \
  --recipient employee-rl003 \
  --task-id-b RL-003-B1

node rl003/export-b.mjs \
  --run-dir /tmp/squid-relay-rl003-r1/runs/a-new \
  --out-dir /path/to/evidence/RL-003/r1/B
```

若真实 A 未正常收工，可用离线夹具单独验证 B：`--mode offline-fixture`，并把结果单独记录，不能替代 A。

## 限制

- 仍为隔离 DSH headless 一次性会话，验证的是保持中的 MCP 调用，不是桌面 GUI、休眠或重启恢复。
- Proxy 与信箱是本地文件原型，不是完整持久化队列或多员工调度。
- B 只证明离线信箱持久化与人工排查依据；查到未决信不代表原会话已恢复。
