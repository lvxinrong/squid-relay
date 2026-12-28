# RL-004 · 两个工位与前置修复

在同一 DSH 模型、两个隔离 `DSH_HOME`/黑板/信箱/Proxy 下，用相同的任务号和轮次、不同的员工与信件编号验证程序路由。前置修复了 RL-003 验收的两个问题，并保留前 3 轮入口。

## 共享模块的前置修复

- [任务绑定与按任务收工](../rl003/relay-core.mjs)：`task-bindings.json` 指定每任务的轮次/材料以及收工轮次、材料和决定。取信前核对；错任务、错轮次、错材料、错决定、错收件人的收工信不消耗合法信、不设置 `finished`、不阻断继续等待。旧状态可直接回放。`proxy.mjs` 读取绑定并写 `letter_rejected` 留痕；`messenger.mjs` 启动时写绑定。
- [并发保存去重](../rl003/mailbox-io.mjs)：唯一临时文件 + fsync + `fs.link` 原子排他创建；同编号同内容只创建一次，同编号异内容抛 `LETTER_ID_CONFLICT`，不覆盖；`finally` 清理临时文件。修复前后证据见本板 `evidence/RL-004/r1/offline/`。

## 本目录文件

| 文件 | 作用 |
| --- | --- |
| `offline-test.mjs` | 6 项确定性状态机/绑定/回执负例。 |
| `fix-proxy-regression.mjs` | 经真实 Proxy/MCP 路径验证错收工信被拒、不消耗、合法收工一次、新任务从第 1 轮开始。 |
| `fix-save-regression.mjs`、`save-worker.mjs` | 同进程与 3 轮跨进程同步屏障并发保存回归；冲突不覆盖、无临时文件残留。 |
| `supervisor.mjs` | 双通道纯程序上级/信使：先 B 后 A 投第一轮，确认 A 仍等待；第二轮先 A 后 B，确认 B 仍等待；最后投各自收工信。 |
| `trial.mjs` | 真实双会话启动器：两个隔离 `DSH_HOME`，同一批同时启动，一次初始提示，无自动重试。 |
| `offline-fake-two-employees.mjs` | 真实双 Proxy + 脚本上级 + 假 MCP 员工的离线集成；A 信箱故意注入错收件人信，实际 Proxy 拒绝。 |
| `export-evidence.mjs` | 脱敏 A/B 证据并独立重算两轮答案、核对调用链、交错投递与无串信。 |

## 离线回归（不启动 DSH、不读真实凭据）

```sh
cd mvp
npm install
node --test --test-reporter=tap rl004/offline-test.mjs
node rl004/fix-proxy-regression.mjs /tmp/squid-relay-new/proxy-regression
node rl004/fix-save-regression.mjs /tmp/squid-relay-new/save-regression
node rl004/offline-fake-two-employees.mjs /tmp/squid-relay-new/offline-fake
```

前三轮入口仍可复跑：`npm run rl002:offline-test`、`npm run rl003:offline-test`、`node rl003/offline-fake-employee-test.mjs ...`；本板 `evidence/RL-003/review-r1/` 的 `finish.mjs`、`reopen.mjs`、`replay.py` 保留。

## 唯一一次真实双会话（已执行）

```sh
node rl004/trial.mjs --root /tmp/squid-relay-new/run-real-001 \
  --task-id RL-004-R1 --condition-timeout-seconds 90 \
  --client-timeout-seconds 300 --max-tool-calls 30 --max-receive-calls 12
node rl004/export-evidence.mjs --root /tmp/squid-relay-new/run-real-001 \
  --out-dir /tmp/squid-relay-new/export
```

运行根必须全新且为空。实际检查 27 项、条件 90 秒、客户端 300 秒、每会话 30 次工具调用/12 次取信，最终结果与脱敏证据在本板 `evidence/RL-004/r1/`（`real/verification.json`）。

**边界：** 两个会话各自只接收自己的信；这里的隔离是应用层收件人/绑定校验，不是 OS 文件权限隔离。真实运行只一次，未验证桌面 GUI、其他客户端、会话恢复或大规模并发。
