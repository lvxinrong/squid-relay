# RL-002 第 1 轮 · 两封信最小原型

在 RL-001 的独立 Proxy、纯程序信使、临时黑板与隔离 DSH headless 会话之上，只增加“两封信、两次读板、两次回执”的所需改动。RL-001 的四个脚本保持不动。

## 文件

| 文件 | 作用 |
| --- | --- |
| `relay-core.mjs` | 纯逻辑：只保留四个信封字段、按轮次选择未消费信件、消费后不再返回、校验回执绑定、计算第二封信计时起点。 |
| `offline-test.mjs` | 离线单元测试：未读信先到、旧信不重复消费、第一轮回执冒充第二轮必失败、计时起点取较晚条件、等待返回值不夹带标记。 |
| `offline-fake-employee-test.mjs` | 离线集成测试：用本机 MCP Client SDK 与假员工脚本驱动真实 Proxy 和信使；不启动 DSH/真实客户端，不读取账户凭据。 |
| `proxy.mjs` | MCP stdio Proxy，只暴露 `receive()`；按信件编号持久化消费状态，旧信不重复返回。 |
| `messenger.mjs` | 纯程序信使：启动客户端前保存标记 A/第一版板/第一封信；收到第一份回执且确认第二次 `receive()` 在等待后，至少再等 30 秒才生成标记 B、写第二版板并投第二封信；核对两份回执。 |
| `trial.mjs` | 唯一一次真实会话启动器：隔离 `DSH_HOME`、按原权限 `workspace-write`、`--approval-policy never`、只发一次初始提示，不自动重试。 |
| `export-evidence.mjs` | 脱敏并独立核对一次运行：区分信已保存、工具返回、员工读板、回执核验，输出验证结果。 |

## 离线测试

不需要 DSH，不读取 `~/.dsh` 或任何账户凭据。

```sh
cd /Users/lv/lv_repo/squid-relay/mvp
npm install
npm run rl002:offline-test
node rl002/offline-fake-employee-test.mjs \
  --run-dir /tmp/squid-relay-rl002-r1/offline-fake-new \
  --min-delay-seconds 1
```

集成测试使用本机 MCP Client SDK 与一个假员工程序，不启动真实模型客户端。

## 一次真实会话

必须使用全新的空运行目录；默认最小再等 30 秒、条件截止 120 秒、第二份回执截止 120 秒、客户端硬截止 330 秒。

```sh
cd /Users/lv/lv_repo/squid-relay/mvp
node rl002/trial.mjs \
  --run-dir /tmp/squid-relay-rl002-r1/runs/real-new \
  --task-id RL-002-R1 \
  --min-delay-seconds 30
```

隔离启动会在临时目录复制一份本机凭据存储供该会话使用，运行后删除副本；不改全局 profile 或现有工作会话。

## 导出核对证据

```sh
node rl002/export-evidence.mjs \
  --run-dir /tmp/squid-relay-rl002-r1/runs/real-new \
  --out-dir /path/to/evidence/RL-002/r2
```

`verification.json` 会检查：

1. 第一封信在客户端启动前已保存，首次 `receive()` 立即返回该信；
2. 第二封只在第一份回执核验正确且第二次 `receive()` 确认等待后，取较晚条件再加至少 30 秒才生成；
3. 每封信只保存一次、只返回一次，第二封信不是旧信；
4. 同一会话按 `receive L1 → read v1 → write receipt1 → receive L2 → read v2 → write receipt2` 顺序执行；
5. 两份回执分别绑定信件编号、轮次、材料版本、标记；第一轮回执冒充第二轮回执会失败；
6. 初始提示、两封信封、两次工具返回均不含标记；
7. 全程只有一次客户端启动、一次初始提示、一个会话，无超时、无重连。
