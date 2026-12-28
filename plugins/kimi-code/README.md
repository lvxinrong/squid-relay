# Squid Relay × Kimi Code

## P3 · 桌面定向下发与任务注入

当前版本 **0.3.0**。重新从本目录安装，检查「我的插件」中的版本并保持启用。保留 P1 的 hello，停用 P2 的两条广泛监听规则。当前唯一的 Hook 是 UserPromptSubmit。无须运行 hello 或启动 MCP。

1. 选定 squid-relay 根目录下的一个本机空闲测试会话，另一个会话不参与。用明确指定的 ID 和目录做一次性试验绑定。
2. Relay 端 [prepare.mjs](../../mvp/kimi-p3/prepare.mjs) 仅组装材料。定向发送前另行核对宿主会话、插件版本与空闲状态。用桌面 putPrompt 向指定会话发送一次 queue 消息，内容只有 `[SQUID-RELAY:DISPATCH:P3-<16位小写十六进制>]`。请勿手工重放。
3. 宿主按完整文本匹配。Hook 校验主会话、目录、非插话、编号和有效期，原子占用该任务后通过 `hookSpecificOutput.additionalContext` 返回模拟黑板正文。普通聊天不匹配。若其他会话发送相同格式的信号，脚本仍会启动，但不会向不匹配的会话返回正文。
4. 用该次投递编号关联实际回合。确认正文和随机校验词未出现在投递信号里，且目标会话未调用工具，最终回复的计算结果和校验词均正确。单独看到信号、HTTP 受理或 claimed.json 都不能判定成功。

本机试验材料存于 `~/.squid-relay/probes/kimi-p3/<编号>/`，含会话标识，不入库。黑板 10 分钟后失效。一次占用后即使投递失败也不自动重试。本次只测入站路径，不做正式注册、权限校验或交卷。

在仓库根目录运行 `node mvp/kimi-p3/offline.mjs` 做离线测试。临时 HOME 内合成两会话，执行插件清单声明的真实脚本，不调用桌面服务。

## P2 · 桌面端会话身份探针（历史版本 0.2.0）

以下步骤仅适用旧版。原清单存于 `tests/p2.plugin.json`，只用于离线回归。

目标是检查 Kimi Code 在同一项目的不同会话中交给插件的 `session_id`，以及切回原会话时它是否稳定。无需 Relay 服务和 MCP。当前探针使用 macOS 的 `/usr/bin/python3`，仅依赖标准库。

### 从 P1 更新

1. 在仓库根目录运行 `(cd plugins/kimi-code && pwd)`，复制输出的插件根目录。
2. 打开 Kimi Code **设置 → 插件 → 安装自定义插件**，再次粘贴该目录并确认安装。若界面拒绝同名安装，可先在「我的插件」卸载旧版 Squid Relay，再从同一目录安装。
3. 确认「我的插件」中 Squid Relay 已启用，版本为 `0.2.0`，简介为「P2 · 会话身份探针」。桌面端安装的是副本，修改源码后需重新导入。

### 两个会话，三次只读操作

选择本机已有的 **squid-relay 仓库根目录** 作项目。两个会话共用这个目录，不创建工作树。每次等上一条执行完再继续。将下列三行分别发送，手动切换会话。每次会使用 Kimi 模型额度。

1. 新会话 A — `只调用一次 Read 读取 plugins/kimi-code/probes/A1.txt，原样回复文件内容，不调用其他工具。`
2. 新会话 B — `只调用一次 Read 读取 plugins/kimi-code/probes/B1.txt，原样回复文件内容，不调用其他工具。`
3. 切回原会话 A — `只调用一次 Read 读取 plugins/kimi-code/probes/A2.txt，原样回复文件内容，不调用其他工具。`

使用不同文件，避免第二次在 A 中凭聊天记录作答。保留三个实际回复。P1 的 hello 技能要求模型不调用工具，无法用来验证 PreToolUse。

### 怎么判定

可用 `tail -n 20 ~/.squid-relay/probes/kimi-p2.jsonl` 查看本机最近事件。按本轮时间和标记筛选，允许出现其他工具事件。启动事件与工具事件按 ID 关联，不依赖相邻行。

- 两个会话的 SessionStart 各有非空 ID，两个 ID 不同，工作区指纹相同。
- 三次主 Agent 的 Read 事件分别带有 A1、B1、A2 标记。A1 与 A2 匹配 A 的启动 ID，B1 匹配 B 的启动 ID。若桌面端可以复制会话 ID，再与两个实际 ID 逐一比对。
- 对照三次回复和文件内容。PreToolUse 只证明调用前触发，无法证明文件读取成功。
- 缺事件、空 ID、标记无法识别或 ID 不匹配都不能判通过。即使通过，仍需另测 MCP 身份传递和授权。

### 本地记录与退出

两个 Hook 只输出到本地日志，脚本不联网、不向模型注入上下文、不改写工具输入。使用宿主传入的 cwd 筛选，目录名须为 squid-relay，且 A1 样本文件存在。插件启用期间，其他项目也可能启动脚本，但会在写日志前退出。

日志在插件目录外，包含 UTC 时间、事件名、项目路径指纹、会话 ID、启动来源或 Agent ID、工具名和样本标记。只从 Read 的参数中匹配三个固定文件，不保留原始路径、工具参数、对话或文件内容。日志包含本机会话标识，请勿公开。探针不自动清理日志，实验后可在「我的插件」中禁用它。

在插件目录运行 `/usr/bin/python3 -B tests/test_hooks.py` 可用临时 HOME 和模拟事件离线测试，不需要安装插件。参考 [Kimi Hooks](https://moonshotai.github.io/kimi-code/zh/customization/hooks.html) 与 [插件中的 Hooks](https://moonshotai.github.io/kimi-code/zh/customization/plugins.html#插件中的-hooks)。

## P1 · Hello World

保留 `squid-relay:hello`。在普通会话中输入 `/`，选择 Squid Relay 的 hello 技能并发送，预期回复为 `Hello, World! 🦑 [SQUID-P1-7K3]`。
