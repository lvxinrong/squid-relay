# Squid Relay × Kimi Code

## RL-107 · Session 与独立回合证据

- 插件私有帧改为外层 `session` 加内层 `request`。Session 每次直接取自主 Agent、非 steering 的宿主事件；服务端严格拒绝旧裸帧、缺字段、未知字段、错误终端、相对工程路径和绑定身份不符。Bind 的外层、内层及返回 Session 必须一致。
- `PluginGateway` 的 Bind、Accept、Read、Report 均显式接收当前 Session。Adapter 的 Submit、Report 也从已验证 Registry 取得原 Session，不使用零值代替。
- `matchTurn` 分别产生 `TurnEvidence` 与 `Receipt`：证据的 turn ID、结构化 Outcome、实际 PromptID 和 Mode 来自原回合及唯一 V1 信号，原答和空白仍保留在 Receipt。重建后由精确信号恢复 `dispatch / resume`，终态观察同时携带 Mode，交由 Core 对照持久记录。
- 同一 Session 的 Verify、Inspect、Offer 和 Turns 串行调用宿主；锁不覆盖 Collector 回包或整个模型回合。
- 离线后 watcher 不再调用 Turns，只独立重试未确认的 `host_offline` Report，无需 Manager 操作；新建 Adapter 首次 `recover` 发现离线时也只启动补报，不启动宿主轮询。沿用原请求号和 Session，确认或 Adapter 关闭即停。显式 `recover` 仍可补报，确认后才核实宿主恢复。首次到达前失败与已落库但回包丢失使用同一规则，均不增加 Offer。
- 执行中审批必须先有原投递的唯一运行中回合，该回合必须有非空 ID、`kind=agent` 和明确的 `status=running`，再以即时 Inspect 的 `approval` 为依据上报 `awaiting_approval`。idle/busy 可解除本地等待周期，再次等待生成独立事件；缺回合、状态或类型不明不猜审批，不交卷。Core 的审批解除由老墨按现有契约另行协调，`running` 本身不清除审批；本轮没有新增 `approval_resolved` 事件。
- `LoadKAP` 的实例歧义、目录或凭据读取失败不等于明确离线；GET 401/403 返回权限错误，不进入离线停查。取消和 PUT 后结果未知分别处理。

## RL-106 · 显式绑定与 Adapter

当前清单版本 **0.4.0**。一条 `UserPromptSubmit` 规则在 `hooks/entry.py` 中分流：旧 `P3-` 信号继续执行原型，以下 `V1` 信号执行正式接入逻辑。

- 用户在目标原生会话显式输入 `[SQUID-RELAY:BIND:V1:<一次性码>]`。Hook 将宿主提供的终端、宿主、工程和会话号交给 `RelayGateway.bind`，保存返回的绑定记录，并始终阻止这次绑定文本进入模型。编号和一次性码使用 1–128 位 ASCII 字母、数字及内部的 `. _ -`，首字符须为字母或数字。
- 普通投递只有 `[SQUID-RELAY:DISPATCH:V1:<投递号>]`，续做只有 `[SQUID-RELAY:RESUME:V1:<新投递号>]`。绑定、正文、附件内容和历史投递号不进入信号。
- 插件独占 `bind / accept / read / report` 的插件侧调用。普通接单取得固定版本材料后才释放一次上下文；缺材料、身份不符、接单回包丢失、同号重入和脚本内部错误均退出 2。续做验证 `resume=true` 且无材料，不返回 `additionalContext`。
- Adapter 独占 `submit`。`internal/adapter/kimi.MatchReceipt` 只按原投递 prompt ID、精确信号、原会话主 Agent 的实际回合和唯一最终回答交卷。`recover` 只读和补收，不调用发送；观察值使用 `not_sent / received / running / completed / stopped / offline / unknown`，与回执是否被 Core 收下分开。明确拒收的稿件不循环重交，证据不足保持 `unknown`。
- 后台收件只轮询原会话回合。明确离线上报 `host_offline` 并停止该单轮询，用户恢复后由显式 `recover` 重启监听；普通收件异常上报 `collection_blocked`，两者不得混用。
- Worker 模型没有 Relay MCP 工具。绑定文件和投递占用只保存关联与状态，不保存一次性码或材料正文。

### 装配入口

通信进程使用 `internal/adapter/kimi` 的以下入口。`gateway` 实现 `adapter.PluginGateway`，`collector` 实现 `adapter.Collector`；Core 仍是绑定、接单、版本和幂等权限的唯一裁决方。

```go
registry := kimi.NewRegistry()
host, err := kimi.LoadKAP(runtimeRoot, hostID)
terminal := kimi.NewAdapter(host, collector, registry)
listener, err := kimi.ListenPlugin(socketPath)
server := &kimi.PluginServer{Gateway: gateway, Registry: registry}
go server.Serve(ctx, listener)
```

`LoadKAP` 只在显式调用时读取指定运行根中的一个本机 Desktop 实例和 `server.token`。`hostID` 必须与插件上报的 `Session.host_id` 一致。`ListenPlugin` 要求绝对套接字路径并设置 0600；其父目录应由装配方创建为私有临时运行目录。Adapter 重启后由 Core 重新 `verify` 绑定并按原号 `recover`，相同回执沿用稳定请求号交由 Core 去重。

宿主进程需要两个绝对路径环境变量：

- `SQUID_RELAY_PLUGIN_SOCKET`：上述受限插件套接字。
- `SQUID_RELAY_STATE_DIR`：插件绑定与占用状态目录，权限 0700。离线测试全部使用临时目录；不得让两个隔离试验共享该目录。

### P6 / P7 边界

官方 [Hooks 文档](https://www.kimi.com/code/docs/en/kimi-code-cli/customization/hooks.html)确认：`UserPromptSubmit` 退出 2 会跳过本次模型调用，但 Hook 启动失败、超时、崩溃和其他非零错误采用 fail-open。脚本可验证的错误路径已做到退出 2；宿主无法启动 Hook 时仍可能放行裸信号，这是 P6 真实接入的最小阻塞点，必须实测启动次数，不能用占用文件代替。

KAP 真实入口沿用 P4 已核实的 `PUT /api/v1/sessions/<会话>/prompts/<投递号>` 和最近六个主 Agent 回合查询。发送前重新核对原会话和空闲状态，但原型接口仍使用 `delivery: "queue"`。空闲预检与 PUT 之间转忙时是否会在服务端排队尚无保证，因此 P7 真机待验，不能把离线拒收结果记作 Desktop 通过。官方 [ACP 参考](https://www.kimi.com/code/docs/en/kimi-code-cli/reference/kimi-acp.html)记录了忙时 `turn.agent_busy`，该能力不能替代 KAP 证据。

真实复验须由院长指定隔离宿主和测试会话，重新授权后装配以上入口。分别模拟 Hook 进程无法启动、预检后转忙，并在原宿主记录实际模型启动数、排队数和结束后的迟发数；本轮不执行真实试投，也不改用户已安装插件或现有会话。

### 离线复验

RL-107 的公共文件只在临时副本按 I0 清单叠加，不写回开发树。在仓库根目录执行：

```sh
snapshot=/Users/lv/codex-workspace/reviews/relay-rl-107-i0-r1
temp=$(mktemp -d /tmp/rl107-kimi.XXXXXX)
git archive HEAD | tar -x -C "$temp"
cp -R internal/adapter/kimi "$temp/internal/adapter/"
cp -R plugins/kimi-code/. "$temp/plugins/kimi-code/"
while read -r sum path; do
  mkdir -p "$temp/$(dirname "$path")"
  cp "$snapshot/$path" "$temp/$path"
done < "$snapshot/SHA256SUMS"
cd "$temp"
shasum -a 256 -c "$snapshot/SHA256SUMS"
go test -count=1 ./...
go test -race -count=1 ./...
go vet ./...
```

插件与原型回归在开发树执行：

```sh
(cd plugins/kimi-code && /usr/bin/python3 -B tests/test_relay.py)
(cd plugins/kimi-code && /usr/bin/python3 -B tests/test_hooks.py)
node mvp/kimi-p3/offline.mjs
node --test mvp/kimi-p3/receipt.test.mjs
```

Go 端到端测试执行清单对应的实际 `entry.py`，以可控宿主记录模型启动次数；Python 夹具额外让接单在生效后直接断包。测试不读取真实宿主数据库、会话、日志或凭据。

## P3 · 桌面定向下发与任务注入

P3 原型对应版本 **0.3.0**，当前清单保留其脚本和回归。重新从本目录安装后检查「我的插件」中的版本并保持启用。保留 P1 的 hello，停用 P2 的两条广泛监听规则。唯一的 Hook 是 UserPromptSubmit。无须运行 hello 或启动 MCP。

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
