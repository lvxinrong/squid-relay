# squid-relay-dsh · DSH Worker 插件

[squid-relay 首页](../../README.md) · [Worker 手册](../../WORKER.md) · [接口契约](../../docs/worker-contract.md) · [宿主能力核实](docs/CAPABILITY.md) · [宿主 RPC 协议](docs/HOST-PROTOCOL.md) · [交付报告](REPORT.md)

版本：**0.1.0**　终端标识：**dsh**　宿主兼容：**DSH 0.4.1-alpha.1**（`engines.dsh: ^0.4.1-alpha.1`）。

本插件只做 **Worker**。用户在已打开的 DSH 原生会话中执行一次 `/relay bind <一次性码>` 后，该会话可以接收 Relay Manager 显式下发的固定版本任务，并在原会话中完成、由 Relay 收回对应原生回合的原答。插件不向模型添加 Relay 工具，不要求模型调用 Relay、轮询或自报身份，也不会在安装、启动、打开目录或恢复窗口时自动注册。

> 插件单测使用模拟 Relay。双端联调使用实际 Relay、模拟 DSH 和模拟 KAP。真实 DSH 客户端安装、真实投递和模型额度按任务约定留到统一冒烟。已验证/未验证项见下文与 [REPORT.md](REPORT.md)。

## 目录与交付件

| 文件 | 作用 |
| --- | --- |
| `package.json` | DSH bundle 清单；`dsh.bundle.patch`、`engines.dsh`、导出与打包文件表 |
| `cordis.patch.yml` | 插入 Host 插件行 `squid-relay-dsh` |
| `index.js` | Host 入口，导出 `name`、`inject`、`apply(ctx, config)` |
| `lib/` | 运行时模块：配置、分帧、状态持久化、身份、信号校验、证据分析、Relay 网关客户端、host Unix socket 服务、插件服务 |
| `locale/en.json`、`locale/zh.json` | 插件管理器展示标题与说明（无外部链接/图片） |
| `icon.svg` | 原创自包含图标（36×36，无脚本/文字） |
| `docs/CAPABILITY.md` | 对 DSH 0.4.1-alpha.1 源码与本机接口的逐项能力核实和缺口 |
| `docs/HOST-PROTOCOL.md` | 插件与 Go Adapter 之间的私有 host Unix socket 协议 v1 |
| `tests/` | 模拟宿主、模拟 Relay、W01–W10 与协议/生命周期离线测试（不进入打包文件表） |
| `REPORT.md` | 交卷报告：版本、变更文件、复跑命令、逐例计数、缺口与待验证项 |

Go 侧宿主适配器位于仓库 [internal/adapter/dsh](../../internal/adapter/dsh/README.md)。

## 宿主机制（已验证到本机 DSH 0.4.1-alpha.1）

- **会话身份**：`ctx.agents.get(session_id)` / `ctx.sessions.get(session_id)` 返回精确原生会话与 Agent；规范工程路径来自 `workingDirectory.get(session)` 并做 `realpath`；宿主 ID 由规范 profile 路径（`DSH_PROFILE_DIR` 或 `~/.dsh`）的 SHA-256 推导为 `dsh-<32 hex>`，重启、升级、重装后保持稳定，不会因删除插件状态而改变。
- **定向送达**：仅对已加载的 `Agent` 调 `agent.followup(message)`，写入该原生会话的持久 inbox；不创建/恢复隐藏 Agent，不依赖窗口焦点或 cwd 查找会话。未加载的存储会话 Inspect 为 `missing`，Dispatch 返回 `WORKER_BUSY`，零入队、零启动。
- **模型启动前拦截**：全局 `agent/pre-step` waterfall 监听器只处理 `source.kind === "squid-relay"` 的消息；普通输入直接 `next()` 原样放行。专用信号按唯一消息、精确模式+dispatch_id、绑定身份、独占占用记录、Relay `accept` 响应与材料完整性逐步校验，任一失败返回 `{kind:"reject"}`，DSH 以 `turn/end reason=blocked` 结束该回合，零模型请求。首次合法结果通过替换该步消息进入模型，且只进入一次。
- **忙时拒绝**：Dispatch/Resume 在 `agent.runMaintenance` 的原子空闲所有权内同步检查状态、inbox、暂停并调用 `agent.followup`；若会话已在回合/维护中则 `runMaintenance` 直接抛出，插件返回 `WORKER_BUSY`，不排队、不打断、不迟发。
- **准确收件**：信号使用 DSH 原生 `MessageId` 作为 `prompt_id`；合法投递步骤以同一 `prompt_id` 和相同 `source.kind/mode/dispatch_id` 写入 `user/message`。收集时只从持久会话事件定位唯一 `prompt_id` 的原生回合号，要求回合已 `turn/end`，取该回合最后一条 `assistant/message` 的 text 块原文（保留首尾空白与换行）。流式 `agent/assistant-stream`、其他会话、无关回合、中间工具文本都不作为凭据；同回合混入普通用户输入或缺失最终文本时上报 `collection_blocked`，不交卷。
- **显式绑定**：`ctx.commands.register` 注册 `/relay bind <一次性码>`，`recordInput: false`，命令在 UI 命令面执行而不产生模型消息；码（及其明文）不进入提示词、会话历史、日志、错误文本或插件状态。Core 在提交绑定前会先调用 Adapter `Verify` 核实候选绑定；插件仅在该会话正进行显式 `/relay bind` 动作期间，允许对完整匹配的当前会话身份做候选核验，不持久化该核验授权，失败立即清理，且该核验永不授权 `inspect/accept/read/dispatch/resume/evidence`。绑定回包丢失时，插件只持久化原 `request_id`、一次性码 SHA-256 与四项会话身份；再次显式输入同一码沿用原请求号，重载后仍可恢复；成功后原子保存绑定并清除未决记录。`/relay status` 只显示本地绑定信息。

## 快速开始（隔离验证）

不连接真实 Relay、不触碰真实会话的最小离线复跑：

~~~sh
cd plugins/dsh
npm test                              # node --test tests/*.test.mjs（无第三方依赖）
~~~

仓库根目录 Go 侧验证：

~~~sh
go test -count=1 ./internal/contract ./tests/rl107/fixtures
go test -count=1 ./internal/adapter/dsh
~~~

> 本机沙箱若禁止 Go 默认构建缓存，可临时指定可写缓存：`GOCACHE=$(mktemp -d) go test -count=1 ./internal/adapter/dsh`。

## 配置

内置装配默认使用 `config: {}`，一个 Relay 实例连接一个本机 DSH 实例。保留下表两条默认套接字路径，旧测试配置如设置了 `plugin.sock`，请移除覆盖项。路径参数只在独立测试或另配对端时使用。

| 配置键 | 默认值 | 含义 |
| --- | --- | --- |
| `pluginSocket` | `~/.squid-relay/run/dsh.sock` | Relay 通信子进程提供的插件入口 Unix socket（插件作为客户端连接） |
| `hostSocket` | `~/.squid-relay/run/dsh-host.sock` | 插件为 Go Adapter 提供的 host RPC Unix socket（插件作为服务端） |
| `stateDir` | `$DSH_PROFILE_DIR/squid-relay-dsh`，未设环境变量时为 `~/.dsh/squid-relay-dsh` | 本插件独占状态目录（0700） |
| `maxFrameBytes` | `1048576`（1 MiB） | 两个私有 UDS 的单帧长度上限（1…67108864） |
| `gatewayTimeoutMs` | `10000` | 单次 Relay 网关请求超时 |
| `gatewayRetries` | `2` | 同一 `request_id` 在传输错误/可重试错误码上的重试次数 |
| `retryDelayMs` | `200` | 网关重试退避基数 |
| `pollIntervalMs` | `5000` | 待补报 `accept_blocked`/`injection_blocked` 的后台重试周期 |

约束：`pluginSocket` 与 `hostSocket` 必须不同且为绝对路径；长度需满足系统 Unix socket 路径上限（macOS 约 104 字节）。内置入口帧上限为 1 MiB。

`host_id` 由规范 profile 路径（`DSH_PROFILE_DIR`，未设置时为 `~/.dsh`）确定性推导，不写入可被卸载清理的随机状态；因此重启、升级、重装不会改变原生会话身份。反过来，移动/重命名 profile 或更换 DSH_HOME 会改变 `host_id`，旧 `state.json` 会因 host_id 不匹配而 fail-closed；需先备份并策划迁移/重新绑定，不得删除状态强行启动。

## 传输、路径、权限与帧上限

### 1. 插件 → Relay（PluginGateway）

- 入口：本机私有 Unix domain socket，路径由 Relay 通信子进程监听、插件配置 `pluginSocket` 指向它。插件不创建该 socket。
- 帧格式：4 字节大端无符号长度（UTF-8 JSON 字节数）+ JSON 正文。长度上限 `maxFrameBytes`，默认 **1,048,576 字节**。插件拒绝零长、超限、截断、非对象 JSON、响应同时含 result/error、未知错误码、request_id 不匹配或多余字段。
- 外层包络（每次从宿主上下文重新构造）：`{"session":{"terminal_type":"dsh","host_id":"...","project":"...","session_id":"..."},"request":{"request_id":"...","method":"bind|accept|read|report","payload":{...}}}`。
- 只调用插件允许的方法：`bind`、`accept`、`read`、`report`；从不调用 `submit`，不包含 caller/workspace/role/turn 字段。
- 请求号：`bind` 每次用户命令生成新 UUID；`accept` 由 `(binding_id, dispatch_id, "accept")` 派生稳定 ID；`report` 由 `(binding_id, dispatch_id, kind)` 派生稳定 ID；传输重试始终复用原请求号与内容。
- 权限：socket 及父目录权限由 Relay 通信子进程与运行目录控制（应为仅当前用户可访问的 0700/0600）。插件只把一次性码放在内存中的 `bind` 请求体，不写入文件或日志。

### 2. Go Adapter → 插件（host RPC v1）

- 插件启动时在 `hostSocket` 监听；父目录创建为 0700，socket `chmod 0600`；同目录写入 `<hostSocket>.lease.json`（0600）。协议细节见 [docs/HOST-PROTOCOL.md](docs/HOST-PROTOCOL.md)。
- 帧格式与上限同上（4 字节大端长度 + UTF-8 JSON；默认 1 MiB）。每个连接按序处理一个或多个请求；畸形帧直接关闭；未知方法/未知字段/非法参数返回 `INVALID_REQUEST`；仅当前用户可访问目录与 socket。
- 方法：`hello`、`verify`、`inspect`、`dispatch`、`resume`、`evidence`。没有任何“批准/继续/执行/读取附件”的旁路方法。
- Lease 文件：`{"schema":1,"protocol":1,"host_id":"...","instance_id":"...","pid":123,"status":"running|stopped","started_at":...,"stopped_at":...}`。`instance_id` 每次插件进程启动重新生成，用于区分独立离线段；`host_id` 稳定。
- 状态文件：`<stateDir>/state.json`（0600，目录 0700），原子写（临时文件 + fsync + rename）。包含 `host_id`、绑定引用（binding_id+四项身份）、未决绑定（`pending_binds`：原 `request_id`、一次性码 SHA-256 `code_hash`、四项会话身份与时间戳）、投递占用（binding_id、dispatch_id、session_id、mode、prompt_id、status、accept_request_id、可选 previous_dispatch_id、时间戳、待补 report 的请求号/状态）。**不包含**一次性码明文、任务正文、附件内容、原答、原始宿主事件或凭据。损坏的 JSON、未知 schema、非法未决条目或 host_id 不匹配时拒绝激活，不会重置覆盖。

### 3. 端口/进程边界

- 插件在 DSH 宿主进程内运行，无子进程、无 TCP 端口、无自动安装脚本、无第三方依赖。
- Go Adapter 在 Relay 通信子进程内运行，每个 host RPC 新建一条 Unix 连接；收件与报告在 Adapter 内部异步循环，不阻塞 Core 的 `Dispatch/Recover/Resume` 响应等待模型结束。
- 正常关闭顺序：停止新请求 → 取消 Adapter 的 watcher/报告重试（`Adapter.Close`）→ 插件卸载时先停止计时器、取消在途网关重试、注销 pre-step/暂停监听与 `/relay` 命令、关闭 host socket 与连接、写 lease `stopped` 并删除 socket → 保留 `state.json` 供重启核对。不得删除状态来强行启动。

## 安装到 DSH（目标版本 0.4.1-alpha.1）

> 本次任务禁止在真实 profile 安装，以下为交付的操作路径与验收检查，**真实安装与界面显示尚未由本会话验证**。真实执行前先备份 profile 的 `cordis.patch.yml` 与 `package.json`。

**打包（无依赖、无构建步骤）：**

~~~sh
cd plugins/dsh
npm pack --dry-run --json       # 核对打包文件表，无状态/日志/测试/凭据
npm pack --pack-destination /tmp/squid-relay-pack   # 产物：squid-relay-dsh-0.1.0.tgz
shasum -a 256 /tmp/squid-relay-pack/squid-relay-dsh-0.1.0.tgz
~~~

打包文件仅包含 `index.js`、`lib/`、`cordis.patch.yml`、`locale/*.json`、`docs/`、`icon.svg`、`README.md`、`REPORT.md`、`package.json`；`tests/` 不进入包。清单声明 `private: true`、无 `dependencies`/`scripts.install`、`engines.dsh: ^0.4.1-alpha.1`。

**隔离安装（任选其一，真实环境待验证）：**

1. DSH 界面：**Plugins** → **Add plugin** → 选择本地目录 `plugins/dsh`（或用 Plugin Manager 安装本地目录/打包产物）；确认兼容版本检查通过且只出现一行 `squid-relay-dsh`。要求运行版本满足 `^0.4.1-alpha.1`，否则 DSH 会以 `incompatible-version` 拒绝。
2. 集成方在隔离 profile 用 `plugin_manager` `install_bundle`（target 为插件目录绝对路径），不要手工写 profile 的 `package.json`/`cordis.patch.yml`，不要全局安装。

**安装后检查：**

- 插件管理器显示标题 **Squid Relay Worker**、说明、图标，无诊断/重复入口；仅当前 profile 生效。
- 宿主 profile 服务包含 `agents`、`sessions`、`commands`（插件声明 `inject` 的三个服务）；可选 `workingDirectory`、`sessionController`、`sessionQuery` 在 DSH Desktop 中存在。
- 默认 host socket 与 lease 出现，权限 0600/目录 0700；lease `status: running`、`protocol: 1`；仅一个监听进程。
- 普通会话聊天行为不变；`/relay` 出现在命令补全中；未绑定会话模型看不到任何 Relay 工具。
- 失败处理：若 host socket 已被另一存活实例占用或状态损坏，插件激活失败且不抢占、不重置；查看 DSH 插件管理器诊断或宿主日志中 `component=squid-relay-dsh` 的脱敏记录（只含操作、状态、错误码、关联编号与耗时）。

## 绑定动作（用户唯一需要做的步骤）

1. Manager 在目标工位调用 `worker.register` 得到一次性码。
2. 用户在**目标原生会话 A** 的输入框执行：`/relay bind <一次性码>`。命令在命令面直接执行，不发送给模型；参数与结果都不包含码。成功返回示例：

~~~text
已绑定 Relay Worker。
角色：Worker（仅接单，不启用 Manager 权限）
binding_id：B1
host_id：dsh-...
project：/absolute/canonical/project
session_id：<A 的原生会话 ID>
~~~

失败时返回固定错误文案（码无效/过期/宿主或工程或会话不匹配/Relay 不可用/请求冲突等），不保存本地绑定、不产生模型消息。`/relay status` 只读取本地状态显示是否绑定及绑定引用。

- **首次绑定核验**：Core 先创建候选绑定并调用 Adapter `Verify`，通过后才提交。插件区分“当前显式绑定动作的候选身份核验”和“已保存绑定的授权”：前者只在 `/relay bind` 命令执行期间存在，严格匹配当前 live/stored 原生会话的完整四项身份，不落盘、不授权取材/投递/执行；无对应绑定动作的陌生候选绑定号、错宿主、错项目、错会话一律 `FORBIDDEN`。成功后仅 A 保存本地绑定，B 不受影响，模型启动 0 次。
- **回包丢失重试**：相同会话身份下再次输入同一一次性码，沿用持久化的原 `request_id`（重载插件后仍可恢复），最终服务端与本地得到同一 `binding_id`；不保存明文码，不自动重发/自动注册。进行中的未决绑定若输入不同码或身份不匹配会拒绝复用（不换号、不覆盖首份未决）；Relay 明确拒绝的错误码会清理未决记录，传输/结果未明则保留供原号重试；成功后原子写入绑定并清除未决，之后重复注册在本地直接拒绝。
- 不自动注册：安装、启动、打开目录、恢复窗口、普通聊天都不会触发 `bind` 或 Relay 请求。
- 同一原生会话已经绑定后再次执行绑定会在本地直接拒绝，不重复调用 Relay；未绑定会话的普通聊天原样放行。
- 其他会话 B 即使收到伪造/误投的 Relay 形信号，也因无本地绑定与无占用记录在模型启动前被 `reject`，零 `accept`、零模型输入；控制面拒绝与普通聊天隔离。

## 停用、升级、回滚、卸载

以下流程在隔离环境与测试中验证了插件生命周期与状态语义；真实 DSH 界面/安装步骤待统一冒烟。

### 停用

- 在 Plugin Manager 停用 `squid-relay-dsh` 行。停用效果：host socket 关闭并删除、lease 写为 `stopped`、`/relay` 命令与 `agent/pre-step` 监听注销、待补报计时停止；普通聊天不受影响。未决投递不自动重放；重新启用后先核对状态并用 Core `Recover`/原单核实恢复收件。

### 升级 / 切换

1. 先停止新下发（Relay 侧暂停工位或停用插件），核对待收/在途投递与待补报告（`state.json` 中 `dispatches`）。
2. 备份 `stateDir`；安装兼容 `engines.dsh` 的新版本包，确认旧入口退出（无重复监听/命令）；启动后复核原绑定与未决投递。
3. 若新版本 state schema 不兼容或 host_id 不匹配，插件会 fail-closed 拒绝启动并保留文件；不得清空记录强行启动，按故障停下并报告。

### 回滚

恢复上一个兼容版本与备份配置；启动后核对原绑定、`state.json` 中占用记录与待补报告请求号（同一逻辑请求沿用原号）；若状态不兼容则停止执行并报告，不清空记录。

### 卸载

1. 先按 Relay 流程解除绑定/注销工位，核对无未决投递与待补报告（本地卸载不能代替 Core 撤权，也不能停止已在运行的宿主回合）。
2. 通过 Plugin Manager 移除 `squid-relay-dsh` bundle 或删除隔离安装入口；确认 host socket/lease 不存在、无残留监听/进程/命令，普通会话正常。
3. 删除本插件独占的 `stateDir` 与 `<hostSocket>.lease.json`（如已停用且确认无待核对内容）。**不要删除 DSH 原生会话历史**；Relay 保留自己的任务、历史与回执记录。重装后 `host_id` 由 profile 路径确定性重建，不重置原生会话身份；Core 对同一原生会话首次注册的角色固定约束仍需严格执行。

## 排障

| 现象 | 检查与处理 |
| --- | --- |
| 插件未激活 | 检查 DSH 版本是否满足 `^0.4.1-alpha.1`，profile 是否组成 `agents/sessions/commands`；查看插件管理器诊断。 |
| `/relay` 不存在 | 插件未激活或 commands 服务缺失；确认只安装/启用一份。 |
| 绑定提示“无法连接 Relay” | 确认 Relay 通信子进程已启动并监听配置的 `pluginSocket`，路径一致且权限允许当前用户连接。 |
| 绑定失败“一次性码无效/不匹配” | 码仅能用于 Manager 登记的目标宿主/工程/会话；过期、已消费、错宿主、错会话、撤权或重复注册均拒绝。 |
| 绑定提示“绑定结果尚未确认：请再次输入上次的一次性码” | 上一次同身份的 `bind` 回包丢失/结果未明，插件保留了原请求号与码哈希；重新输入**上次同一码**即可沿用原号重试，不同码会被拒绝以免覆盖首份未决请求。 |
| 投递返回 `WORKER_BUSY` | 目标会话忙、维护中、有待处理 inbox 或审批等待，或会话未加载；打开/恢复目标会话并等其空闲后由 Manager 重新决策，不会自动排队。 |
| `Inspect` 为 `missing` | 原生会话当前未加载（可能是已保存但未打开）；不会当作空闲，也不会另起隐藏会话。 |
| 材料被阻断并出现 `injection_blocked` | 材料缺正文、缺 revision 字段、附带 `attachment_refs`（当前 DSH 接入不读取附件内容，视为不可验证）、模式不符或注入阶段状态写失败；模型未启动，按 Relay 流程由 Manager 处理。 |
| 收件出现 `collection_blocked` | 回合混入普通用户输入、最终文本缺失、宿主证据畸形或历史不足/会话缺失；Core 保留未决，等待原单核实。 |
| 插件激活失败并提示状态损坏/不匹配 | 状态 fail-closed。备份并人工核对 `stateDir/state.json` 与当前 profile；不要清空后强行启动。 |
| 多 profile 冲突 | 只在选定的本机 DSH 实例启用插件。 |

## 权限边界与安全约束

- 只读宿主上下文与服务：不直接读写 Relay 数据库、公共黑板、其他终端私有状态或 Manager 凭据；只通过配置的 `pluginSocket` 调用插件允许的四个方法。
- 不向模型开放任何 Relay 工具；不要求模型知道 Relay；不加载任何 MCP。
- 日志只含组件版本、操作、结果、错误码、安全关联编号（binding/dispatch/session/request id）、尝试次数、耗时；不记录一次性码、正文、附件、原答、凭证、原始事件或原始异常信息。协议通道与调试日志分离。
- 不自动批准权限；不绕过 DSH 审批；审批等待只观察并上报 `awaiting_approval`，由用户在原客户端处理。
- 同一系统用户信任模型：私有目录 0700、socket/状态/lease 0600；不承诺防御同一系统用户的恶意进程。

## 证据与已知能力缺口

完整的源码依据、最小反例和离线测试计数见 [docs/CAPABILITY.md](docs/CAPABILITY.md) 与 [REPORT.md](REPORT.md)。主要缺口/限制：

1. **附件不可验证**：Relay 契约未提供附件内容读取方法，DSH 插件对非空 `attachment_refs` 一律阻断 `injection_blocked`（零模型启动），不静默忽略或猜测。
2. **未加载会话不唤醒**：只向已加载原生会话定向工作，不自动 resume 隐藏会话；这是 W06 要求的安全行为。
3. **维护期 Inspect 窗口**：DSH `Agent.status` 在 `runMaintenance` 期间仍为 `idle`。插件在 Dispatch/Resume 用 `runMaintenance` 原子门确保维护期间返回 `WORKER_BUSY`（零排队），但独立 Inspect 在该极短窗口可能仍报 `idle`；最终发送前复核由 Dispatch 原子门兜底。真实宿主下该窗口待统一冒烟验证。
4. **审批等待识别的来源**：`approval` 状态/上报依赖 `sessionController.state.pendingInput` 中的 `approval` 及 `agent/paused`/`agent/resumed` 事件；没有待交互事件监听者（例如无界面 auto-answerer）时不会编造审批状态。
5. **远程执行主机会话**：`workingDirectory.host(session)` 非空的远程工程会话拒绝绑定（无法核对本机规范路径）。
6. **真实客户端/真实模型未验证**：本会话仅隔离环境+模拟宿主；真实 DSH 安装、真实桌面投递、真实模型启动次数与排队行为留待统一冒烟。
