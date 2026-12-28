# Relay 一期工程设计

**2026-12-28 · 目标版本 v0.1.0 · 实现前基线**　[项目首页](../README.md) · [工程 ADR](engineering-adr.md) · [接入设计](access-design.md)

`v0.0.0`「第一封信」对应提交 `21d76c9`，保存 [DSH 原型](../mvp/README.md) 和 [Kimi 插件](../plugins/kimi-code/README.md)。下文描述从该版本出发要建设的 Go 工程。目录、命令和示例均为设计，尚未交付可运行的 Go 服务。

目标是让用户在一个 Manager 中派工、收件、审阅。Worker 留在原工程和原生会话中。用户需要时能打开会话查看执行、处理审批或中断。Relay 只记录通信事实，不判定成果质量，不唤醒 Manager。

| 要解决的问题 | 依据 |
| --- | --- |
| 谁能调用、何时推进、失败如何处理 | `squid-institute/01-architecture/relay.md` 的 T01–T19、A01–A09、F01–F13 及同目录 `relay-adr.md` |
| 如何接入宿主，什么能力已经验证 | [接入设计与实测记录](access-design.md) |
| 谁负责实现、数据在哪里、进程如何启停 | 本文。工程取舍与重议条件见[工程 ADR](engineering-adr.md) |

**阅读入口**　[进程与并发](#进程与并发) · [包与依赖](#包与依赖) · [存储与升级](#存储与升级) · [运行与排障](#运行与排障) · [分工与集成](#分工与集成) · [验收顺序](#验收顺序)

## 进程与并发

[ENG-ADR-03](engineering-adr.md#eng-adr-03)

单机单实例。一个 `relay` 可执行文件，常驻时由 Core 父进程和一个通信子进程组成。宿主插件随外部客户端运行，CLI 控制命令短暂运行。启动多个 Manager 会话不增加常驻服务实例。

```mermaid
flowchart LR
    subgraph Child["通信子进程"]
        MCP["MCP Server"] <--> IO["请求与回报路由"]
        IO <--> AD["各终端 Adapter"]
        IO <--> GW["插件入口"]
    end
    subgraph Parent["Core 父进程"]
        U["UDS"] --> Q["有界 FIFO"]
        Q --> C["单消费者"]
        C --> U
        C <--> S["Store"]
        S <--> D[("SQLite 与附件")]
    end
    M1["Manager 会话 A"] -->|HTTP| MCP
    M2["Manager 会话 B"] -->|HTTP| MCP
    IO <-->|"双向 UDS"| U
    AD <-->|"投递与收件"| H["外部宿主会话"]
    H <-->|"宿主插件"| GW
```

### 三条通信路径

- **Manager → MCP**　通信子进程使用官方 MCP Go SDK 提供无状态 Streamable HTTP，只监听 `127.0.0.1`。每次请求独立验证工作区凭证。一个独占宿主工作区内的多个会话共享 Manager 身份，各自携带实际审阅的版本。不同 Manager 之间、Worker 之间均不互通。参数不能覆盖调用者身份。
- **通信子进程 ↔ Core**　仅通过本地 UDS 发送长度前缀加 JSON 的异步消息，用 `request_id` 关联回复。唯一有效连接来自当前子进程。旧连接迟到事件不得提交。帧宽、上限和连接代号仍属[实现建议](access-design.md#uds-消息与幂等)。父子间不启用 TCP 或通用 RPC 框架。
- **Adapter 与插件 ↔ 原生会话**　Core 通过 `TerminalAdapter` 发起 `verify / inspect / dispatch / recover / resume`。插件经受限入口调用 `RelayGateway` 的 `bind / accept / read`，Adapter 独占 `submit`，双方只用 `report` 报告各自观察到的异常。`collect` 留在 Adapter 内部。Worker 模型无需调用 Relay 工具。

Manager MCP 按 `workspace / board / worker / task / round / dispatch` 六类资源组织。跨进程层只传必要参数和结果。Core 按受信入口、工作区、当前绑定、轮次和版本复核权限。CLI 的用户专属操作不能经 Manager MCP、插件或 Adapter 调用。用户与同机程序在一期信任边界内，尚需验证真实客户端对专属入口的隔离。

### 一笔投递如何穿过队列

**同一 Session 串行，不同 Session 并行，不同 Adapter 相互独立。** Core 的 FIFO 是业务事件队列，Worker 没有待执行任务队列。

1. Manager 发 `dispatch.send`。所有查询、变更、Adapter 回报统一入有界内存队列。队满时提交方等空位，唯一消费者和处理回包的通道必须能继续工作。
2. Core 串行登记占用，发起异步 `inspect` 后处理下一事件。预检回报重新入队。复核当前占用、绑定、版本和取消意向。仅空闲且无审批时固定材料、持久化投递编号，再对外发送。忙时拒绝新单，不打断、不预排下一单。
3. 宿主受理只说明信号送达。插件接单事务提交即业务开工。首单切板、返工换轮、续做沿用原轮。普通任务未成功注入固定版本材料，必须在启动模型前阻断。接单超时只提醒，撤销由 Manager 决定。
4. 对应回合确已结束，Adapter 才能提交原答或明确的异常证据。Core 提交后确认收件。`REPLIED` 可以是提问或文字自述失败，`ERROR`、`INTERRUPTED` 仅表示宿主明确的执行事实。收件后由 Manager 审阅，Relay 不自动派下一单。

`recover` 只核实原投递或恢复收件。确认中断后，用户和 Manager 决定续做才使用 `resume`，新投递关联原投递，原会话只接收续做信号。澄清、返工和无交付重做都产生下一轮草稿，等待显式发送。详见[接单至收件](access-design.md#从绑定到收件)。

## 包与依赖

[ENG-ADR-01](engineering-adr.md#eng-adr-01) · [ENG-ADR-02](engineering-adr.md#eng-adr-02)

采用单 Go Module，按技术职责分包。下表是目标目录及写入范围。只在有实际实现时创建目录。职责归属按[并行分工](#分工与集成)执行。

| 目录 | 职责 | 禁止越界 |
| --- | --- | --- |
| `cmd/relay/` | 统一入口，按运行角色装配依赖 | 不实现业务决策 |
| `internal/contract/` | 跨进程消息、共享标识、错误码与编解码样例 | 不集中存放所有 Go 接口，不依赖具体实现 |
| `internal/core/` | 权限、任务状态、队列消费、恢复决策、通知条件 | 不导入 SQLite 驱动或宿主 SDK |
| `internal/store/sqlite/` | 单连接、原子写入、材料版本、迁移、附件引用 | 不决定任务是否通过，不调用外部宿主 |
| `internal/supervisor/`、`internal/ipc/` | 实例锁、子进程生命周期、UDS 帧与异步关联 | 不自行重投任务，不解释业务状态 |
| `internal/mcp/`、`internal/cli/`、`internal/notify/` | Manager 工具、用户控制命令、桌面提醒 | 不旁路 Core 改库或代替用户审批 |
| `internal/adapter/kimi/`、`plugins/kimi-code/` | Kimi 宿主通信、绑定、定向注入、准确收件 | 不读取其他工位或无关聊天，不裁决 |
| `tests/` | 跨包、跨进程与恢复场景 | 单包测试随包维护，独立验收由验收方管理 |

**接口由消费方定义。** 例如 Core 定义它需要的原子存储操作，SQLite 包按相同签名实现，入口完成装配。Core 单测可替换存储和通信实现。传输对象放在 `contract`，包内类型留在使用它的包。禁止通过共享包反向引入 Core、驱动或 SDK。未来按真实接入需要增加 Codex、DSH 适配器。

### 工具链与直接依赖

开发基线为 Go 1.27.5，已核对本机 `darwin/arm64` 工具链。具体模块版本在 RL-101 时由集成负责人核对并写入 `go.mod`、`go.sum`。历史 Node.js 与 Python 原型保留各自运行方式。

| 用途 | 选型 |
| --- | --- |
| SQL、嵌入、SQLite 驱动 | `database/sql`、`embed`、`modernc.org/sqlite` |
| 日志与文件滚动 | `log/slog`、`gopkg.in/natefinch/lumberjack.v2` |
| MCP 与配置 | `github.com/modelcontextprotocol/go-sdk/mcp`、`github.com/pelletier/go-toml/v2` |
| CLI、进程、通信、测试 | `flag`、`os/exec`、`os/signal`、`net`、`encoding/json`、`testing` |

## 存储与升级

[ENG-ADR-04](engineering-adr.md#eng-adr-04) · [ENG-ADR-05](engineering-adr.md#eng-adr-05) · [ENG-ADR-06](engineering-adr.md#eng-adr-06)

所有工作区共用 SQLite，按 `workspace_id` 隔离。仅 Core 进程内的 Store 访问业务库。Store 设置 `MaxOpenConns=1`、`MaxIdleConns=1`，同一时刻最多使用一个连接。业务 SQL 按资源放入 `internal/store/sqlite/sql/` 下的 `.sql` 文件，迁移单独放在 `internal/store/sqlite/migrations/`，两者均用 `go:embed` 编入程序。

### 决策与原子性

Core 决定允许执行的业务动作，Store 将一个动作封装成一次完整的事务操作。以普通新任务接单为例，Core 校验入口与绑定，交给 Store 的是带预期版本的接单请求。Store 在事务内复核有效投递与版本，归档已结旧任务，切换当前板，更新轮次，记录接单和幂等结果。任一步失败全部回滚。若撤销先提交，迟到的接单不得切板。

- 事务内部只经该 `sql.Tx` 查询和写入。再次向 `sql.DB` 申请唯一连接可能等到自身释放。禁止嵌套事务或持事务等待宿主回包。
- 变更操作由程序在首次调用前分配稳定 `request_id`。每次先检查当前权限，再按工作区、调用方和适用的绑定查重。同号同内容返回原结果或未决编号，异内容冲突。换连接不换幂等键。
- `dispatch_id` 标识一次授权执行。投递前落库，接单与交付分别去重。数据库查重不能代替宿主启动前的去重。未知结果只核实，严禁按超时新发任务。
- SQLite 保存结构化状态、正文版本、裁决及审计依据。附件先写完并校验，再事务性登记固定版本、相对路径与摘要。缺失或摘要冲突显式报错。半成品和进度留在宿主工程，Relay 不回滚工作区。

### 随版本向前迁移

脚本命名如 `V001__init.sql`。历史以 `schema_migrations` 为唯一依据，至少记录版本、脚本名、校验值和执行时间。已发布脚本只读，修正通过新增版本完成。

1. Core 取得实例锁并打开数据库。新库初始化迁移历史，加载内嵌脚本，按版本号排序。
2. 先核对历史与脚本。重复版本、历史脚本缺失或校验不符、数据库版本超出程序支持范围都应停止启动。不得跳过异常继续执行。
3. 对每个待应用版本，在同一事务中执行脚本并写入对应历史。失败回滚该版本并停止，已提交的旧版本保留。修复后从首个未完成版本继续。
4. 全部通过才开放服务。再次用同版本启动不重复执行。没有自动降级，也不同时维护 `PRAGMA user_version`。

校验算法和脚本字节约定由首个迁移实现固定并纳入回归。校验只用于发现历史文件意外改变。

## 运行与排障

[ENG-ADR-07](engineering-adr.md#eng-adr-07) · [ENG-ADR-08](engineering-adr.md#eng-adr-08) · [ENG-ADR-09](engineering-adr.md#eng-adr-09) · [ENG-ADR-10](engineering-adr.md#eng-adr-10)

### 目录与配置

默认根目录为 `~/.squid-relay/`。用户可不提供 `config.toml`。配置只管运行参数，修改后重启生效。注册、绑定、工位、任务与历史均由业务库维护。

```text
~/.squid-relay/
├── config.toml
├── data/
│   ├── relay.db
│   └── attachments/
├── logs/
│   ├── core.log
│   └── communication.log
└── run/
    ├── relay.sock
    └── relay.lock
```

以下为配置示例。队列容量与接单提醒时长用于演示，尚未实测定值。日志部分为一期建议默认值。

```toml
[core]
queue_capacity = 1024

[dispatch]
accept_timeout = "120s"

[log]
level = "info"
max_size_mb = 50
max_backups = 10
max_age_days = 7
compress = true
```

### 启停与故障恢复

| 命令或事件 | 预期行为 |
| --- | --- |
| `relay start` / `relay run` | 分别为后台和前台模式。使用同一实例锁与启动流程。未获锁即退出，不能清理其他实例的套接字 |
| 启动 | 校验配置、持锁、打开数据库并迁移、监听 UDS、拉起通信子进程。连接就绪后按原编号核实未决投递 |
| `relay status` | 展示实例及通信进程状态，不触发任务恢复 |
| `relay manager register` | 用户在本地注册 Manager，建立专属工作区接入。强制注销也只开放给用户 CLI |
| `relay stop`、`SIGTERM`、`SIGINT` | 拒绝新请求、停止外发和继续拉起子进程，暂停新收件。排空已入队事件并提交或回滚事务，回收子进程，关闭数据库与 UDS，最后释放锁 |
| `relay restart` | 完成停机后重新启动，读取新配置 |
| 通信子进程异常退出 | Core 保持运行并自动重启，连续失败时退避。淘汰旧连接，恢复监听与核实，不为内部重启通知用户 |
| Core 崩溃 | 子进程失去父连接后停止投递并退出。用户手动重启 Core，也可由外部守护程序托管 `relay run` |
| Worker 宿主离线 | 保留未决，桌面提醒并允许 Manager 查询。用户恢复宿主，Manager 调用 `recover`。不代为重启宿主或重发任务 |

正常退出返回 0，异常退出返回非零。Relay 停机不等待外部 Worker 完工，也不中断它。排队中的业务变更仍要复核停机状态，不能借排空队列发起新执行。仅已提交的事实能在重启后恢复。入队未落库的回执按原编号补收，无充分证据就保留未决。

### 错误与日志

进程内保留 Go 原生错误链。跨进程只传请求号、稳定字符串码和可安全展示的短消息。接收方按码分支。示例中的错误码仅演示格式，具体码表由公共契约维护。

```json
{"request_id":"Q7","error":{"code":"WORKER_BUSY","message":"目标会话正在执行其他任务"}}
```

| 类别 | 例子 | 调用方处理 |
| --- | --- | --- |
| 参数 | 缺少编号、格式无效 | 修正请求，不产生业务变更 |
| 业务 | 会话忙、绑定冲突、审阅版本过期 | 返回具体约束，重读或稍后显式决定 |
| 通信 | 宿主离线、回包丢失 | 区分明确拒收和未知结果。未知按原号核实 |
| 系统 | 事务失败、文件写入错误 | 保留已提交事实，报告故障。未确认提交时不宣称成功 |

两个进程各自用 `slog` 输出 JSON 行，Lumberjack 独占各自的滚动文件。DEBUG 记录检查与耗时，INFO 记录生命周期和状态变化，WARN 记录超时与冲突，ERROR 记录需排查的故障。按需携带 `request_id / workspace_id / task_id / round_id / dispatch_id / session_id / binding_id`。对同一投递可按 `dispatch_id` 合并两端记录，再以请求号定位具体交互。

**概要只描述操作、结果和必要的诊断信息。** 不写任务正文、模型原答、附件内容、凭证、一次性码或原始报文。异常链中的宿主输出也须过滤。日志删除不影响 SQLite 审计历史。备份清理随文件创建或滚动触发，低流量时可能晚于保留天数。

## 分工与集成

[ENG-ADR-11](engineering-adr.md#eng-adr-11)

`main` 保留已验收的稳定基线，`develop` 负责日常集成。`v0.0.0` 保持原位。下表为计划，任务号用于协调开发，不表示已派发。RL-008 至 RL-011 仍是[接入验证路线](access-design.md#rl-008-至-rl-011)。

| 任务 | 负责人及分支 | 主要交付 |
| --- | --- | --- |
| RL-101 | 集成负责人 · `develop` | 工程骨架、入口装配、公共消息和错误契约、依赖清单、测试替身与示例 |
| RL-102、RL-103 | Codex · `feature/core` | `store/sqlite` 与 `core`，先存储与迁移，再接业务状态和队列 |
| RL-104 | DeepSeek · `feature/communication` | `supervisor`、`ipc`，父子管理、双向通信和故障恢复 |
| RL-105 | 另一 Codex 会话 · `feature/manager` | `mcp`、`cli`、`notify`，多会话接入与用户控制 |
| RL-106 | Kimi Code · `feature/kimi` | `adapter/kimi` 和 `plugins/kimi-code`，真实宿主投递与收件 |
| RL-107 | 集成负责人协调各模块 | 未决恢复、桌面提醒和中断处理联调。各自修改所负责的包 |
| RL-108 | 集成负责人 · `develop` | 联合验证、安装与使用说明、向独立验收方交付 |

RL-101 形成共同提交后，从该提交为四条功能分支分别建立 Git worktree。每个开发会话使用自己的目录、临时数据库和套接字。工作树隔离代码，运行数据仍需单独隔离。模块作者用替身并行开发，不依赖其他开发会话在线。公共契约、依赖或入口需要变更时先经黑板交由集成负责人协调。

各分支提交变更与单测结果，在黑板报告提交号、验证命令、结果和未决风险。集成负责人审查后合入 `develop`，先联通存储、Core 与 IPC，再连 Manager 和 Kimi。独立验收由项目负责人组织，依据契约设计用例，开发方只接收问题现象。完整验收通过后再合入 `main` 并考虑标记 `v0.1.0`。

## 验收顺序

P1–P4 只覆盖[原型实际验证过的路径](access-design.md#kimi-code-桌面端验证)。优先验证以下三项，均待真实客户端取证。可以与基础设施开发并行。

| 编号 | 操作 | 通过依据 |
| --- | --- | --- |
| P5 | 启动一次服务，同一 Manager 工作区打开两个真实会话，各自读取同一稿件并尝试相反裁决 | 两个会话操作同一工作区，只有首个有效裁决提交，另一个收到冲突提示并须重新读取。只有一个 Core 和一个通信子进程 |
| P6 | 分别模拟缺材料、接单回包丢失和 Hook 失败，重复提交同一信号 | 失败路径没有裸编号进入模型，重复信号不新增执行。须能观察实际启动次数，不能用没有回执推断零启动 |
| P7 | 让目标在预检时忙碌，或在预检通过后、发送前转忙 | 能明确拒收，不打断、不排队。原任务结束后也没有迟发执行。结果不明时只核实，不宣称通过 |

联调覆盖首次建库、老库迁移及校验失败，双实例互斥，满队列下收件，子进程崩溃与旧回报，Core 停机后补收，审批提醒与用户中断。最后在绑定会话完成一笔可旁观的派工、接单、收件、澄清或返工、再投递、验收和下一单切板。按原编号核实无重复执行、无版本覆盖、无正文进入运行日志。设计评审通过与真实宿主通过分别记录。
