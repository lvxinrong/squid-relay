# RL-107 本机离线运行与复验

本说明适用于 I3 的联合工作树。一次执行会建空 HOME，启动真实 Relay 父子进程、本机模拟 KAP 和短命 Python Hook，完成两单后自动关停。无需安装插件、配置真实 KAP、启用桌面或登录模型。不要在真实会话粘贴测试信号。

## 从零跑两单

在 macOS 上准备 Go 1.27.5 及已缓存的 go.mod 依赖、Git、shasum、Python 3 和可用的 `/usr/bin/python3`。完整回归另用 Node 24。测试需要本机 IPv4 回环和 Unix 套接字权限。先确认五棵工作树同级，保留交付的未提交文件。默认清单位于 `/Users/lv/codex-workspace/reviews/relay-rl-107-i3-input/r2/SHA256SUMS`。如工作区位置不同，设置 `RL107_WORKSPACE` 指向含 reviews 的绝对目录。

```sh
cd /Users/lv/lv_repo/squid-relay
sh tests/rl107/testdata/i3/run.sh o04
```

脚本执行以下操作。

1. 校验第二轮清单的 SHA-256（`1db294b717418de640b5d6c45cefdc3cd4e8ef3ea44dbbf1a72e871fb4ca37a9`），导出 `1d22f8d` 到 `/private/tmp/i3.XXXXXX/src`，按清单分别从主树、`-core`、`-communication`、`-manager` 和 `-kimi` 取 126 项并逐项核对，含 Core 新增的 `internal/core/report_test.go`。仅额外复制 I3 测试和测试构建脚本。设置 `GOPROXY=off`，隔离 HOME、缓存和临时目录。
2. 直接 `go build ./cmd/relay`，执行 TestI3Binary。验证前台 run、后台 start、status、restart、stop、单实例、私钥缺失拒绝启动和恢复。父进程先取得实例锁，再打开 SQLite。Supervisor 启动同一可执行文件的通信子进程并分配连接代号。
3. 另建测试二进制。只在测试构建中替换确认和桌面展示并加入屏障与计数。I2 标签复用进程、SDK 和控制帧驱动，`-run '^TestI3…'` 只选 I3 用例。没有挂载 I2 终端。正式 Kimi Adapter、KAPHost、插件服务器和 Python 文件均来自校验清单。
4. 每例重新创建私有实例。通过 control.sock 显式注册 A、B，两个 MCP SDK 客户端使用 A 的临时凭证，B 读取 A 派单须得到 FORBIDDEN。建板、登记 Worker，将一次性绑定信号交给项目内指定的原生测试 Session。模拟 KAP 收到指定会话的 PUT 后，独立运行 `/usr/bin/python3 -I -B ./hooks/entry.py`。同工程另一个会话和已放行信号的重复调用均退出 2，无正文。
5. 验证 Python 仅在首次允许执行时注入材料。夹具模拟宿主回合结束，Adapter 读取最近六回合，按真实投递和回合证据交卷。两端读同一原文并发批阅，只有一条裁决，赢家同号重放。第二单接单后才切换当前任务。整个服务重启后再次读两份回执和第一条裁决。

**预期输出**　两个测试均 PASS。O04 的计数应包含 `PUT=2 Hook=5 released=2 starts=2 Submit=2` 和 `receipts=2 reviews=1 display=0`。5 次 Hook 包括绑定、非目标会话、首次接单、重复信号、第二单。末行 `I3 o04 passed, 126 inputs unchanged`。PID、生成的编号和赢家会变化。starts 仅统计模拟宿主按 Hook 放行启动的回合。

## 扩展回归

```sh
sh tests/rl107/testdata/i3/run.sh all
sh tests/rl107/testdata/i3/run.sh race
```

- `all` 包括 I3 正常与故障组、Go 普通及 race 全量回归、vet、Python 两组、Node 回执和 P3 离线回归。`race` 将测试驱动和两个二进制都开启竞态检测，I3 连续五轮。故障组会对本例经私有控制端核对过的进程发信号。禁止将二进制变量改指正在使用的实例。
- `TestI3QueuedHostIsIneligible` 是 P7 反例。模拟宿主若在最终空闲检查后转忙并接纳排队，回空闲后仍可能执行。这里 PASS 表示识别了不合格宿主。
- `TestI3NoInjection/accept-reply` 在接单提交后丢失响应。原派单须保持 `pending=true` 和 `running`，可查 `injection_blocked`，提醒落库且只展示一次。重复信号仍被阻断，累计 1 次 PUT、0 次放行、0 次模拟启动、0 份回执。
- `TestI3Offline` 分别在原 Adapter 和重建 Adapter 上模拟首次报告到达前失败、提交后丢回包。四组均须同号补报且停止轮询，首次离线只留 1 条事件。显式核实恢复后再离线，累计 2 条事件、2 次提醒，仍只有 1 次 PUT、1 次模拟启动、1 份回执。
- 仅检验正式接口与程序行为。真实宿主是否可靠执行 Hook 并阻断裸信号、忙时是否排队、真实凭证及审批语义、桌面可见性和历史覆盖仍需另验。正常答复不通知。待核实的任务保留原编号，勿以新号重投。running 不能单独证明审批解除。

## 实例位置和故障检查

每个测试实例使用新建的 `/private/tmp/s2.*`，权限 0700。其 `.squid-relay/config.toml` 只配置临时回环端口、容量 1、120 s 接单超时和测试 KAP 的绝对 runtime_root、host_id。`host/kap/server/instances` 下仅一个本机描述，token 位于同一临时 runtime_root。插件状态目录与 `run/kimi.sock` 仅传给本例 Python 进程。拒绝将真实目录、令牌或登录状态复制进测试环境。

测试检查旧 PID 消失、正常退出后 UDS 清理及日志哨兵。成功会清除测试 HOME、导出副本和编译缓存。失败时按输出中的隔离路径定位首个断点，先查 `logs/core.log`、`logs/communication.log` 和用例计数。需要手动检查时，只在确认打印的隔离 HOME 与相应测试二进制配对后，带该 HOME 执行 status 或 stop。不要用默认 HOME 处理测试残留，不要上传凭证、原文、数据库或完整 Hook 状态。清单不符时停止并核对对应交付。MCP 清理阶段若出现 `server_test.go:42` 的 5 秒超时，保留首次证据，交 RL-107-M 单列处理。

