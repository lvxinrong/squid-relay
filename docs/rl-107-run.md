# RL-107 本机离线运行与复验

从一份完整的 Relay 源码即可运行 I3。源码目录可以改名，也可以是没有 Git 元数据的压缩包解压目录。测试启动真实 Relay 父子进程、本机模拟 KAP 和独立 Python Hook。无需安装插件、登录模型或连接真实桌面。

## 准备环境

- macOS，允许创建本机 IPv4 回环监听和 Unix 套接字，`/private/tmp` 可写。脚本使用系统 `sh`、`mktemp` 和 `/usr/bin/python3`，还会从 PATH 调用 `python3` 生成测试 overlay。
- Go 1.27.5，使用本机工具链。`all` 和 `race` 需要支持 Go 竞态检测的环境，包括 C 编译器和启用的 cgo。`all` 还需要 Node.js，复验使用 Node 24，无需 npm install。
- 先备好 `go.mod` 和 `go.sum` 对应的模块缓存。有联网权限的准备环境可在源码根目录运行 `go mod download`，再用 `go mod verify` 检查缓存。离线机器可通过 `GOMODCACHE` 指向已准备好的缓存绝对路径。用 `go env GOMODCACHE` 核对实际位置。脚本在切换 HOME 前取得该路径，运行时关闭模块下载、远程校验服务、自动工具链下载和 Go 工作区。

## 运行

在当前源码根目录执行。建议先跑 `o04` 核对两单闭环，再做全量和五轮竞态回归。

```sh
sh tests/rl107/testdata/i3/run.sh o04
sh tests/rl107/testdata/i3/run.sh all
sh tests/rl107/testdata/i3/run.sh race
```

| 入口 | 覆盖范围 | 成功时核对 |
|---|---|---|
| `o04`（默认） | 正式二进制启停、两单闭环和重启复读 | `TestI3Binary`、`TestI3O04` 通过，末行 `I3 o04 passed, source unchanged` |
| `all` | 正式入口、I3 全组、Go 全量普通及 race、两组 vet、Python、Node 回执和 P3 离线 | I3 全组 14 个顶层、21 个子用例。另有一次独立的正式入口预检。Python 4+4 项、Node 3 项和 P3 通过 |
| `race` | 正式二进制、测试二进制、测试驱动均开启竞态检测，完整 I3 串行五轮 | 70 个顶层、105 个子用例，无竞态报告 |

成功退出码为 0，未知模式为 2，构建、校验或测试失败返回非零。`all` 在 I3 组通过后会继续收集各项独立回归结果。请检查最终退出码，即使最后一组成功，前面也可能有失败。

## 实际运行的源码

脚本从自身位置确定项目根目录，直接复制当前磁盘文件，包含已保存的未提交改动和新增源码。开头打印源目录、独立临时目录和本次源码 SHA-256。摘要按相对路径及文件内容计算。每次都使用新的 `/private/tmp/i3.XXXXXX/src` 构建。成功退出前再次核对原目录和副本，两者都应匹配开头的摘要。

复制时排除 `.git`、`node_modules`、`__pycache__`、`.venv`、`.DS_Store`、`.env`、`.env.*`、`*.test` 及根目录下的 `relay`、`relay.exe`、`bin`、`coverage.out`。其余路径遇到符号链接或特殊文件会停止，避免跟随到源码之外。测试期间不要修改源码，重定向日志时请选择项目目录外的位置。

## 正常链路和故障判据

1. `TestI3Binary` 使用未经 overlay 的正式入口，验证 run、start、status、restart、stop、单实例、私钥缺失拒绝启动和恢复。父进程在实例锁保护下打开 SQLite，Supervisor 拉起同一可执行文件的通信子进程。
2. 另一份测试二进制仅替换用户确认、桌面展示并加入断点和计数。`rl107i2,rl107i3` 标签复用进程和 SDK 驱动，只选择 I3 测试。Kimi Adapter、KAPHost、PluginServer 与 Hook 均来自本份源码。
3. O04 显式注册工作区 A、B，两个 SDK 客户端共用 A，B 读取 A 的派单应得到 FORBIDDEN。Worker 绑定指定 Session。模拟 KAP 收到 PUT 后，独立执行 `/usr/bin/python3 -I -B ./hooks/entry.py`。同工程的另一会话和重复信号均退出 2，无正文。
4. 目标会话首次接单后注入材料。模拟宿主结束回合，Adapter 从最近六回合中核实投递并提交原答。双端审阅一胜一冲突，赢家同号重放，第二单接单后才切板。服务重启后复读两份回执及第一条裁决。

O04 应出现 `PUT=2 Hook=5 released=2 starts=2 Submit=2` 和 `receipts=2 reviews=1 display=0`。5 次 Hook 包括绑定、非目标会话、首次接单、重复信号和第二单。PID、编号和裁决赢家会变化。starts 仅统计模拟宿主的启动次数。

- `TestI3NoInjection/accept-reply` 在接单提交后丢失响应。原单仍为 `pending=true`、`running`，可查 `injection_blocked`，提醒落库且只展示一次。重复信号不放行，累计 1 次 PUT、0 次模拟启动、0 份回执。
- `TestI3Offline` 在原 Adapter 和重建 Adapter 上分别模拟首次报告到达前失败、提交后丢回包。四组均须同号补报并停止轮询，首次离线只留 1 条事件。显式核实恢复后再离线，累计 2 条事件、2 次提醒，仍只有 1 次 PUT、1 次模拟启动、1 份回执。
- `TestI3QueuedHostIsIneligible` 是 P7 反例。模拟宿主若在最终检查后转忙并接纳排队，回空闲后仍可能执行。该测试通过表示识别出了不合格宿主。真实客户端的阻断、忙时拒收、审批语义和桌面可见性仍需另验。running 不能单独证明审批解除。

## 失败定位和清理

- 先确认输出的源目录和摘要。若提示源文件变化或符号链接，核对改动并从稳定、完整的源码目录重跑。缺依赖时核对 `go version`、`go env GOMODCACHE` 和模块缓存。监听失败时检查回环和 UDS 权限。
- 每例使用全新的私有 `/private/tmp/s2.*` 作为 HOME。`.squid-relay/config.toml` 只指定测试端口、容量 1、120 秒接单超时和模拟 KAP。脚本不会安装插件。请勿传入真实宿主目录或凭证。
- 成功时回收进程、套接字、测试 HOME、源码副本和编译缓存。失败时保留本次临时目录。按首个失败用例打印的路径查看其 `.squid-relay/logs/core.log`、`communication.log` 与计数。若出现 `TestConcurrentReview` 的 `server_test.go:42` 五秒关停超时，保留首次输出并单列记录。
- 只对本次输出中确认配对的测试 HOME 和二进制执行 status 或 stop。确认进程已退出后，仅清理本次打印的临时路径。不要批量删除同前缀目录，也不要分享凭证、数据库、原文或完整 Hook 状态。
