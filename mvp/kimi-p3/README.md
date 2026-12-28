# Kimi 桌面试验 · P3 注入与 P4 回执

使用 [Kimi 插件 0.3.0](../../plugins/kimi-code/README.md) 和桌面实例的本机 KAP。P4 沿用 P3 信号格式，任务编号仍以 P3- 开头。无 MCP，不注册全局 Stop。

## 操作

在仓库根目录运行。只读查板用 `node mvp/kimi-p3/desktop.mjs show <投递编号>`，只打开已落盘的 receipt.json。

- `node mvp/kimi-p3/desktop.mjs collect <投递编号>` 补收已经受理的任务，不发新消息。有回执时复用原文件。
- `node mvp/kimi-p3/desktop.mjs send-one <会话ID>` 会新建任务、消耗一次模型调用并自动收件。每次运行都是新投递。仅在指定的本机空闲测试会话上使用。失败时检查原任务，避免重复派发。
- 离线回归用 `node --test mvp/kimi-p3/receipt.test.mjs` 和 `node mvp/kimi-p3/offline.mjs`。

## 回执边界

Relay 将试验材料写到用户目录 `~/.squid-relay/probes/kimi-p3/<投递编号>/`。KAP 受理与插件占用分别记录在 accepted.json 和 claimed.json。两者都不能代替交付结果。

适配器只查询对应会话主 Agent 最近六个回合。按 user_message.prompt_ids 和精确信号匹配，限单条输入、单个最终文本、正常结束的回合。接口返回的其他内容（包括推理、调试信息和无关回合）不写入回执。receipt.json 采用原子创建，状态为 pending_review，验收由 Manager 决定。

本地试验默认等待约 60 秒，超时不撤销、不重发。超出六个回合、合并输入、多条回答或接口受理结果不明时，当前试验无法自动恢复。尚未验证生产环境的正式授权、MCP 和多轮任务。
