package mcp

import (
	"strings"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// Only tool discovery lives here. DecodeRequest(Manager, ...) remains
// authoritative for both the method allowlist and the command body.
type command struct {
	method      c.Method
	change      bool
	fields      string // ? marks optional fields
	description string
}

var catalog = []command{
	{"workspace.get", false, "", "查看本工作区。"},
	{"workspace.overview", false, "", "查看本区待办和提醒摘要。"},
	{"board.create", true, "name description?", "建立空板。"},
	{"board.get", false, "board_id", "查看黑板。"},
	{"board.list", false, "", "列出本区黑板。"},
	{"board.update", true, "board_id name description?", "修改黑板说明。"},
	{"worker.register", true, "board_id terminal_type project", "登记待绑定工位，由用户在指定会话绑定。"},
	{"worker.unregister", true, "worker_id", "申请普通注销，执行中等待收件。"},
	{"worker.get", false, "worker_id", "查看工位。"},
	{"worker.list", false, "", "列出本区工位。"},
	{"worker.inspect", false, "worker_id", "实时检查工位，不启动任务。"},
	{"task.create", true, "body attachment_refs?", "创建草稿。保留返回轮次的 task_id、round_id 和材料 version 供下发。"},
	{"task.update", true, "task_id body attachment_refs?", "更新草稿。下发时使用本次返回轮次的材料 version。"},
	{"task.get", false, "task_id", "查看任务。"},
	{"task.list", false, "", "列出本区任务。"},
	{"task.assign", true, "task_id board_id", "指定工位，返回任务，不下发。材料版本沿用草稿轮次。"},
	{"task.cancel", true, "task_id", "取消任务，不中断宿主。"},
	{"round.get", false, "round_id", "读取轮次。version 是材料号。仅当 status 为 pending_review、receipt.outcome 为 REPLIED 且非空 reply_version 等于 receipt.dispatch_id 时，审阅 receipt.answer 原文，保留同次读取的 task_id、round_id、reply_version 和 state_version。"},
	{"round.list", false, "task_id", "列出任务轮次。"},
	{"round.review", true, "task_id round_id version expected_state_version decision comment?", "按实际审阅的同一次 round.get 提交 task_id、round_id、version = reply_version、expected_state_version = state_version。禁止使用材料号。冲突后须重读并重新决定，不自动重提。"},
	{"round.abort", true, "round_id reason", "终止无交付轮次，不停止宿主。"},
	{"round.redo", true, "round_id reason", "为无交付轮次创建重做草稿。"},
	{"dispatch.send", true, "task_id round_id version", "用待发草稿轮次的 task_id、round_id 和材料 version 显式下发，结果未知时只核实原单。"},
	{"dispatch.get", false, "dispatch_id", "查询投递记录。"},
	{"dispatch.list", false, "round_id", "列出该轮投递。"},
	{"dispatch.revoke", true, "dispatch_id", "撤销未接单投递。"},
	{"dispatch.recover", true, "dispatch_id", "按原编号核实，不重发。"},
	{"dispatch.resume", true, "dispatch_id", "用户和 Manager 同意后，对已确认中断的原单发起续做。"},
}

func (cmd command) tool() *sdk.Tool {
	properties := map[string]any{
		"request_id": map[string]any{"type": "string", "minLength": 1, "description": "同一操作重试沿用原号。"},
	}
	required := []string{}
	for field := range strings.FieldsSeq(cmd.fields) {
		name, optional := strings.CutSuffix(field, "?")
		if !optional {
			required = append(required, name)
		}
		switch name {
		case "attachment_refs":
			properties[name] = map[string]any{"type": "array", "items": map[string]string{"type": "string"}}
		case "decision":
			properties[name] = map[string]any{"type": "string", "enum": []c.Decision{c.Approve, c.Clarify, c.Rework}}
		case "expected_state_version":
			properties[name] = map[string]any{"type": "integer", "minimum": 1}
		default:
			properties[name] = map[string]string{"type": "string"}
		}
	}
	desc := cmd.description
	if cmd.change {
		desc += " 省略 request_id 只分配新号，携号才提交。重试复用原号和参数。"
	}
	return &sdk.Tool{Name: string(cmd.method), Description: desc, InputSchema: map[string]any{
		"type": "object", "properties": properties, "required": required, "additionalProperties": false,
	}}
}
