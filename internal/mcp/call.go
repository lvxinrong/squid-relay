package mcp

import (
	"context"
	"crypto/rand"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"strings"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

type arguments = map[string]jsontext.Value

func encode(id c.RequestID, method c.Method, payload arguments) ([]byte, error) {
	raw, err := json.Marshal(payload, json.Deterministic(true))
	if err != nil {
		return nil, c.Failure(c.InvalidRequest)
	}
	body, err := c.EncodeRequest(id, method, jsontext.Value(raw))
	if err != nil {
		return nil, err
	}
	_, err = c.DecodeRequest(c.Manager, body)
	return body, err
}

// Use the SDK raw handler so duplicate keys and uint64 versions reach the
// strict contract decoder without a map[string]any / float64 round trip.
func (cmd command) handler(exchange Exchange) sdk.ToolHandler {
	return func(ctx context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
		if req.Extra == nil || req.Extra.TokenInfo == nil || req.Extra.TokenInfo.UserID == "" {
			return failure("", c.Forbidden), nil
		}
		workspace := c.WorkspaceID(req.Extra.TokenInfo.UserID)
		raw := req.Params.Arguments
		if len(raw) == 0 {
			raw = []byte("{}")
		}
		args, err := c.DecodeObject[arguments](raw)
		if err != nil {
			return failure("", c.InvalidRequest), nil
		}
		var id c.RequestID
		key, supplied := args["request_id"]
		if supplied {
			if json.Unmarshal(key, &id) != nil || strings.TrimSpace(string(id)) == "" {
				return failure("", c.InvalidRequest), nil
			}
			delete(args, "request_id")
		} else {
			id = c.RequestID(rand.Text())
		}
		body, err := encode(id, cmd.method, args)
		if err != nil {
			return failure(id, c.InvalidRequest), nil
		}
		if cmd.change && !supplied {
			return result(c.Response{ID: id, Error: &c.Fault{Code: c.InvalidRequest, Message: "尚未提交。请保存本次 request_id 并携原参数提交，重试沿用同号。"}}), nil
		}
		reply, err := exchange(ctx, workspace, body)
		if err != nil {
			return failure(id, c.OutcomeUnknown), nil
		}
		r, err := c.DecodeResponse(id, reply)
		if err != nil {
			return failure(id, c.OutcomeUnknown), nil
		}
		if r.Error != nil {
			// Never echo a downstream diagnostic, even for known codes.
			r.Error = c.Failure(r.Error.Code)
			if cmd.method == "round.review" && r.Error.Code == c.Conflict {
				r.Error.Message += "。请重读稿件并重新决定，禁止自动重提。"
			}
		}
		return result(r), nil
	}
}

func failure(id c.RequestID, code c.Code) *sdk.CallToolResult {
	return result(c.Response{ID: id, Error: c.Failure(code)})
}

func result(r c.Response) *sdk.CallToolResult {
	raw, err := json.Marshal(r)
	if err != nil {
		return &sdk.CallToolResult{IsError: true, Content: []sdk.Content{&sdk.TextContent{Text: string(c.OutcomeUnknown)}}}
	}
	return &sdk.CallToolResult{IsError: r.Error != nil, StructuredContent: jsontext.Value(raw), Content: []sdk.Content{&sdk.TextContent{Text: string(raw)}}}
}
