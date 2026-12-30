package mcp

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"strings"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
)

// Prepare freezes one logical call before any I/O. Retain the returned
// parameters across retries and reconnects; call Prepare again only for a
// new intent. The client owns durable storage if it needs restart recovery.
func Prepare(method c.Method, payload any) (*sdk.CallToolParams, error) {
	return prepareCall(c.RequestID(rand.Text()), method, payload)
}

func prepareCall(id c.RequestID, method c.Method, payload any) (*sdk.CallToolParams, error) {
	body, err := c.EncodeRequest(id, method, payload)
	if err != nil {
		return nil, err
	}
	r, err := c.DecodeRequest(c.Manager, body)
	if err != nil {
		return nil, err
	}
	args, err := c.DecodeObject[arguments](r.Payload)
	if err != nil {
		return nil, err
	}
	args["request_id"], err = json.Marshal(id)
	if err != nil {
		return nil, err
	}
	return &sdk.CallToolParams{Name: string(method), Arguments: args}, nil
}

// Manuscript belongs to one read, never a workspace-wide last-read cache.
type Manuscript struct {
	revision     c.Revision
	stateVersion uint64
	Answer       string
}

func ReadRound(ctx context.Context, client *sdk.ClientSession, round c.RoundID) (Manuscript, error) {
	id := c.RequestID(rand.Text())
	params, err := prepareCall(id, "round.get", c.RoundRef{RoundID: round})
	if err != nil {
		return Manuscript{}, err
	}
	res, err := client.CallTool(ctx, params)
	if err != nil || len(res.Content) != 1 {
		return Manuscript{}, c.Failure(c.Unavailable)
	}
	text, ok := res.Content[0].(*sdk.TextContent)
	if !ok {
		return Manuscript{}, c.Failure(c.InvalidRequest)
	}
	resp, err := c.DecodeResponse(id, []byte(text.Text))
	if err != nil {
		return Manuscript{}, err
	}
	if resp.Error != nil {
		return Manuscript{}, c.Failure(resp.Error.Code)
	}
	if res.IsError {
		return Manuscript{}, c.Failure(c.InvalidRequest)
	}
	return decodeManuscript(round, resp.Result)
}

func decodeManuscript(round c.RoundID, raw []byte) (Manuscript, error) {
	// RoundView.version identifies the input material. Deliberately leave
	// it out of the projection so it can never stand in for a reply.
	var view struct {
		TaskID       c.TaskID     `json:"task_id"`
		RoundID      c.RoundID    `json:"round_id"`
		ReplyVersion c.DispatchID `json:"reply_version"`
		StateVersion uint64       `json:"state_version"`
		Status       string       `json:"status"`
		Receipt      c.Receipt    `json:"receipt"`
	}
	if json.Unmarshal(raw, &view) != nil || view.RoundID != round || view.TaskID == "" ||
		view.Status != "pending_review" || view.StateVersion == 0 ||
		strings.TrimSpace(string(view.ReplyVersion)) == "" || view.ReplyVersion != view.Receipt.DispatchID ||
		view.Receipt.Outcome != c.Replied || view.Receipt.Answer == "" {
		return Manuscript{}, c.Failure(c.InvalidRequest)
	}
	return Manuscript{
		revision:     c.Revision{TaskID: view.TaskID, RoundID: view.RoundID, Version: string(view.ReplyVersion)},
		stateVersion: view.StateVersion,
		Answer:       view.Receipt.Answer,
	}, nil
}

func (m Manuscript) Review(decision c.Decision, comment string) (*sdk.CallToolParams, error) {
	return Prepare("round.review", c.Review{Revision: m.revision, ExpectedStateVersion: m.stateVersion, Decision: decision, Comment: comment})
}
