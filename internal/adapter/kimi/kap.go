package kimi

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

type KAPConfig struct {
	BaseURL string
	Token   string
	HostID  string
	Client  *http.Client
}

type KAPHost struct {
	base   string
	token  string
	hostID string
	client *http.Client
}

type kapInstance struct {
	Product string `json:"product"`
	Host    string `json:"host"`
	Port    int    `json:"port"`
}

// LoadKAP explicitly resolves one local Desktop instance. It does not run as a
// package init or background probe; tests supply an isolated runtime root.
func LoadKAP(runtimeRoot, hostID string) (*KAPHost, error) {
	entries, err := os.ReadDir(filepath.Join(runtimeRoot, "server", "instances"))
	if err != nil {
		return nil, c.Failure(c.Unavailable)
	}
	var instances []kapInstance
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".json" {
			continue
		}
		raw, err := os.ReadFile(filepath.Join(runtimeRoot, "server", "instances", entry.Name()))
		if err != nil {
			return nil, c.Failure(c.Unavailable)
		}
		var instance kapInstance
		if json.Unmarshal(raw, &instance) == nil && instance.Product == "kimi-code-desktop" && instance.Host == "127.0.0.1" {
			instances = append(instances, instance)
		}
	}
	if len(instances) != 1 || instances[0].Port < 1 || instances[0].Port > 65535 {
		return nil, fmt.Errorf("%w: expected one local desktop", ErrConflict)
	}
	token, err := os.ReadFile(filepath.Join(runtimeRoot, "server.token"))
	if err != nil {
		return nil, c.Failure(c.Unavailable)
	}
	return NewKAPHost(KAPConfig{
		BaseURL: "http://127.0.0.1:" + strconv.Itoa(instances[0].Port) + "/api/v1/sessions/",
		Token:   strings.TrimSpace(string(token)), HostID: hostID,
	})
}

func NewKAPHost(config KAPConfig) (*KAPHost, error) {
	base, err := url.Parse(config.BaseURL)
	if err != nil || base.Scheme != "http" || base.User != nil || base.RawQuery != "" || base.Fragment != "" {
		return nil, c.Failure(c.InvalidRequest)
	}
	host := base.Hostname()
	ip := net.ParseIP(host)
	if host != "localhost" && (ip == nil || !ip.IsLoopback()) {
		return nil, c.Failure(c.InvalidRequest)
	}
	if !strings.HasSuffix(base.Path, "/api/v1/sessions/") || strings.TrimSpace(config.Token) == "" || config.HostID == "" {
		return nil, c.Failure(c.InvalidRequest)
	}
	client := config.Client
	if client == nil {
		client = &http.Client{Timeout: 8 * time.Second}
	}
	clone := *client
	clone.CheckRedirect = func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse }
	client = &clone
	return &KAPHost{base: config.BaseURL, token: config.Token, hostID: config.HostID, client: client}, nil
}

type kapSession struct {
	ID                 string `json:"id"`
	CWD                string `json:"cwd"`
	WorkspaceID        string `json:"workspace_id"`
	HostID             string `json:"host_id"`
	Archived           *bool  `json:"archived"`
	Activity           string `json:"activity"`
	PendingInteraction string `json:"pending_interaction"`
}

type kapEnvelope struct {
	Code int            `json:"code"`
	Data jsontext.Value `json:"data"`
}

func (h *KAPHost) request(ctx context.Context, method, sessionID, suffix string, input any) (jsontext.Value, error) {
	if !validToken(sessionID) {
		return nil, c.Failure(c.InvalidRequest)
	}
	var body []byte
	var err error
	if input != nil {
		body, err = json.Marshal(input)
		if err != nil {
			return nil, c.Failure(c.InvalidRequest)
		}
	}
	req, err := http.NewRequestWithContext(ctx, method, h.base+url.PathEscape(sessionID)+suffix, bytes.NewReader(body))
	if err != nil {
		return nil, c.Failure(c.InvalidRequest)
	}
	req.Header.Set("Authorization", "Bearer "+h.token)
	req.Header.Set("Accept", "application/json")
	if input != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	response, err := h.client.Do(req)
	if err != nil {
		if method != http.MethodPut && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if method == http.MethodPut {
			return nil, fmt.Errorf("%w: prompt transport failed", ErrUncertain)
		}
		return nil, fmt.Errorf("%w: desktop request failed", ErrOffline)
	}
	defer response.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(response.Body, maxPluginFrame+1))
	if err != nil || len(raw) > maxPluginFrame {
		return nil, fmt.Errorf("%w: invalid desktop response", ErrConflict)
	}
	if response.StatusCode == http.StatusNotFound || response.StatusCode == http.StatusGone {
		return nil, ErrMissing
	}
	if response.StatusCode == http.StatusConflict {
		if method == http.MethodPut {
			return nil, fmt.Errorf("%w: prompt conflict has no execution evidence", ErrUncertain)
		}
		return nil, fmt.Errorf("%w: session read conflict", ErrConflict)
	}
	if method != http.MethodPut && (response.StatusCode == http.StatusUnauthorized || response.StatusCode == http.StatusForbidden) {
		return nil, fmt.Errorf("%w: desktop HTTP status %d", ErrPermission, response.StatusCode)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		if method == http.MethodPut {
			return nil, fmt.Errorf("%w: desktop prompt rejected without a usable receipt", ErrUncertain)
		}
		return nil, fmt.Errorf("%w: desktop HTTP status %d", ErrOffline, response.StatusCode)
	}
	var envelope kapEnvelope
	if json.Unmarshal(raw, &envelope) != nil || envelope.Code != 0 || len(envelope.Data) == 0 {
		return nil, fmt.Errorf("%w: invalid desktop envelope", ErrConflict)
	}
	return envelope.Data, nil
}

func (h *KAPHost) session(ctx context.Context, id c.SessionID) (kapSession, error) {
	raw, err := h.request(ctx, http.MethodGet, string(id), "", nil)
	if err != nil {
		return kapSession{}, err
	}
	var session kapSession
	if json.Unmarshal(raw, &session) != nil {
		return kapSession{}, fmt.Errorf("%w: invalid session", ErrConflict)
	}
	return session, nil
}

func (h *KAPHost) matchSession(got kapSession, expected c.Session) error {
	if expected.Terminal != TerminalType || expected.Host != h.hostID || got.ID != string(expected.SessionID) || got.WorkspaceID == "" || got.HostID != "" || filepath.Clean(got.CWD) != filepath.Clean(expected.Project) {
		return fmt.Errorf("%w: session identity mismatch", ErrConflict)
	}
	if got.Archived == nil || *got.Archived {
		return ErrMissing
	}
	return nil
}

func (h *KAPHost) Verify(ctx context.Context, expected c.Session) error {
	got, err := h.session(ctx, expected.SessionID)
	if err != nil {
		return err
	}
	return h.matchSession(got, expected)
}

func (h *KAPHost) Inspect(ctx context.Context, expected c.Session) (c.SessionState, error) {
	got, err := h.session(ctx, expected.SessionID)
	if err != nil {
		if errors.Is(err, ErrMissing) {
			return c.Missing, nil
		}
		if errors.Is(err, ErrOffline) {
			return c.Offline, nil
		}
		return c.Unknown, err
	}
	if err := h.matchSession(got, expected); err != nil {
		if errors.Is(err, ErrMissing) {
			return c.Missing, nil
		}
		return c.Unknown, err
	}
	if got.PendingInteraction != "" && got.PendingInteraction != "none" {
		return c.Approval, nil
	}
	switch got.Activity {
	case "idle":
		if got.PendingInteraction == "none" {
			return c.Idle, nil
		}
	case "turn", "running", "busy":
		return c.Busy, nil
	}
	return c.Unknown, nil
}

func (h *KAPHost) Offer(ctx context.Context, expected c.Session, offer Offer) (c.Offered, error) {
	fresh, err := h.session(ctx, expected.SessionID)
	if err != nil {
		return c.Offered{DispatchID: offer.Delivery.DispatchID, Disposition: c.Rejected}, err
	}
	if err := h.matchSession(fresh, expected); err != nil {
		return c.Offered{DispatchID: offer.Delivery.DispatchID, Disposition: c.Rejected}, err
	}
	if fresh.Activity != "idle" || fresh.PendingInteraction != "none" {
		return c.Offered{DispatchID: offer.Delivery.DispatchID, Disposition: c.Rejected}, ErrBusy
	}
	request := struct {
		Content []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		} `json:"content"`
		Delivery string `json:"delivery"`
	}{Delivery: "queue"}
	request.Content = append(request.Content, struct {
		Type string `json:"type"`
		Text string `json:"text"`
	}{Type: "text", Text: offer.Signal})
	raw, err := h.request(ctx, http.MethodPut, string(expected.SessionID), "/prompts/"+url.PathEscape(string(offer.Delivery.DispatchID)), request)
	if err != nil {
		return c.Offered{DispatchID: offer.Delivery.DispatchID, Disposition: c.Uncertain}, err
	}
	var accepted struct {
		PromptID string `json:"prompt_id"`
	}
	if json.Unmarshal(raw, &accepted) != nil || accepted.PromptID != string(offer.Delivery.DispatchID) {
		return c.Offered{DispatchID: offer.Delivery.DispatchID, Disposition: c.Uncertain}, fmt.Errorf("%w: prompt association mismatch", ErrUncertain)
	}
	return c.Offered{DispatchID: offer.Delivery.DispatchID, Disposition: c.Received, PromptID: accepted.PromptID}, nil
}

func (h *KAPHost) Turns(ctx context.Context, expected c.Session) ([]Turn, error) {
	fresh, err := h.session(ctx, expected.SessionID)
	if err != nil {
		return nil, err
	}
	if err := h.matchSession(fresh, expected); err != nil {
		return nil, err
	}
	raw, err := h.request(ctx, http.MethodGet, string(expected.SessionID), "/agents/main/turns?page_size=6", nil)
	if err != nil {
		return nil, err
	}
	var result struct {
		Turns []Turn `json:"turns"`
	}
	if json.Unmarshal(raw, &result) != nil {
		return nil, fmt.Errorf("%w: invalid turns response", ErrConflict)
	}
	return result.Turns, nil
}

var _ Host = (*KAPHost)(nil)
