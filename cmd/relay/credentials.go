package main

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/json/v2"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/lvxinrong/squid-relay/internal/cli"
	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/core"
)

func privateRead(path string) ([]byte, error) {
	st, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return nil, c.Failure(c.Forbidden)
	}
	return os.ReadFile(path)
}

// A reader sees either the previous complete file or the next complete file.
func publish(path string, raw []byte) error {
	dir := filepath.Dir(path)
	f, err := os.CreateTemp(dir, ".pending-*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	if _, err = f.Write(raw); err == nil {
		err = f.Sync()
	}
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func codeKey(data string) ([]byte, error) {
	path := filepath.Join(data, "code.key")
	key, err := privateRead(path)
	if errors.Is(err, os.ErrNotExist) {
		if _, e := os.Lstat(filepath.Join(data, "relay.db")); !errors.Is(e, os.ErrNotExist) {
			return nil, c.Failure(c.Unavailable)
		}
		key = make([]byte, 32)
		rand.Read(key)
		err = publish(path, key)
	}
	if err != nil {
		return nil, err
	}
	if len(key) != 32 {
		return nil, c.Failure(c.Unavailable)
	}
	return key, nil
}

type credential struct {
	Project   string        `json:"project"`
	Workspace c.WorkspaceID `json:"workspace_id"`
	Token     string        `json:"token"`
	Active    bool          `json:"active"`
	Revoked   bool          `json:"revoked,omitzero"`
	ExpiresAt time.Time     `json:"expires_at,omitzero"`
}

func (rec credential) valid() bool {
	return rec.Workspace != "" && rec.Token != "" && !rec.Revoked && (rec.ExpiresAt.IsZero() || time.Now().Before(rec.ExpiresAt))
}

type credentials struct {
	path     string
	mu       sync.Mutex // single writer, in the instance-lock-owning parent only
	confirm  func(context.Context, string) error
	register func(context.Context, c.RequestID, core.Workspace) error
}

func (s *credentials) read() (map[c.RequestID]credential, error) {
	raw, err := privateRead(s.path)
	if errors.Is(err, os.ErrNotExist) {
		return make(map[c.RequestID]credential), nil
	}
	if err != nil {
		return nil, err
	}
	return c.DecodeObject[map[c.RequestID]credential](raw)
}

func (s *credentials) provision(ctx context.Context, in cli.Registration) (c.WorkspaceID, error) {
	if strings.TrimSpace(string(in.ID)) == "" || s.confirm == nil || s.register == nil {
		return "", c.Failure(c.InvalidRequest)
	}
	project, err := canonicalProject(in.Project)
	if err != nil {
		return "", err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err = ctx.Err(); err != nil {
		return "", err
	}
	records, err := s.read()
	if err != nil {
		return "", err
	}
	rec, exists := records[in.ID]
	if exists && rec.Project != project {
		return "", c.Failure(c.Conflict)
	}
	if exists && !rec.valid() {
		return "", c.Failure(c.Forbidden)
	}
	if exists && rec.Active {
		return rec.Workspace, nil
	}
	prompt := fmt.Sprintf("确认注册 Manager 工作区 %q？该工作区内的所有会话将共享 Manager 权限。", project)
	if s.confirm(ctx, prompt) != nil || ctx.Err() != nil {
		return "", c.Failure(c.Forbidden)
	}
	if current, err := canonicalProject(in.Project); err != nil || current != project {
		return "", c.Failure(c.Conflict)
	}
	save := func() error {
		records[in.ID] = rec
		body, err := json.Marshal(records)
		if err != nil {
			return err
		}
		return publish(s.path, body)
	}
	if !exists {
		rec = credential{Project: project, Workspace: c.WorkspaceID(rand.Text()), Token: rand.Text()}
		if err = save(); err != nil {
			return "", err
		}
	}
	// A lost commit reply leaves a non-authenticating record. Retry with the
	// same key and the same workspace even if the parent restarted in between.
	if err = s.register(ctx, in.ID, core.Workspace{ID: rec.Workspace, Project: rec.Project}); err != nil {
		return "", err
	}
	rec.Active = true
	if err = save(); err != nil {
		return "", c.Failure(c.OutcomeUnknown)
	}
	return rec.Workspace, nil
}

func (s *credentials) verify(ctx context.Context, bearer string) (c.WorkspaceID, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	records, err := s.read()
	if err != nil || bearer == "" {
		return "", c.Failure(c.Forbidden)
	}
	var found c.WorkspaceID
	for _, rec := range records {
		if !rec.Active || subtle.ConstantTimeCompare([]byte(bearer), []byte(rec.Token)) != 1 {
			continue
		}
		if found != "" || !rec.valid() {
			return "", c.Failure(c.Forbidden)
		}
		found = rec.Workspace
	}
	if found == "" {
		return "", c.Failure(c.Forbidden)
	}
	return found, nil
}
