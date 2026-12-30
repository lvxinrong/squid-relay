package sqlite

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

func relative(w c.WorkspaceID, ref string) string {
	return filepath.Join(fmt.Sprintf("%x", sha256.Sum256([]byte(w))), ref)
}

// Stage copies bytes into a private, content-addressed workspace directory.
// Only a committed material version makes this reference visible to a worker.
func (s *Store) Stage(ctx context.Context, w c.WorkspaceID, r io.Reader) (string, error) {
	if w == "" {
		return "", c.Failure(c.InvalidRequest)
	}
	dir := relative(w, "")
	if err := os.MkdirAll(filepath.Join(s.root, dir), 0700); err != nil {
		return "", err
	}
	f, err := os.CreateTemp(filepath.Join(s.root, dir), ".upload-*")
	if err != nil {
		return "", err
	}
	defer os.Remove(f.Name())
	defer f.Close()
	h := sha256.New()
	if _, err = io.Copy(io.MultiWriter(f, h), r); err != nil {
		return "", err
	}
	if err = f.Sync(); err != nil {
		return "", err
	}
	if err = f.Close(); err != nil {
		return "", err
	}
	ref := hex.EncodeToString(h.Sum(nil))
	if err = os.Link(f.Name(), filepath.Join(s.root, dir, ref)); err != nil && !errors.Is(err, os.ErrExist) {
		return "", err
	}
	return ref, s.CheckAttachment(ctx, w, ref)
}

func (s *Store) CheckAttachment(ctx context.Context, w c.WorkspaceID, ref string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(ref) != sha256.Size*2 {
		return c.Failure(c.InvalidRequest)
	}
	if _, err := hex.DecodeString(ref); err != nil {
		return c.Failure(c.InvalidRequest)
	}
	f, err := os.OpenInRoot(s.root, relative(w, ref))
	if err != nil {
		return fmt.Errorf("missing attachment: %w", err)
	}
	defer f.Close()
	h := sha256.New()
	if _, err = io.Copy(h, f); err != nil {
		return err
	}
	if hex.EncodeToString(h.Sum(nil)) != ref {
		return errors.New("attachment digest mismatch")
	}
	return nil
}
