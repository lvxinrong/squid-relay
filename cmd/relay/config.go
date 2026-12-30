package main

import (
	"bytes"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"time"

	c "github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/pelletier/go-toml/v2"
	"gopkg.in/natefinch/lumberjack.v2"
)

type settings struct {
	Core struct {
		Capacity int `toml:"queue_capacity"`
	} `toml:"core"`
	Dispatch struct {
		Timeout string `toml:"accept_timeout"`
	} `toml:"dispatch"`
	MCP struct {
		Port uint16 `toml:"port"`
	} `toml:"mcp"`
	Kimi struct {
		Root string `toml:"runtime_root"`
		Host string `toml:"host_id"`
	} `toml:"kimi"`
	Log struct {
		Level    string `toml:"level"`
		Size     int    `toml:"max_size_mb"`
		Backups  int    `toml:"max_backups"`
		Days     int    `toml:"max_age_days"`
		Compress bool   `toml:"compress"`
	} `toml:"log"`
	root    string
	timeout time.Duration
	level   slog.Level
}

func instanceRoot() (string, error) {
	home, err := os.UserHomeDir()
	if err != nil || !filepath.IsAbs(home) {
		return "", c.Failure(c.InvalidRequest)
	}
	return filepath.Join(home, ".squid-relay"), nil
}

func loadSettings(root string) (settings, error) {
	var s settings
	s.root = root
	s.Core.Capacity = 1024
	s.Dispatch.Timeout = "120s"
	s.MCP.Port = 17421
	s.Log.Level = "info"
	s.Log.Size, s.Log.Backups, s.Log.Days, s.Log.Compress = 50, 10, 7, true
	raw, err := os.ReadFile(filepath.Join(root, "config.toml"))
	if err == nil {
		if err = toml.NewDecoder(bytes.NewReader(raw)).DisallowUnknownFields().Decode(&s); err != nil {
			return s, err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return s, err
	}
	s.timeout, err = time.ParseDuration(s.Dispatch.Timeout)
	if err != nil || s.timeout < 0 || s.Core.Capacity < 1 || s.MCP.Port == 0 || s.Log.Size <= 0 || s.Log.Backups < 0 || s.Log.Days < 0 || s.level.UnmarshalText([]byte(s.Log.Level)) != nil {
		return s, c.Failure(c.InvalidRequest)
	}
	if (s.Kimi.Root == "") != (s.Kimi.Host == "") || (s.Kimi.Root != "" && !filepath.IsAbs(s.Kimi.Root)) {
		return s, c.Failure(c.InvalidRequest)
	}
	return s, nil
}

func (s settings) log(name string) (*slog.Logger, func() error) {
	out := &lumberjack.Logger{Filename: filepath.Join(s.root, "logs", name+".log"), MaxSize: s.Log.Size, MaxBackups: s.Log.Backups, MaxAge: s.Log.Days, Compress: s.Log.Compress}
	return slog.New(slog.NewJSONHandler(out, &slog.HandlerOptions{Level: s.level})), out.Close
}

func privateDir(path string) error {
	if err := os.MkdirAll(path, 0700); err != nil {
		return err
	}
	st, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !st.IsDir() || st.Mode().Perm()&0077 != 0 {
		return c.Failure(c.Forbidden)
	}
	return nil
}

func canonicalProject(path string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", c.Failure(c.InvalidRequest)
	}
	actual, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", c.Failure(c.InvalidRequest)
	}
	st, err := os.Stat(actual)
	if err != nil || !st.IsDir() {
		return "", c.Failure(c.InvalidRequest)
	}
	return actual, nil
}
