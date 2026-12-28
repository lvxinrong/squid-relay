// These smoke tests run without a host session, network listener or user data.
package tests

import (
	"database/sql"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/pelletier/go-toml/v2"
	"gopkg.in/natefinch/lumberjack.v2"
	_ "modernc.org/sqlite"
)

func TestSQLite(t *testing.T) {
	db, err := sql.Open("sqlite", ":memory:")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	var one int
	if err := db.QueryRow("SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("SQLite: %v (%v)", one, err)
	}
}

func TestConfigAndLog(t *testing.T) {
	var cfg struct {
		MaxSize int `toml:"max_size_mb"`
	}
	if err := toml.Unmarshal([]byte("max_size_mb = 50"), &cfg); err != nil || cfg.MaxSize != 50 {
		t.Fatalf("TOML: %+v %v", cfg, err)
	}
	w := &lumberjack.Logger{Filename: filepath.Join(t.TempDir(), "core.log"), MaxSize: cfg.MaxSize}
	slog.New(slog.NewJSONHandler(w, nil)).Info("check", "request_id", "Q7")
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	line, err := os.ReadFile(w.Filename)
	if err != nil || !strings.Contains(string(line), `"request_id":"Q7"`) {
		t.Fatalf("log: %s %v", line, err)
	}
}

// Only SDK wiring. P5 still requires two real Manager sessions.
func TestStatelessMCP(t *testing.T) {
	s := mcp.NewServer(&mcp.Implementation{Name: "offline", Version: "test"}, nil)
	h := mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server { return s }, &mcp.StreamableHTTPOptions{Stateless: true, JSONResponse: true})
	body := `{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1"}}}`
	req := httptest.NewRequest(http.MethodPost, "http://127.0.0.1/mcp", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json, text/event-stream")
	out := httptest.NewRecorder()
	h.ServeHTTP(out, req)
	if out.Code != http.StatusOK || out.Header().Get("Mcp-Session-Id") != "" || !strings.Contains(out.Body.String(), "serverInfo") {
		t.Fatalf("MCP: %d %s", out.Code, out.Body)
	}
}
