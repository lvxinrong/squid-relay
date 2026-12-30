package supervisor_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/lvxinrong/squid-relay/internal/contract"
	"github.com/lvxinrong/squid-relay/internal/ipc"
	"github.com/lvxinrong/squid-relay/internal/supervisor"
)

const (
	helperModeEnv         = "RELAY_RL104_HELPER"
	helperSocketEnv       = "RELAY_RL104_SOCKET"
	helperStopFileEnv     = "RELAY_RL104_STOP_FILE"
	helperTriggerEnv      = "RELAY_RL104_TRIGGER_FILE"
	helperStartLogEnv     = "RELAY_RL104_START_LOG"
	helperFirstFileEnv    = "RELAY_RL104_FIRST_FILE"
	helperAttemptsEnv     = "RELAY_RL104_ATTEMPTS"
	helperCallbackEnv     = "RELAY_RL104_CALLBACK_FILE"
	helperCallbackSentEnv = "RELAY_RL104_CALLBACK_SENT_FILE"
	helperParentLockEnv   = "RELAY_RL104_PARENT_LOCK"
	helperChildPIDEnv     = "RELAY_RL104_CHILD_PID_FILE"
	helperReconnectEnv    = "RELAY_RL104_RECONNECT_TRIGGER"
)

// TestMain doubles as the test-only helper executable. Only processes that
// this test suite starts are asked to crash, ignore signals or make callbacks.
func TestMain(m *testing.M) {
	if mode := os.Getenv(helperModeEnv); mode != "" {
		os.Exit(runHelper(mode))
	}
	os.Exit(m.Run())
}

func runHelper(mode string) int {
	switch mode {
	case "stay":
		return helperStay()
	case "callback":
		return helperCallback()
	case "reconnect":
		return helperReconnect()
	case "crash-after-connect":
		return helperCrashAfterConnect()
	case "drop-once":
		return helperDropOnce()
	case "ignore-term":
		return helperIgnoreTerm()
	case "parent-helper":
		return helperParent()
	case "never-connect":
		time.Sleep(10 * time.Minute)
		return 0
	default:
		fmt.Fprintln(os.Stderr, "unknown RL-104 helper mode")
		return 2
	}
}

func helperObservation(_ context.Context, _ contract.Caller, req contract.Request) ([]byte, error) {
	if req.Method != contract.Recover {
		return nil, contract.Failure(contract.InvalidRequest)
	}
	delivery, err := contract.DecodeObject[contract.Delivery](req.Payload)
	if err != nil {
		return nil, err
	}
	return contract.EncodeResult(req.ID, contract.Observation{
		DispatchID: delivery.DispatchID, Observation: "running",
	})
}

func helperStay() int {
	conn, err := supervisor.ConnectChild(context.Background(), supervisor.ChildConfig{
		SocketPath: os.Getenv(helperSocketEnv),
		Handler:    helperObservation,
		ParentPID:  os.Getppid(),
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper stay connect failed:", err)
		return 2
	}
	<-conn.Context().Done()
	if path := os.Getenv(helperStopFileEnv); path != "" {
		_ = writeMarker(path, "stopped\n")
	}
	return 0
}

func helperCallback() int {
	conn, err := supervisor.ConnectChild(context.Background(), supervisor.ChildConfig{
		SocketPath: os.Getenv(helperSocketEnv),
		Handler:    helperObservation,
		ParentPID:  os.Getppid(),
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper callback connect failed:", err)
		return 2
	}
	go func() {
		delivery := contract.Delivery{BindingID: "B1", DispatchID: "D1"}
		meta := ipc.RequestMeta{
			Session: contract.Session{Terminal: "kimi", Host: "H1", Project: "proj-a", SessionID: "S-adapter"},
			Turn: ipc.TurnMeta{
				Delivery: delivery, ID: "T-callback", Outcome: contract.Replied, PromptID: "P-callback", Mode: contract.ModeResume,
			},
		}
		if sentPath := os.Getenv(helperCallbackSentEnv); sentPath != "" {
			_ = writeMarker(sentPath, "sent\n")
		}
		_, callErr := conn.RequestWithMeta(conn.Context(), contract.Adapter, meta, "C-callback", contract.Submit, contract.Receipt{
			Delivery: delivery, TurnID: "T-callback", Outcome: contract.Replied, Answer: "synthetic reply",
		})
		result := "ok\n"
		if callErr != nil {
			result = errorMarker(callErr)
		}
		if path := os.Getenv(helperCallbackEnv); path != "" {
			_ = writeMarker(path, result)
		}
	}()
	<-conn.Context().Done()
	return 0
}

func helperReconnect() int {
	cfg := supervisor.ChildConfig{
		SocketPath: os.Getenv(helperSocketEnv),
		Handler:    helperObservation,
		ParentPID:  os.Getppid(),
	}
	first, err := supervisor.ConnectChild(context.Background(), cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper reconnect first connect failed:", err)
		return 2
	}
	trigger := os.Getenv(helperReconnectEnv)
	if trigger == "" {
		fmt.Fprintln(os.Stderr, "helper reconnect trigger is empty")
		return 2
	}
	for {
		if _, err := os.Stat(trigger); err == nil {
			break
		}
		select {
		case <-first.Context().Done():
			return 0
		case <-time.After(10 * time.Millisecond):
		}
	}
	second, err := supervisor.ConnectChild(context.Background(), cfg)
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper reconnect second connect failed:", err)
		return 3
	}
	<-second.Context().Done()
	return 0
}

func helperCrashAfterConnect() int {
	_ = appendLine(os.Getenv(helperStartLogEnv), fmt.Sprintf("%d %d\n", time.Now().UnixNano(), os.Getpid()))
	conn, err := supervisor.ConnectChild(context.Background(), supervisor.ChildConfig{
		SocketPath: os.Getenv(helperSocketEnv),
		Handler:    helperObservation,
		ParentPID:  os.Getppid(),
	})
	if err != nil {
		return 2
	}
	_ = conn
	trigger := os.Getenv(helperTriggerEnv)
	for {
		if _, err := os.Stat(trigger); err == nil {
			// Leave without replying or closing gracefully: a test-only crash.
			return 23
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func helperDropOnce() int {
	first, err := claimFirstFile(os.Getenv(helperFirstFileEnv))
	if err != nil {
		return 2
	}
	handler := helperObservation
	if first {
		handler = func(_ context.Context, _ contract.Caller, req contract.Request) ([]byte, error) {
			if req.Method == contract.Recover {
				_ = appendLine(os.Getenv(helperAttemptsEnv), "attempt\n")
				os.Exit(23)
			}
			return nil, contract.Failure(contract.InvalidRequest)
		}
	}
	conn, err := supervisor.ConnectChild(context.Background(), supervisor.ChildConfig{
		SocketPath: os.Getenv(helperSocketEnv),
		Handler:    handler,
		ParentPID:  os.Getppid(),
	})
	if err != nil {
		return 2
	}
	<-conn.Context().Done()
	return 0
}

func helperIgnoreTerm() int {
	signal.Ignore(syscall.SIGTERM)
	conn, err := supervisor.ConnectChild(context.Background(), supervisor.ChildConfig{
		SocketPath: os.Getenv(helperSocketEnv),
		Handler:    helperObservation,
		ParentPID:  os.Getppid(),
	})
	if err != nil {
		return 2
	}
	<-conn.Context().Done()
	select {}
}

func helperParent() int {
	parent, err := supervisor.StartParent(context.Background(), supervisor.ParentConfig{
		LockPath:   os.Getenv(helperParentLockEnv),
		SocketPath: os.Getenv(helperSocketEnv),
		Child: helperChildSpec("stay", map[string]string{
			helperSocketEnv:   os.Getenv(helperSocketEnv),
			helperStopFileEnv: os.Getenv(helperStopFileEnv),
		}),
		Handler: parentObservationHandler,
	})
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper parent start failed:", err)
		return 2
	}
	if err := writeMarker(os.Getenv(helperChildPIDEnv), fmt.Sprintf("%d\n", parent.Status().ChildPID)); err != nil {
		fmt.Fprintln(os.Stderr, "helper parent pid file failed:", err)
		return 3
	}
	// The outer test intentionally kills this process with SIGKILL.
	select {}
}

func errorMarker(err error) string {
	var fault *contract.Fault
	if errors.As(err, &fault) {
		return "error:" + string(fault.Code) + "\n"
	}
	return "error:" + err.Error() + "\n"
}

func writeMarker(path, content string) error {
	if path == "" {
		return nil
	}
	return os.WriteFile(path, []byte(content), 0o600)
}

func appendLine(path, line string) error {
	if path == "" {
		return nil
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	_, writeErr := file.WriteString(line)
	closeErr := file.Close()
	return errors.Join(writeErr, closeErr)
}

// claimFirstFile uses O_EXCL so exactly one helper launch takes the
// "drop the first request" role.
func claimFirstFile(path string) (bool, error) {
	if path == "" {
		return false, errors.New("empty first-claim path")
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		if errors.Is(err, os.ErrExist) {
			return false, nil
		}
		return false, err
	}
	_, writeErr := file.WriteString("claimed\n")
	closeErr := file.Close()
	return true, errors.Join(writeErr, closeErr)
}

// helperEnv strips inherited RL-104 helper variables so a test parent cannot
// accidentally cause a grandchild to start in the wrong role.
func helperEnv(values map[string]string) []string {
	env := os.Environ()
	filtered := env[:0]
	for _, entry := range env {
		key, _, _ := strings.Cut(entry, "=")
		if strings.HasPrefix(key, "RELAY_RL104_") {
			continue
		}
		filtered = append(filtered, entry)
	}
	for key, value := range values {
		filtered = append(filtered, key+"="+value)
	}
	return filtered
}

func helperChildSpec(mode string, values map[string]string) supervisor.ChildSpec {
	all := make(map[string]string, len(values)+1)
	for key, value := range values {
		all[key] = value
	}
	all[helperModeEnv] = mode
	return supervisor.ChildSpec{Path: os.Args[0], Env: helperEnv(all)}
}
