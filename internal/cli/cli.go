// Package cli implements the local user entrypoint. Only cmd/relay should
// wire it to the supervisor and the privileged Core control channel.
package cli

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"unicode"

	c "github.com/lvxinrong/squid-relay/internal/contract"
)

type Status struct {
	CorePID          int
	CommunicationPID int
}

type Registration struct {
	ID      c.RequestID
	Project string
}

type Removal struct {
	ID        c.RequestID
	Workspace c.WorkspaceID
	Worker    c.WorkerID
	Binding   c.BindingID
	Reason    string
}

// Control is bound to one instance root (config, data, logs, lock and UDS)
// at assembly. Stop waits for shutdown and lock release. RegisterManager
// provisions the workspace credential privately; it must never return it
// on stdout. ForceUnregister must compare the current binding atomically.
type Control interface {
	Start(context.Context) error
	Stop(context.Context) error
	Status(context.Context) (Status, error)
	RegisterManager(context.Context, Registration) (c.WorkspaceID, error)
	ForceUnregister(context.Context, Removal) error
}

type CLI struct {
	Control Control
	Out     io.Writer
	// Confirm must obtain an independent user decision. Nil fails closed.
	Confirm func(context.Context, string) error
}

var errUsage = errors.New("本地命令参数无效")

// Run accepts the full argument slice after the executable name. Foreground
// run and __communication remain separate roles owned by cmd/relay.
func (cli CLI) Run(ctx context.Context, args []string) error {
	if len(args) == 0 || cli.Control == nil || cli.Out == nil {
		return errUsage
	}
	if len(args) == 1 {
		switch args[0] {
		case "start":
			return cli.Control.Start(ctx)
		case "stop":
			return cli.Control.Stop(ctx)
		case "restart":
			if err := cli.Control.Stop(ctx); err != nil {
				return err
			}
			if err := ctx.Err(); err != nil {
				return err
			}
			return cli.Control.Start(ctx)
		case "status":
			state, err := cli.Control.Status(ctx)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintf(cli.Out, "core_pid=%d communication_pid=%d\n", state.CorePID, state.CommunicationPID)
			return err
		}
	}
	if len(args) < 2 || cli.Confirm == nil {
		return errUsage
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	id := flags.String("request-id", "", "重试沿用原号")
	switch {
	case args[0] == "manager" && args[1] == "register":
		project := flags.String("project", "", "Manager 专属宿主目录")
		if flags.Parse(args[2:]) != nil || flags.NArg() != 0 || !filepath.IsAbs(*project) {
			return errUsage
		}
		path, err := filepath.EvalSymlinks(*project)
		if err != nil {
			return errUsage
		}
		info, err := os.Stat(path)
		if err != nil || !info.IsDir() {
			return errUsage
		}
		key, err := cli.authorize(ctx, *id, fmt.Sprintf("确认注册 Manager 专属工作区 %q？", path))
		if err != nil {
			return err
		}
		ws, err := cli.Control.RegisterManager(ctx, Registration{ID: key, Project: path})
		if err != nil {
			return err
		}
		if strings.TrimSpace(string(ws)) == "" {
			return c.Failure(c.OutcomeUnknown)
		}
		_, err = fmt.Fprintf(cli.Out, "workspace_id=%q\n", ws)
		return err
	case args[0] == "worker" && args[1] == "unregister":
		force := flags.Bool("force", false, "立即使旧绑定失效")
		ws := flags.String("workspace", "", "工作区编号")
		worker := flags.String("worker", "", "工位编号")
		binding := flags.String("binding", "", "当前绑定编号")
		reason := flags.String("reason", "", "注销原因")
		if flags.Parse(args[2:]) != nil || flags.NArg() != 0 || !*force ||
			!validID(*ws) || !validID(*worker) || !validID(*binding) || strings.TrimSpace(*reason) == "" {
			return errUsage
		}
		msg := fmt.Sprintf("确认强制注销工作区 %q 的工位 %q（绑定 %q）？旧绑定立即失效，宿主执行不会停止。", *ws, *worker, *binding)
		key, err := cli.authorize(ctx, *id, msg)
		if err != nil {
			return err
		}
		return cli.Control.ForceUnregister(ctx, Removal{key, c.WorkspaceID(*ws), c.WorkerID(*worker), c.BindingID(*binding), *reason})
	default:
		return errUsage
	}
}

func validID(s string) bool {
	return s != "" && strings.TrimSpace(s) == s && strings.IndexFunc(s, unicode.IsControl) < 0
}

func (cli CLI) authorize(ctx context.Context, id, prompt string) (c.RequestID, error) {
	if id == "" {
		id = rand.Text()
	}
	if !validID(id) {
		return "", errUsage
	}
	if err := cli.Confirm(ctx, prompt); err != nil {
		return "", c.Failure(c.Forbidden)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	// Make the key available before the first possible commit, even when
	// the control channel loses its reply.
	if _, err := fmt.Fprintf(cli.Out, "request_id=%s\n", id); err != nil {
		return "", err
	}
	return c.RequestID(id), nil
}
