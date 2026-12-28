// Command relay is the single entry point for the CLI and both process roles.
package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"os/signal"
	"runtime/debug"
	"syscall"
)

const usage = `relay — 本地 Agent 协作工具

  relay version     显示构建版本
  relay help        显示帮助

RL-101 工程基线。服务与管理命令尚未接入。
`

// Service implementations are provided by the corresponding feature branches.
// Never default to running Core for an unknown or unconfigured role.
type runFunc func(context.Context, []string) error
type entrypoints struct {
	core, communication, cli runFunc
}

func (e entrypoints) run(ctx context.Context, args []string, out, errOut io.Writer) int {
	if len(args) == 0 {
		fmt.Fprint(out, usage)
		return 0
	}
	var run runFunc
	switch args[0] {
	case "help", "--help", "-h":
		fmt.Fprint(out, usage)
		return 0
	case "version", "--version":
		version := "devel"
		if build, ok := debug.ReadBuildInfo(); ok && build.Main.Version != "" && build.Main.Version != "(devel)" {
			version = build.Main.Version
		}
		fmt.Fprintln(out, "relay", version)
		return 0
	case "run":
		run = e.core
	case "__communication":
		run = e.communication
	case "start", "stop", "restart", "status", "manager", "worker":
		run = e.cli
	default:
		fmt.Fprintln(errOut, "未知命令。使用 relay help 查看帮助。")
		return 2
	}
	if run == nil {
		fmt.Fprintln(errOut, "RL-101 尚未接入该命令。")
		return 1
	}
	if err := run(ctx, args); err != nil {
		fmt.Fprintln(errOut, "命令执行失败。")
		return 1
	}
	return 0
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := entrypoints{}.run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}
