package cli

import (
	"context"
	"os/exec"
)

// ConfirmMac asks on the local desktop, without taking an answer from
// command-line flags or redirected stdin. A cancelled or unavailable dialog
// denies the operation. The prompt is data, never AppleScript source.
func ConfirmMac(ctx context.Context, prompt string) error {
	const script = `on run argv
display dialog (item 1 of argv) with title "Squid Relay" buttons {"取消", "确认"} default button "取消" cancel button "取消" with icon caution
end run`
	return exec.CommandContext(ctx, "/usr/bin/osascript", "-e", script, prompt).Run()
}
