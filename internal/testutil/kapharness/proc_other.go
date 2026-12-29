//go:build windows

package kapharness

import (
	"os"
	"os/exec"
)

func configureProc(cmd *exec.Cmd) {}

func terminateGroup(pid int, graceful bool) {
	p, err := os.FindProcess(pid)
	if err == nil {
		_ = p.Kill()
	}
}
