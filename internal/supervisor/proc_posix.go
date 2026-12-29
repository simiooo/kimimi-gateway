//go:build !windows

package supervisor

import (
	"errors"
	"os"
	"os/exec"
	"syscall"
)

// configureProcessGroup places the child in its own process group (PGID == PID)
// so grandchildren (shells, git, MCP servers) can be signalled together, and
// asks the kernel to kill the child if the Gateway dies unexpectedly.
func configureProcessGroup(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true
	setParentDeathSignal(cmd.SysProcAttr)
}

// terminateGroup sends SIGTERM (graceful) or SIGKILL to the entire process group.
// ESRCH (group already gone) is treated as success for idempotent stops.
func terminateGroup(pid int, graceful bool) error {
	if pid <= 0 {
		return nil
	}
	sig := syscall.SIGKILL
	if graceful {
		sig = syscall.SIGTERM
	}
	err := syscall.Kill(-pid, sig)
	if errors.Is(err, syscall.ESRCH) {
		return nil
	}
	return err
}

func exitCodeAndSignal(ps *os.ProcessState) (int, string) {
	if ps == nil {
		return 0, ""
	}
	if ws, ok := ps.Sys().(syscall.WaitStatus); ok && ws.Signaled() {
		return -1, ws.Signal().String()
	}
	return ps.ExitCode(), ""
}

// processAlive reports whether a process with the given pid currently exists.
func processAlive(pid int) bool {
	if pid <= 0 {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}
