//go:build windows

package supervisor

import (
	"os"
	"os/exec"
)

// configureProcessGroup is a no-op on Windows: process group signalling is not
// available through the standard library without Job Objects.
func configureProcessGroup(cmd *exec.Cmd) {}

// terminateGroup falls back to killing the process directly on Windows.
func terminateGroup(pid int, graceful bool) error {
	if pid <= 0 {
		return nil
	}
	proc, err := os.FindProcess(pid)
	if err != nil {
		return nil
	}
	return proc.Kill()
}

func exitCodeAndSignal(ps *os.ProcessState) (int, string) {
	if ps == nil {
		return 0, ""
	}
	return ps.ExitCode(), ""
}

func processAlive(pid int) bool {
	return false
}
