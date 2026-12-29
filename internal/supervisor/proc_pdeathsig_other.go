//go:build !windows && !linux

package supervisor

import "syscall"

func setParentDeathSignal(attr *syscall.SysProcAttr) {}
