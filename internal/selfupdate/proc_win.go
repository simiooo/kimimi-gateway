//go:build windows

package selfupdate

import (
	"os/exec"
	"unsafe"

	"golang.org/x/sys/windows"
)

func prepareChildCmd(_ *exec.Cmd) {}

func killChildProc(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	_ = cmd.Process.Kill()
}

func bindChildToSupervisor(pid int) func() {
	hJob, err := windows.CreateJobObject(nil, nil)
	if err != nil || hJob == 0 {
		return nil
	}
	info := windows.JOBOBJECT_EXTENDED_LIMIT_INFORMATION{}
	info.BasicLimitInformation.LimitFlags = windows.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
	_, err = windows.SetInformationJobObject(hJob, windows.JobObjectExtendedLimitInformation, uintptr(unsafe.Pointer(&info)), uint32(unsafe.Sizeof(info)))
	if err != nil {
		_ = windows.CloseHandle(hJob)
		return nil
	}
	hProc, err := windows.OpenProcess(windows.PROCESS_SET_QUOTA|windows.PROCESS_TERMINATE, false, uint32(pid))
	if err != nil {
		_ = windows.CloseHandle(hJob)
		return nil
	}
	defer func() { _ = windows.CloseHandle(hProc) }()
	if err := windows.AssignProcessToJobObject(hJob, hProc); err != nil {
		_ = windows.CloseHandle(hJob)
		return nil
	}
	return func() { _ = windows.CloseHandle(hJob) }
}
