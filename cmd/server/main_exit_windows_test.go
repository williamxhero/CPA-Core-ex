package main

import (
	"os/exec"
	"syscall"

	"golang.org/x/sys/windows"
)

var serverExitProcessAttrs = syscall.SysProcAttr{CreationFlags: windows.DETACHED_PROCESS}

func useServerExitTestConsole(command *exec.Cmd) {
	command.SysProcAttr = &syscall.SysProcAttr{
		CreationFlags: windows.CREATE_NEW_CONSOLE,
		HideWindow:    true,
	}
}
