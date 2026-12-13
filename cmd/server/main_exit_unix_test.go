//go:build unix

package main

import (
	"os/exec"
	"syscall"
)

var serverExitProcessAttrs = syscall.SysProcAttr{Setsid: true}

func useServerExitTestConsole(_ *exec.Cmd) {}
