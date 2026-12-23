//go:build !windows

package adb

import (
	"errors"
	"os/exec"
)

func hideWindow(cmd *exec.Cmd) {}

func resolveEmbeddedADB() (string, error) {
	return "", errors.New("embedded adb is only bundled in Windows builds; please install adb in PATH")
}
