//go:build windows

package adb

import (
	"embed"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
)

//go:embed assets/adb.exe assets/AdbWinApi.dll assets/AdbWinUsbApi.dll
var embeddedADB embed.FS

func hideWindow(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
}

func resolveEmbeddedADB() (string, error) {
	dir := filepath.Join(os.TempDir(), "bsv-win-client-adb-37.0.3")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("create adb temp dir: %w", err)
	}
	files := []string{"adb.exe", "AdbWinApi.dll", "AdbWinUsbApi.dll"}
	for _, name := range files {
		data, err := embeddedADB.ReadFile("assets/" + name)
		if err != nil {
			return "", fmt.Errorf("read embedded %s: %w", name, err)
		}
		target := filepath.Join(dir, name)
		if info, err := os.Stat(target); err == nil && info.Size() == int64(len(data)) {
			continue
		}
		tmp := target + ".tmp"
		if err := os.WriteFile(tmp, data, 0o755); err != nil {
			return "", fmt.Errorf("write %s: %w", name, err)
		}
		if err := os.Rename(tmp, target); err != nil {
			// If another instance already placed it, check size.
			if info, statErr := os.Stat(target); statErr == nil && info.Size() == int64(len(data)) {
				_ = os.Remove(tmp)
				continue
			}
			return "", fmt.Errorf("install %s: %w", name, err)
		}
	}
	return filepath.Join(dir, "adb.exe"), nil
}
