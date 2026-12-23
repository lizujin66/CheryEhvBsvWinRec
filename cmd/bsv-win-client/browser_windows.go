//go:build windows

package main

import (
	"os"
	"os/exec"
	"path/filepath"
)

func openAppWindow(url string) {
	// Prefer Chromium Edge or Chrome in standalone desktop app-window mode (--app=URL).
	candidates := []string{
		filepath.Join(os.Getenv("ProgramFiles(x86)"), "Microsoft", "Edge", "Application", "msedge.exe"),
		filepath.Join(os.Getenv("ProgramFiles"), "Microsoft", "Edge", "Application", "msedge.exe"),
		filepath.Join(os.Getenv("ProgramFiles"), "Google", "Chrome", "Application", "chrome.exe"),
		filepath.Join(os.Getenv("ProgramFiles(x86)"), "Google", "Chrome", "Application", "chrome.exe"),
		filepath.Join(os.Getenv("LocalAppData"), "Google", "Chrome", "Application", "chrome.exe"),
	}
	for _, bin := range candidates {
		if bin == "" {
			continue
		}
		if info, err := os.Stat(bin); err == nil && !info.IsDir() {
			cmd := exec.Command(bin, "--app="+url, "--window-size=1360,860")
			if cmd.Start() == nil {
				return
			}
		}
	}
	// Fallback to system default browser
	_ = exec.Command("rundll32", "url.dll,FileProtocolHandler", url).Start()
}
