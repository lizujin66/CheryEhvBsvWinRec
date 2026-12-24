package adb

import (
	"bufio"
	"io"
	"net"
	"os/exec"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestBuildRemoteBridgeCommandViaSh(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires POSIX /bin/sh")
	}
	if _, err := exec.LookPath("python3"); err != nil {
		t.Skip("python3 not available")
	}

	// Start a local echo server to act as the board's fixed-IP service.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				_, _ = io.Copy(c, c)
			}(conn)
		}
	}()
	echoPort := ln.Addr().(*net.TCPAddr).Port

	remoteCmd := buildRemoteBridgeCommand("127.0.0.1", echoPort, echoPort)
	if strings.Contains(remoteCmd, "\n") {
		t.Fatalf("remote command must be single-line, got %q", remoteCmd)
	}

	cmd := exec.Command("/bin/sh", "-c", remoteCmd)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		t.Fatalf("stdin pipe: %v", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatalf("stdout pipe: %v", err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		t.Fatalf("start /bin/sh: %v", err)
	}
	defer func() {
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
	}()

	lineCh := make(chan string, 1)
	go func() {
		sc := bufio.NewScanner(stdout)
		if sc.Scan() {
			lineCh <- strings.TrimSpace(sc.Text())
		}
	}()

	var line string
	select {
	case line = <-lineCh:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for BRIDGE_PORTS")
	}

	parts := strings.Fields(line)
	if len(parts) != 3 || parts[0] != "BRIDGE_PORTS" {
		t.Fatalf("unexpected bridge output: %q", line)
	}
	p1, err := strconv.Atoi(parts[1])
	if err != nil || p1 <= 0 {
		t.Fatalf("invalid ctrl port in %q", line)
	}

	conn, err := net.DialTimeout("tcp", "127.0.0.1:"+strconv.Itoa(p1), 3*time.Second)
	if err != nil {
		t.Fatalf("dial bridge port %d: %v", p1, err)
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))

	msg := "hello-bsv-bridge"
	if _, err := conn.Write([]byte(msg)); err != nil {
		t.Fatalf("write: %v", err)
	}
	buf := make([]byte, len(msg))
	if _, err := io.ReadFull(conn, buf); err != nil {
		t.Fatalf("read: %v", err)
	}
	if string(buf) != msg {
		t.Fatalf("got %q, want %q", string(buf), msg)
	}

	_ = stdin.Close()
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("bridge exited with error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("bridge did not exit after stdin closed")
	}
}
