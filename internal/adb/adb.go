package adb

import (
	"bufio"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const linuxProbeCmd = `test -r /emmc/svp/etc/svp.env.setup.sh && test -x /usr/bin/python3 && test ! -e /system/bin/getprop && test "$(uname -sm)" = 'Linux aarch64' && echo BSV_LINUX`

// Device describes an ADB-connected device.
type Device struct {
	Serial     string `json:"serial"`
	State      string `json:"state"`
	Detail     string `json:"detail"`
	IsBSVLinux bool   `json:"isBsvLinux"`
}

// Tunnel represents an active local-to-Linux forwarding tunnel for control & stream ports.
type Tunnel struct {
	Serial           string `json:"serial"`
	TargetHost       string `json:"targetHost"`
	RemoteCtrlPort   int    `json:"remoteCtrlPort"`
	RemoteStreamPort int    `json:"remoteStreamPort"`
	LocalCtrlPort    int    `json:"localCtrlPort"`
	LocalStreamPort  int    `json:"localStreamPort"`
	Mode             string `json:"mode"` // "direct_forward", "ip_bridge", "direct_tcp"

	adbPath     string
	bridgeCmd   *exec.Cmd
	bridgeStdin io.WriteCloser
	bridgeState *bridgeState
	mu          sync.Mutex
	closed      bool
}

type bridgeState struct {
	mu      sync.Mutex
	lastErr string
	exited  bool
}

func (b *bridgeState) noteLine(line string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if strings.HasPrefix(line, "BRIDGE_ERR ") || strings.HasPrefix(line, "BRIDGE_EXIT ") {
		b.lastErr = line
	}
}

func (b *bridgeState) markExited() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.exited = true
}

func (b *bridgeState) diagnostic() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.lastErr != "" {
		if b.exited {
			return b.lastErr + " (桥接进程已退出)"
		}
		return b.lastErr
	}
	if b.exited {
		return "桥接进程已意外退出"
	}
	return ""
}

// BridgeDiagnostic returns the latest diagnostic message from the remote IP bridge, if any.
func (t *Tunnel) BridgeDiagnostic() string {
	if t == nil || t.bridgeState == nil {
		return ""
	}
	return t.bridgeState.diagnostic()
}

// CtrlAddr returns the local host:port for HTTP control requests.
func (t *Tunnel) CtrlAddr() string {
	if t.Mode == "direct_tcp" {
		return net.JoinHostPort(t.TargetHost, strconv.Itoa(t.RemoteCtrlPort))
	}
	return fmt.Sprintf("127.0.0.1:%d", t.LocalCtrlPort)
}

// StreamAddr returns the local host:port for the TCP video stream.
func (t *Tunnel) StreamAddr() string {
	if t.Mode == "direct_tcp" {
		return net.JoinHostPort(t.TargetHost, strconv.Itoa(t.RemoteStreamPort))
	}
	return fmt.Sprintf("127.0.0.1:%d", t.LocalStreamPort)
}

// Close tears down port forwards and any remote IP bridge process.
func (t *Tunnel) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	bridgeCmd := t.bridgeCmd
	bridgeStdin := t.bridgeStdin
	t.mu.Unlock()

	if t.Mode == "direct_tcp" {
		return nil
	}
	if bridgeStdin != nil {
		_ = bridgeStdin.Close()
	}
	if bridgeCmd != nil && bridgeCmd.Process != nil {
		_ = bridgeCmd.Process.Kill()
		_ = bridgeCmd.Wait()
	}
	if t.adbPath != "" && t.Serial != "" {
		if t.LocalCtrlPort > 0 {
			_, _ = runADB(t.adbPath, 5*time.Second, "-s", t.Serial, "forward", "--remove", fmt.Sprintf("tcp:%d", t.LocalCtrlPort))
		}
		if t.LocalStreamPort > 0 {
			_, _ = runADB(t.adbPath, 5*time.Second, "-s", t.Serial, "forward", "--remove", fmt.Sprintf("tcp:%d", t.LocalStreamPort))
		}
	}
	return nil
}

// Manager locates adb and manages devices and tunnels.
type Manager struct {
	mu      sync.Mutex
	adbPath string
}

// NewManager creates an ADB manager.
func NewManager() *Manager {
	return &Manager{}
}

// Path resolves and caches the adb executable path.
func (m *Manager) Path() (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.adbPath != "" {
		if _, err := os.Stat(m.adbPath); err == nil {
			return m.adbPath, nil
		}
		m.adbPath = ""
	}
	p, err := locateADB()
	if err != nil {
		return "", err
	}
	m.adbPath = p
	return p, nil
}

func locateADB() (string, error) {
	exeName := "adb"
	if runtime.GOOS == "windows" {
		exeName = "adb.exe"
	}
	if exe, err := os.Executable(); err == nil {
		dir := filepath.Dir(exe)
		for _, cand := range []string{
			filepath.Join(dir, exeName),
			filepath.Join(dir, "adb", exeName),
			filepath.Join(dir, "tools", "adb", exeName),
		} {
			if info, err := os.Stat(cand); err == nil && !info.IsDir() {
				return cand, nil
			}
		}
	}
	if p, err := exec.LookPath(exeName); err == nil {
		return p, nil
	}
	if runtime.GOOS != "windows" {
		for _, cand := range []string{"/opt/homebrew/bin/adb", "/usr/local/bin/adb"} {
			if info, err := os.Stat(cand); err == nil && !info.IsDir() {
				return cand, nil
			}
		}
	}
	return resolveEmbeddedADB()
}

func runADB(adbPath string, timeout time.Duration, args ...string) (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, adbPath, args...)
	hideWindow(cmd)
	out, err := cmd.CombinedOutput()
	text := strings.TrimSpace(strings.ReplaceAll(string(out), "\r", ""))
	if err != nil {
		if text != "" {
			return text, fmt.Errorf("adb %s: %w (%s)", strings.Join(args, " "), err, text)
		}
		return "", fmt.Errorf("adb %s: %w", strings.Join(args, " "), err)
	}
	return text, nil
}

// ListDevices enumerates connected ADB devices and probes which ones are BSV Linux boards.
func (m *Manager) ListDevices() ([]Device, string, error) {
	adbPath, err := m.Path()
	if err != nil {
		return nil, "", err
	}
	out, err := runADB(adbPath, 10*time.Second, "devices", "-l")
	if err != nil {
		return nil, adbPath, err
	}
	var devices []Device
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "List of devices") || strings.HasPrefix(line, "*") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			continue
		}
		dev := Device{
			Serial: fields[0],
			State:  fields[1],
			Detail: strings.Join(fields[2:], " "),
		}
		if dev.State == "device" {
			if res, e := runADB(adbPath, 5*time.Second, "-s", dev.Serial, "shell", linuxProbeCmd); e == nil && strings.Contains(res, "BSV_LINUX") {
				dev.IsBSVLinux = true
			}
		}
		devices = append(devices, dev)
	}
	sort.SliceStable(devices, func(i, j int) bool {
		if devices[i].IsBSVLinux != devices[j].IsBSVLinux {
			return devices[i].IsBSVLinux
		}
		return devices[i].Serial < devices[j].Serial
	})
	return devices, adbPath, nil
}

// OpenTunnel sets up forwarding to the target Linux service.
// When targetHost is "", "0.0.0.0", or "127.0.0.1", native adb forward is used.
// When targetHost is another IPv4 address (e.g. 192.168.x.x), a lightweight Python TCP bridge
// is launched on the Linux board and forwarded over adb.
func (m *Manager) OpenTunnel(serial, targetHost string, remoteCtrlPort, remoteStreamPort int) (*Tunnel, error) {
	if remoteCtrlPort <= 0 || remoteCtrlPort > 65535 || remoteStreamPort <= 0 || remoteStreamPort > 65535 {
		return nil, errors.New("无效的端口号（1-65535）")
	}
	targetHost = strings.TrimSpace(targetHost)
	if targetHost == "" {
		targetHost = "0.0.0.0"
	}

	// Optional direct TCP mode (mainly for local development/testing without ADB).
	if serial == "__direct__" {
		host := targetHost
		if host == "0.0.0.0" {
			host = "127.0.0.1"
		}
		return &Tunnel{
			Serial:           serial,
			TargetHost:       host,
			RemoteCtrlPort:   remoteCtrlPort,
			RemoteStreamPort: remoteStreamPort,
			Mode:             "direct_tcp",
		}, nil
	}

	if serial == "" {
		return nil, errors.New("未选择 ADB 设备")
	}
	addr, err := netip.ParseAddr(targetHost)
	if err != nil || !addr.Is4() {
		return nil, fmt.Errorf("目标 IP 必须为有效的 IPv4 地址: %q", targetHost)
	}

	adbPath, err := m.Path()
	if err != nil {
		return nil, err
	}

	localCtrl, err := pickFreeLocalPort()
	if err != nil {
		return nil, fmt.Errorf("分配本地控制端口失败: %w", err)
	}
	localStream, err := pickFreeLocalPort()
	if err != nil {
		return nil, fmt.Errorf("分配本地视频流端口失败: %w", err)
	}

	// Case 1: 0.0.0.0 or 127.0.0.1 -> direct adb forward
	if targetHost == "0.0.0.0" || targetHost == "127.0.0.1" {
		if _, err := runADB(adbPath, 8*time.Second, "-s", serial, "forward",
			fmt.Sprintf("tcp:%d", localCtrl), fmt.Sprintf("tcp:%d", remoteCtrlPort)); err != nil {
			return nil, fmt.Errorf("建立控制端口转发失败: %w", err)
		}
		if _, err := runADB(adbPath, 8*time.Second, "-s", serial, "forward",
			fmt.Sprintf("tcp:%d", localStream), fmt.Sprintf("tcp:%d", remoteStreamPort)); err != nil {
			_, _ = runADB(adbPath, 5*time.Second, "-s", serial, "forward", "--remove", fmt.Sprintf("tcp:%d", localCtrl))
			return nil, fmt.Errorf("建立视频流端口转发失败: %w", err)
		}
		return &Tunnel{
			Serial:           serial,
			TargetHost:       targetHost,
			RemoteCtrlPort:   remoteCtrlPort,
			RemoteStreamPort: remoteStreamPort,
			LocalCtrlPort:    localCtrl,
			LocalStreamPort:  localStream,
			Mode:             "direct_forward",
			adbPath:          adbPath,
		}, nil
	}

	// Case 2: Fixed non-loopback IPv4 -> launch Python TCP bridge on Linux board, then adb forward to bridge.
	bridgeCmd, bridgeStdin, bridgeSt, bCtrl, bStream, err := startRemoteBridge(adbPath, serial, targetHost, remoteCtrlPort, remoteStreamPort)
	if err != nil {
		return nil, err
	}
	cleanupBridge := func() {
		_ = bridgeStdin.Close()
		if bridgeCmd.Process != nil {
			_ = bridgeCmd.Process.Kill()
			_ = bridgeCmd.Wait()
		}
	}
	if _, err := runADB(adbPath, 8*time.Second, "-s", serial, "forward",
		fmt.Sprintf("tcp:%d", localCtrl), fmt.Sprintf("tcp:%d", bCtrl)); err != nil {
		cleanupBridge()
		return nil, fmt.Errorf("建立桥接控制端口转发失败: %w", err)
	}
	if _, err := runADB(adbPath, 8*time.Second, "-s", serial, "forward",
		fmt.Sprintf("tcp:%d", localStream), fmt.Sprintf("tcp:%d", bStream)); err != nil {
		_, _ = runADB(adbPath, 5*time.Second, "-s", serial, "forward", "--remove", fmt.Sprintf("tcp:%d", localCtrl))
		cleanupBridge()
		return nil, fmt.Errorf("建立桥接视频流端口转发失败: %w", err)
	}
	return &Tunnel{
		Serial:           serial,
		TargetHost:       targetHost,
		RemoteCtrlPort:   remoteCtrlPort,
		RemoteStreamPort: remoteStreamPort,
		LocalCtrlPort:    localCtrl,
		LocalStreamPort:  localStream,
		Mode:             "ip_bridge",
		adbPath:          adbPath,
		bridgeCmd:        bridgeCmd,
		bridgeStdin:      bridgeStdin,
		bridgeState:      bridgeSt,
	}, nil
}

func pickFreeLocalPort() (int, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return 0, err
	}
	defer ln.Close()
	return ln.Addr().(*net.TCPAddr).Port, nil
}

// remoteBridgeScript runs on the Linux board via python3 to relay 127.0.0.1:<ephemeral> -> targetHost:<port>.
const remoteBridgeScript = `import os,socket,sys,threading
host,cp,sp=sys.argv[1],int(sys.argv[2]),int(sys.argv[3])
def pipe(a,b):
 try:
  while True:
   d=a.recv(65536)
   if not d: break
   b.sendall(d)
 except OSError: pass
 finally:
  try: b.shutdown(socket.SHUT_WR)
  except OSError: pass
def handle(c,port):
 u=None
 try:
  u=socket.create_connection((host,port),timeout=2,source_address=("127.0.0.1",0))
 except OSError:
  try:
   u=socket.create_connection((host,port),timeout=5)
  except OSError as e:
   print(f"BRIDGE_ERR {port} {e}",flush=True)
   c.close(); return
 try:
  u.settimeout(None)
  c.setsockopt(socket.IPPROTO_TCP,socket.TCP_NODELAY,1)
  u.setsockopt(socket.IPPROTO_TCP,socket.TCP_NODELAY,1)
 except OSError as e:
  print(f"BRIDGE_ERR {port} {e}",flush=True)
  c.close(); u.close(); return
 t1=threading.Thread(target=pipe,args=(c,u),daemon=True)
 t2=threading.Thread(target=pipe,args=(u,c),daemon=True)
 t1.start(); t2.start(); t1.join(); t2.join()
 c.close(); u.close()
def serve(port):
 s=socket.socket()
 s.setsockopt(socket.SOL_SOCKET,socket.SO_REUSEADDR,1)
 s.bind(("127.0.0.1",0))
 s.listen(16)
 def loop():
  while True:
   try: c,_=s.accept()
   except OSError: break
   threading.Thread(target=handle,args=(c,port),daemon=True).start()
 threading.Thread(target=loop,daemon=True).start()
 return s,s.getsockname()[1]
s1,p1=serve(cp)
s2,p2=serve(sp)
print(f"BRIDGE_PORTS {p1} {p2}",flush=True)
try:
 while os.read(0,1024): pass
 print("BRIDGE_EXIT stdin_eof",flush=True)
except Exception as e:
 print(f"BRIDGE_EXIT {e}",flush=True)
os._exit(0)
`

func buildRemoteBridgeCommand(targetHost string, remoteCtrlPort, remoteStreamPort int) string {
	encoded := base64.StdEncoding.EncodeToString([]byte(remoteBridgeScript))
	// adb shell joins arguments with spaces and passes them to /bin/sh -c without quoting.
	// Encode the Python script as base64 inside a single-quoted string so BusyBox /bin/sh
	// never tries to parse Python parentheses, quotes, or newlines.
	return fmt.Sprintf(
		`python3 -u -c 'import base64;exec(base64.b64decode("%s").decode())' %s %d %d`,
		encoded, targetHost, remoteCtrlPort, remoteStreamPort,
	)
}

func startRemoteBridge(adbPath, serial, targetHost string, remoteCtrlPort, remoteStreamPort int) (*exec.Cmd, io.WriteCloser, *bridgeState, int, int, error) {
	remoteCmd := buildRemoteBridgeCommand(targetHost, remoteCtrlPort, remoteStreamPort)
	cmd := exec.Command(adbPath, "-s", serial, "shell", remoteCmd)
	hideWindow(cmd)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, nil, nil, 0, 0, fmt.Errorf("create bridge stdin: %w", err)
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, nil, nil, 0, 0, fmt.Errorf("create bridge stdout: %w", err)
	}
	cmd.Stderr = cmd.Stdout
	if err := cmd.Start(); err != nil {
		return nil, nil, nil, 0, 0, fmt.Errorf("启动板端固定IP桥接进程失败: %w", err)
	}

	state := &bridgeState{}
	type result struct {
		p1, p2 int
		err    error
	}
	ch := make(chan result, 1)
	go func() {
		defer state.markExited()
		scanner := bufio.NewScanner(stdout)
		var lastLine string
		reported := false
		for scanner.Scan() {
			line := strings.TrimSpace(strings.ReplaceAll(scanner.Text(), "\r", ""))
			if line != "" {
				lastLine = line
				state.noteLine(line)
			}
			if !reported && strings.HasPrefix(line, "BRIDGE_PORTS ") {
				parts := strings.Fields(line)
				if len(parts) == 3 {
					p1, e1 := strconv.Atoi(parts[1])
					p2, e2 := strconv.Atoi(parts[2])
					if e1 == nil && e2 == nil && p1 > 0 && p2 > 0 {
						reported = true
						ch <- result{p1: p1, p2: p2}
					}
				}
			}
		}
		if !reported {
			if lastLine == "" {
				lastLine = "bridge exited before reporting ports"
			}
			ch <- result{err: fmt.Errorf("板端固定IP桥接启动失败: %s", lastLine)}
		}
	}()

	select {
	case res := <-ch:
		if res.err != nil {
			_ = stdin.Close()
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			return nil, nil, nil, 0, 0, res.err
		}
		return cmd, stdin, state, res.p1, res.p2, nil
	case <-time.After(8 * time.Second):
		_ = stdin.Close()
		_ = cmd.Process.Kill()
		_ = cmd.Wait()
		return nil, nil, nil, 0, 0, errors.New("等待板端固定IP桥接就绪超时")
	}
}
