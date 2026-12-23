package session_test

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"chery-bsv-win-client/internal/adb"
	"chery-bsv-win-client/internal/bsv"
	"chery-bsv-win-client/internal/session"
)

type mockBSVServer struct {
	httpSrv    *httptest.Server
	tcpLn      net.Listener
	ctrlPort   int
	streamPort int

	cfgHeader bsv.PacketHeader
	frames    []*bsv.Packet

	mu       sync.Mutex
	activeID string
	cameraID string
	stopCh   chan struct{}
}

func startMockBSVServer(t *testing.T) *mockBSVServer {
	t.Helper()
	raw, err := os.ReadFile("/Users/lzj/code/CheryEhvBsvLinuxService-main/docs/normal.bin")
	if err != nil {
		t.Skipf("fixture missing: %v", err)
	}
	r := bytes.NewReader(raw)
	cfg, err := bsv.ReadPacket(r)
	if err != nil {
		t.Fatalf("read fixture config: %v", err)
	}
	var frames []*bsv.Packet
	for {
		p, err := bsv.ReadPacket(r)
		if err != nil {
			t.Fatalf("read fixture frame: %v", err)
		}
		if p.Header.Type == "end" {
			break
		}
		frames = append(frames, p)
	}

	tcpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen tcp: %v", err)
	}
	m := &mockBSVServer{
		tcpLn:      tcpLn,
		streamPort: tcpLn.Addr().(*net.TCPAddr).Port,
		cfgHeader:  cfg.Header,
		frames:     frames,
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/cameras", func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{
			"cameras": []bsv.Camera{
				{CameraID: "bsv_left", Name: "左周视", Width: 1920, Height: 1280, FPS: 15, Format: "NV12"},
				{CameraID: "bsv_right", Name: "右周视", Width: 1920, Height: 1280, FPS: 15, Format: "NV12"},
			},
		})
	})
	mux.HandleFunc("/status", func(w http.ResponseWriter, r *http.Request) {
		m.mu.Lock()
		defer m.mu.Unlock()
		if m.activeID == "" {
			_ = json.NewEncoder(w).Encode(map[string]any{"state": "IDLE", "streamPort": m.streamPort})
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"sessionId": m.activeID, "cameraId": m.cameraID, "state": "RECORDING", "streamPort": m.streamPort,
		})
	})
	mux.HandleFunc("/start", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			CameraID  string `json:"cameraId"`
			SessionID string `json:"sessionId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.mu.Lock()
		m.activeID = req.SessionID
		m.cameraID = req.CameraID
		m.stopCh = make(chan struct{})
		m.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"sessionId": req.SessionID, "cameraId": req.CameraID, "state": "PREPARING", "streamPort": m.streamPort,
		})
	})
	mux.HandleFunc("/stop", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SessionID string `json:"sessionId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		m.mu.Lock()
		if m.stopCh != nil {
			select {
			case <-m.stopCh:
			default:
				close(m.stopCh)
			}
		}
		m.mu.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"sessionId": req.SessionID, "cameraId": m.cameraID, "state": "STOPPING", "streamPort": m.streamPort,
		})
	})

	m.httpSrv = httptest.NewServer(mux)
	_, portStr, _ := net.SplitHostPort(m.httpSrv.Listener.Addr().String())
	m.ctrlPort, _ = strconv.Atoi(portStr)

	go m.acceptLoop()
	t.Cleanup(func() {
		m.httpSrv.Close()
		_ = m.tcpLn.Close()
	})
	return m
}

func writePkt(conn net.Conn, hdr map[string]any, payload []byte) error {
	hdr["payloadBytes"] = len(payload)
	hb, _ := json.Marshal(hdr)
	var pre [4]byte
	binary.BigEndian.PutUint32(pre[:], uint32(len(hb)))
	if _, err := conn.Write(pre[:]); err != nil {
		return err
	}
	if _, err := conn.Write(hb); err != nil {
		return err
	}
	if len(payload) > 0 {
		if _, err := conn.Write(payload); err != nil {
			return err
		}
	}
	return nil
}

func (m *mockBSVServer) acceptLoop() {
	for {
		conn, err := m.tcpLn.Accept()
		if err != nil {
			return
		}
		go m.handleStream(conn)
	}
}

func (m *mockBSVServer) handleStream(conn net.Conn) {
	defer conn.Close()
	sub, err := bsv.ReadPacket(conn)
	if err != nil || sub.Header.Type != "subscribe" {
		return
	}
	sid := sub.Header.SessionID
	m.mu.Lock()
	stopCh := m.stopCh
	m.mu.Unlock()

	if err := writePkt(conn, map[string]any{
		"type":      "config",
		"sessionId": sid,
		"mime":      m.cfgHeader.Mime,
		"width":     m.cfgHeader.Width,
		"height":    m.cfgHeader.Height,
		"sps":       m.cfgHeader.SPS,
		"pps":       m.cfgHeader.PPS,
	}, nil); err != nil {
		return
	}

	var seq int64
	var pts int64
	for {
		src := m.frames[int(seq)%len(m.frames)]
		if err := writePkt(conn, map[string]any{
			"type":      "frame",
			"sessionId": sid,
			"seq":       seq,
			"ptsUs":     pts,
			"keyFrame":  *src.Header.KeyFrame,
		}, src.Payload); err != nil {
			return
		}
		seq++
		pts += 66667

		select {
		case <-stopCh:
			_ = writePkt(conn, map[string]any{
				"type":          "end",
				"sessionId":     sid,
				"frameCount":    seq,
				"lastSeq":       seq - 1,
				"droppedFrames": 0,
			}, nil)
			m.mu.Lock()
			if m.activeID == sid {
				m.activeID = ""
			}
			m.mu.Unlock()
			return
		case <-time.After(15 * time.Millisecond):
		}
	}
}

func TestDecoupledPreviewAndRecording(t *testing.T) {
	srv := startMockBSVServer(t)
	mgr := session.NewManager(adb.NewManager(), t.TempDir())
	t.Cleanup(func() { _ = mgr.Disconnect() })

	// 1. Connect & CheckHealth
	health, err := mgr.Connect("__direct__", "127.0.0.1", srv.ctrlPort, srv.streamPort)
	if err != nil || !health.ServiceOK || len(health.Cameras) != 2 {
		t.Fatalf("Connect/CheckHealth failed: err=%v health=%+v", err, health)
	}

	// 2. TestStream
	rep := mgr.TestStream("bsv_left", 5)
	if !rep.OK || !rep.EndVerified || rep.FramesChecked < 5 {
		t.Fatalf("TestStream failed: %+v", rep)
	}

	// 3. Start Preview -> attach Recording -> Stop Preview (recording keeps going!) -> Resume Preview -> Stop Recording (preview keeps going!)
	sub := mgr.Subscribe()
	defer mgr.Unsubscribe(sub)

	if err := mgr.StartPreview("bsv_left"); err != nil {
		t.Fatalf("StartPreview: %v", err)
	}
	time.Sleep(120 * time.Millisecond)

	if err := mgr.StartRecording("bsv_left"); err != nil {
		t.Fatalf("StartRecording while previewing: %v", err)
	}
	// Wait for at least one IDR + frames
	time.Sleep(350 * time.Millisecond)

	// Turn OFF preview while recording continues
	if err := mgr.StopPreview(); err != nil {
		t.Fatalf("StopPreview during recording: %v", err)
	}
	snap1 := mgr.Snapshot()
	if snap1.Stats.PreviewActive || !snap1.Stats.RecordingActive {
		t.Fatalf("expected preview=false, recording=true; got %+v", snap1.Stats)
	}
	framesBefore := snap1.Stats.RecFrames
	time.Sleep(250 * time.Millisecond)
	snap2 := mgr.Snapshot()
	if snap2.Stats.RecFrames <= framesBefore {
		t.Fatalf("recording stalled after StopPreview: before=%d after=%d", framesBefore, snap2.Stats.RecFrames)
	}

	// Turn preview back ON while recording still runs
	if err := mgr.StartPreview("bsv_left"); err != nil {
		t.Fatalf("re-enable StartPreview: %v", err)
	}
	time.Sleep(120 * time.Millisecond)

	// Stop Recording while preview continues
	rec, err := mgr.StopRecording()
	if err != nil || rec == nil || rec.State != "COMPLETED" || rec.FrameCount == 0 {
		t.Fatalf("StopRecording failed: err=%v rec=%+v", err, rec)
	}
	snap3 := mgr.Snapshot()
	if !snap3.Stats.PreviewActive || snap3.Stats.RecordingActive || !snap3.Stats.StreamActive {
		t.Fatalf("expected preview & stream to remain active after StopRecording; got %+v", snap3.Stats)
	}

	// Verify produced MP4 with ffmpeg
	if ffmpeg, err := exec.LookPath("ffmpeg"); err == nil {
		out, err := exec.Command(ffmpeg, "-v", "error", "-xerror", "-i", rec.FilePath, "-f", "framecrc", "-").CombinedOutput()
		if err != nil {
			t.Fatalf("ffmpeg check failed on %s: %v\n%s", rec.FilePath, err, string(out))
		}
		decoded := 0
		for _, line := range strings.Split(string(out), "\n") {
			if l := strings.TrimSpace(line); l != "" && !strings.HasPrefix(l, "#") {
				decoded++
			}
		}
		if int64(decoded) != rec.FrameCount {
			t.Fatalf("ffmpeg decoded %d frames, record claims %d", decoded, rec.FrameCount)
		}
	}

	// Finally stop preview -> closes Linux session cleanly
	if err := mgr.StopPreview(); err != nil {
		t.Fatalf("final StopPreview: %v", err)
	}
	if mgr.Snapshot().Stats.StreamActive {
		t.Fatalf("expected stream to stop after preview stopped")
	}
}
