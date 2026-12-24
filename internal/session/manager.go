package session

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"chery-bsv-win-client/internal/adb"
	"chery-bsv-win-client/internal/bsv"
	"chery-bsv-win-client/internal/mp4"
)

// BroadcastMessage is delivered to WebSocket clients.
type BroadcastMessage struct {
	Binary bool
	Data   []byte
}

// ConfigEvent is sent to preview clients to initialize WebCodecs VideoDecoder.
type ConfigEvent struct {
	CameraID string `json:"cameraId"`
	Width    int    `json:"width"`
	Height   int    `json:"height"`
	FPS      int    `json:"fps"`
	Codec    string `json:"codec"`
	SPS      string `json:"sps"` // base64 raw Annex B
	PPS      string `json:"pps"` // base64 raw Annex B
}

// RecordingRecord describes a finished or interrupted recording.
type RecordingRecord struct {
	ID            string  `json:"id"`
	SessionID     string  `json:"sessionId"`
	CameraID      string  `json:"cameraId"`
	FileName      string  `json:"fileName"`
	FilePath      string  `json:"filePath"`
	MetaPath      string  `json:"metaPath"`
	State         string  `json:"state"` // COMPLETED, INTERRUPTED
	StartedAt     string  `json:"startedAt"`
	EndedAt       string  `json:"endedAt"`
	FrameCount    int64   `json:"frameCount"`
	DroppedFrames int64   `json:"droppedFrames"`
	DurationSec   float64 `json:"durationSec"`
	FileSize      int64   `json:"fileSize"`
	Message       string  `json:"message"`
}

// StreamTestReport summarizes an end-to-end stream pull test.
type StreamTestReport struct {
	OK            bool    `json:"ok"`
	CameraID      string  `json:"cameraId"`
	SessionID     string  `json:"sessionId"`
	Width         int     `json:"width"`
	Height        int     `json:"height"`
	Codec         string  `json:"codec"`
	FirstFrameMs  int64   `json:"firstFrameMs"`
	TotalMs       int64   `json:"totalMs"`
	FramesChecked int64   `json:"framesChecked"`
	KeyFrames     int64   `json:"keyFrames"`
	DroppedFrames int64   `json:"droppedFrames"`
	EndVerified   bool    `json:"endVerified"`
	Error         string  `json:"error,omitempty"`
}

// HealthReport summarizes ADB + Linux service health.
type HealthReport struct {
	Connected    bool            `json:"connected"`
	ServiceOK    bool            `json:"serviceOk"`
	LatencyMs    int64           `json:"latencyMs"`
	Tunnel       *adb.Tunnel     `json:"tunnel,omitempty"`
	ServerStatus *bsv.StatusView `json:"serverStatus,omitempty"`
	Cameras      []bsv.Camera    `json:"cameras,omitempty"`
	Error        string          `json:"error,omitempty"`
	Hint         string          `json:"hint,omitempty"`
}

// LiveStats reports real-time streaming and recording counters.
type LiveStats struct {
	StreamActive     bool    `json:"streamActive"`
	PreviewActive    bool    `json:"previewActive"`
	RecordingActive  bool    `json:"recordingActive"`
	RecordingWaiting bool    `json:"recordingWaitingIdr"`
	CameraID         string  `json:"cameraId"`
	SessionID        string  `json:"sessionId"`
	Width            int     `json:"width"`
	Height           int     `json:"height"`
	StreamFrames     int64   `json:"streamFrames"`
	RecFrames        int64   `json:"recFrames"`
	RecDurationSec   float64 `json:"recDurationSec"`
	RecFileName      string  `json:"recFileName"`
	CurrentFPS       float64 `json:"currentFps"`
	BitrateKbps      float64 `json:"bitrateKbps"`
	StreamUptimeSec  float64 `json:"streamUptimeSec"`
	LastError        string  `json:"lastError,omitempty"`
}

// Snapshot is the full state sent to the Web UI.
type Snapshot struct {
	Connected bool              `json:"connected"`
	Tunnel    *adb.Tunnel       `json:"tunnel,omitempty"`
	Cameras   []bsv.Camera      `json:"cameras"`
	SaveDir   string            `json:"saveDir"`
	Stats     LiveStats         `json:"stats"`
	History   []RecordingRecord `json:"history"`
}

type activeRec struct {
	id         string
	sessionID  string
	cameraID   string
	filePath   string
	fileName   string
	metaPath   string
	startedAt  time.Time
	writer     *mp4.Writer
	waitingIDR bool
	fullSess   bool // true if recording covers the entire Linux session from frame 0
}

type streamRun struct {
	sessionID string
	cameraID  string
	fps       int
	conn      *bsv.StreamConn
	startedAt time.Time

	stopRequested bool
	stopSentAt    time.Time
	done          chan struct{}

	// Cached config for re-initializing preview clients
	config      *ConfigEvent
	spsAnnexB   []byte
	ppsAnnexB   []byte
	width       int
	height      int
	frameCount  int64
	lastSeq     int64
	lastPTS     int64
	bytesWindow int64
	winStart    time.Time
	winFrames   int64
	currentFPS  float64
	bitrateKbps float64
}

// Manager coordinates ADB tunnels, BSV protocol streaming, decoupled preview, and MP4 recording.
type Manager struct {
	adbMgr *adb.Manager

	mu            sync.Mutex
	tunnel        *adb.Tunnel
	client        *bsv.Client
	cameras       []bsv.Camera
	saveDir       string
	stream        *streamRun
	previewActive bool
	rec           *activeRec
	history       []RecordingRecord
	lastError     string

	subMu sync.RWMutex
	subs  map[chan BroadcastMessage]struct{}
}

// NewManager creates a new session Manager.
func NewManager(adbMgr *adb.Manager, defaultSaveDir string) *Manager {
	_ = os.MkdirAll(defaultSaveDir, 0o755)
	return &Manager{
		adbMgr:  adbMgr,
		saveDir: defaultSaveDir,
		subs:    make(map[chan BroadcastMessage]struct{}),
	}
}

// Subscribe registers a WebSocket client channel.
func (m *Manager) Subscribe() chan BroadcastMessage {
	ch := make(chan BroadcastMessage, 24)
	m.subMu.Lock()
	m.subs[ch] = struct{}{}
	m.subMu.Unlock()

	// If preview is currently active and we have codec config, send it immediately.
	m.mu.Lock()
	if m.previewActive && m.stream != nil && m.stream.config != nil {
		cfgMsg := encodeConfigBinary(m.stream.config)
		select {
		case ch <- BroadcastMessage{Binary: true, Data: cfgMsg}:
		default:
		}
	}
	m.mu.Unlock()
	return ch
}

// Unsubscribe removes a WebSocket client channel.
func (m *Manager) Unsubscribe(ch chan BroadcastMessage) {
	m.subMu.Lock()
	delete(m.subs, ch)
	m.subMu.Unlock()
}

func (m *Manager) broadcast(msg BroadcastMessage) {
	m.subMu.RLock()
	for ch := range m.subs {
		select {
		case ch <- msg:
		default:
			// Drop frame for slow preview clients; never block stream/recording.
		}
	}
	m.subMu.RUnlock()
}

func (m *Manager) broadcastEvent(eventType string, payload any) {
	envelope := map[string]any{
		"type": eventType,
		"data": payload,
	}
	b, err := json.Marshal(envelope)
	if err != nil {
		return
	}
	m.broadcast(BroadcastMessage{Binary: false, Data: b})
}

func (m *Manager) broadcastSnapshot() {
	m.broadcastEvent("snapshot", m.Snapshot())
}

// Snapshot returns the current full UI state.
func (m *Manager) Snapshot() Snapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.snapshotLocked()
}

func (m *Manager) snapshotLocked() Snapshot {
	snap := Snapshot{
		Connected: m.tunnel != nil,
		Tunnel:    m.tunnel,
		Cameras:   append([]bsv.Camera(nil), m.cameras...),
		SaveDir:   m.saveDir,
		History:   append([]RecordingRecord(nil), m.history...),
		Stats: LiveStats{
			PreviewActive: m.previewActive,
			LastError:     m.lastError,
		},
	}
	if m.stream != nil {
		snap.Stats.StreamActive = true
		snap.Stats.CameraID = m.stream.cameraID
		snap.Stats.SessionID = m.stream.sessionID
		snap.Stats.Width = m.stream.width
		snap.Stats.Height = m.stream.height
		snap.Stats.StreamFrames = m.stream.frameCount
		snap.Stats.CurrentFPS = m.stream.currentFPS
		snap.Stats.BitrateKbps = m.stream.bitrateKbps
		snap.Stats.StreamUptimeSec = time.Since(m.stream.startedAt).Seconds()
	}
	if m.rec != nil {
		snap.Stats.RecordingActive = true
		snap.Stats.RecordingWaiting = m.rec.waitingIDR
		snap.Stats.RecFileName = m.rec.fileName
		if m.rec.writer != nil {
			snap.Stats.RecFrames = m.rec.writer.FrameCount()
			snap.Stats.RecDurationSec = float64(m.rec.writer.DurationUs()) / 1e6
		}
	}
	return snap
}

// ListDevices lists ADB devices.
func (m *Manager) ListDevices() ([]adb.Device, string, error) {
	return m.adbMgr.ListDevices()
}

// SetSaveDir updates the recording output directory.
func (m *Manager) SetSaveDir(dir string) error {
	dir = filepath.Clean(dir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("无法创建保存目录: %w", err)
	}
	m.mu.Lock()
	m.saveDir = dir
	m.mu.Unlock()
	m.broadcastSnapshot()
	return nil
}

// Connect establishes ADB forwarding (or fixed-IP bridge) to the selected device and checks service health.
func (m *Manager) Connect(serial, targetHost string, ctrlPort, streamPort int) (*HealthReport, error) {
	// Stop any active stream before switching connections
	_ = m.StopAll()

	m.mu.Lock()
	oldTunnel := m.tunnel
	m.tunnel = nil
	m.client = nil
	m.cameras = nil
	m.lastError = ""
	m.mu.Unlock()

	if oldTunnel != nil {
		_ = oldTunnel.Close()
	}

	tunnel, err := m.adbMgr.OpenTunnel(serial, targetHost, ctrlPort, streamPort)
	if err != nil {
		m.broadcastSnapshot()
		return &HealthReport{
			Connected: false,
			Error:     err.Error(),
			Hint:      "请检查 USB ADB 连接、设备授权状态，以及端口号和目标 IP 是否正确。",
		}, err
	}

	client := bsv.NewClient(tunnel.CtrlAddr())
	m.mu.Lock()
	m.tunnel = tunnel
	m.client = client
	m.mu.Unlock()

	report := m.CheckHealth()
	m.broadcastSnapshot()
	return report, nil
}

// Disconnect closes the active stream and tears down ADB port forwarding.
func (m *Manager) Disconnect() error {
	_ = m.StopAll()
	m.mu.Lock()
	t := m.tunnel
	m.tunnel = nil
	m.client = nil
	m.cameras = nil
	m.lastError = ""
	m.mu.Unlock()
	if t != nil {
		_ = t.Close()
	}
	m.broadcastSnapshot()
	return nil
}

// CheckHealth checks GET /status and GET /cameras over the active tunnel.
func (m *Manager) CheckHealth() *HealthReport {
	m.mu.Lock()
	tunnel := m.tunnel
	client := m.client
	m.mu.Unlock()

	if tunnel == nil || client == nil {
		return &HealthReport{
			Connected: false,
			ServiceOK: false,
			Error:     "尚未建立 ADB 端口转发连接",
			Hint:      "请先选择 ADB 设备并点击「连接并检查服务」。",
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	start := time.Now()
	status, err := client.GetStatus(ctx)
	if err != nil {
		hint := "请确认 Linux 板端服务已启动。"
		if tunnel.Mode == "direct_forward" {
			hint = "请确认 Linux 板端服务已启动且监听在 0.0.0.0（或 127.0.0.1）；若绑定了固定内网 IP，请在「目标监听 IP」中填写该 IP。"
		} else if tunnel.Mode == "ip_bridge" {
			hint = fmt.Sprintf("固定 IP 桥接已启动，但无法连接到 %s:%d，请检查板端服务是否监听在该地址与端口。", tunnel.TargetHost, tunnel.RemoteCtrlPort)
			if diag := tunnel.BridgeDiagnostic(); diag != "" {
				hint += " 桥接详情: " + diag
			}
		}
		return &HealthReport{
			Connected: true,
			ServiceOK: false,
			Tunnel:    tunnel,
			Error:     err.Error(),
			Hint:      hint,
		}
	}
	cams, err := client.GetCameras(ctx)
	if err != nil {
		return &HealthReport{
			Connected:    true,
			ServiceOK:    false,
			LatencyMs:    time.Since(start).Milliseconds(),
			Tunnel:       tunnel,
			ServerStatus: status,
			Error:        "获取摄像头列表失败: " + err.Error(),
		}
	}

	m.mu.Lock()
	m.cameras = cams
	m.mu.Unlock()
	m.broadcastSnapshot()

	return &HealthReport{
		Connected:    true,
		ServiceOK:    true,
		LatencyMs:    time.Since(start).Milliseconds(),
		Tunnel:       tunnel,
		ServerStatus: status,
		Cameras:      cams,
	}
}

// ForceStopRemote sends POST /stop for a lingering remote sessionId.
func (m *Manager) ForceStopRemote(sessionID string) (*bsv.StatusView, error) {
	m.mu.Lock()
	client := m.client
	m.mu.Unlock()
	if client == nil {
		return nil, errors.New("未连接设备")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	return client.Stop(ctx, sessionID)
}

// TestStream runs a short end-to-end pull test (start -> subscribe -> config + N frames -> stop -> end).
func (m *Manager) TestStream(cameraID string, sampleFrames int) *StreamTestReport {
	if sampleFrames <= 0 {
		sampleFrames = 5
	}
	report := &StreamTestReport{CameraID: cameraID}

	m.mu.Lock()
	tunnel := m.tunnel
	client := m.client
	busy := m.stream != nil
	m.mu.Unlock()

	if tunnel == nil || client == nil {
		report.Error = "尚未连接设备"
		return report
	}
	if busy {
		report.Error = "当前已有预览或录制正在运行，请先停止后再执行拉流自检"
		return report
	}

	sid := generateSessionID("check")
	report.SessionID = sid
	t0 := time.Now()

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Second)
	defer cancel()

	if _, err := client.Start(ctx, cameraID, sid); err != nil {
		report.Error = "POST /start 失败: " + err.Error()
		return report
	}
	stopped := false
	ensureStop := func() {
		if !stopped {
			stopped = true
			stopCtx, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer stopCancel()
			_, _ = client.Stop(stopCtx, sid)
		}
	}
	defer ensureStop()

	conn, err := bsv.DialAndSubscribe(ctx, tunnel.StreamAddr(), sid)
	if err != nil {
		report.Error = "TCP 订阅视频流失败: " + err.Error()
		return report
	}
	defer conn.Close()

	// 1. Expect config packet
	pkt, err := conn.ReadPacket(15 * time.Second)
	if err != nil {
		report.Error = "等待 config 包失败: " + err.Error()
		return report
	}
	if pkt.Header.SessionID != sid {
		report.Error = fmt.Sprintf("sessionId 不匹配: %s", pkt.Header.SessionID)
		return report
	}
	if pkt.Header.Type == "error" {
		report.Error = "服务端错误: " + pkt.Header.Message
		return report
	}
	if pkt.Header.Type != "config" || pkt.Header.Mime != "video/avc" {
		report.Error = fmt.Sprintf("首个包不是合法 config: type=%s mime=%s", pkt.Header.Type, pkt.Header.Mime)
		return report
	}
	sps, err := bsv.DecodeParameterSet(pkt.Header.SPS, 7)
	if err != nil {
		report.Error = "SPS 校验失败: " + err.Error()
		return report
	}
	if _, err := bsv.DecodeParameterSet(pkt.Header.PPS, 8); err != nil {
		report.Error = "PPS 校验失败: " + err.Error()
		return report
	}
	report.Width = pkt.Header.Width
	report.Height = pkt.Header.Height
	report.Codec = avcCodecString(bsv.StripAnnexBPrefix(sps))

	// 2. Receive sampleFrames frames, then stop and verify end
	var lastPTS int64 = -1
	for {
		pkt, err := conn.ReadPacket(15 * time.Second)
		if err != nil {
			report.Error = "收流失败: " + err.Error()
			return report
		}
		if pkt.Header.SessionID != sid {
			report.Error = "sessionId 不匹配"
			return report
		}
		switch pkt.Header.Type {
		case "frame":
			if pkt.Header.Seq == nil || pkt.Header.PTSUs == nil || pkt.Header.KeyFrame == nil {
				report.Error = "frame 头字段缺失"
				return report
			}
			seq := *pkt.Header.Seq
			pts := *pkt.Header.PTSUs
			kf := *pkt.Header.KeyFrame
			if seq != report.FramesChecked {
				report.Error = fmt.Sprintf("帧序号不连续: got %d want %d", seq, report.FramesChecked)
				return report
			}
			if report.FramesChecked == 0 {
				if !kf || pts != 0 {
					report.Error = fmt.Sprintf("首帧异常: keyFrame=%v ptsUs=%d", kf, pts)
					return report
				}
				report.FirstFrameMs = time.Since(t0).Milliseconds()
			} else if pts <= lastPTS {
				report.Error = fmt.Sprintf("时间戳非严格递增: %d <= %d", pts, lastPTS)
				return report
			}
			lastPTS = pts
			report.FramesChecked++
			if kf {
				report.KeyFrames++
			}
			if !stopped && report.FramesChecked >= int64(sampleFrames) {
				stopped = true
				if _, err := client.Stop(ctx, sid); err != nil {
					report.Error = "POST /stop 失败: " + err.Error()
					return report
				}
			}
		case "end":
			if pkt.Header.FrameCount == nil || pkt.Header.LastSeq == nil || pkt.Header.DroppedFrames == nil {
				report.Error = "end 包字段缺失"
				return report
			}
			if *pkt.Header.FrameCount != report.FramesChecked || *pkt.Header.LastSeq != report.FramesChecked-1 {
				report.Error = fmt.Sprintf("end 计数不符: end=(%d,%d) local=%d",
					*pkt.Header.FrameCount, *pkt.Header.LastSeq, report.FramesChecked)
				return report
			}
			report.DroppedFrames = *pkt.Header.DroppedFrames
			report.EndVerified = true
			report.TotalMs = time.Since(t0).Milliseconds()
			report.OK = true
			return report
		case "error":
			report.Error = "服务端返回错误: " + pkt.Header.Message
			return report
		default:
			report.Error = "未知包类型: " + pkt.Header.Type
			return report
		}
	}
}

// StartPreview enables live preview for cameraID without interfering with active recording.
func (m *Manager) StartPreview(cameraID string) error {
	m.mu.Lock()
	if m.tunnel == nil || m.client == nil {
		m.mu.Unlock()
		return errors.New("请先连接设备")
	}
	if cameraID == "" && len(m.cameras) > 0 {
		cameraID = m.cameras[0].CameraID
	}
	if cameraID == "" {
		m.mu.Unlock()
		return errors.New("请选择摄像头")
	}

	if m.stream != nil {
		if m.stream.cameraID == cameraID {
			m.previewActive = true
			cfg := m.stream.config
			m.mu.Unlock()
			if cfg != nil {
				m.broadcast(BroadcastMessage{Binary: true, Data: encodeConfigBinary(cfg)})
			}
			m.broadcastSnapshot()
			return nil
		}
		if m.rec != nil {
			other := m.stream.cameraID
			m.mu.Unlock()
			return fmt.Errorf("当前正在录制 %s，Linux 服务端单次仅支持一路视频流，请先结束录制再切换摄像头", other)
		}
		// Switching preview camera while not recording: stop old stream first
		m.mu.Unlock()
		if err := m.stopStreamAndWait(); err != nil {
			return err
		}
		m.mu.Lock()
	}

	m.previewActive = true
	m.lastError = ""
	err := m.startStreamLocked(cameraID)
	if err != nil {
		m.previewActive = false
	}
	m.mu.Unlock()
	m.broadcastSnapshot()
	return err
}

// StopPreview disables preview. If recording is running, the underlying stream & recording continue untouched!
func (m *Manager) StopPreview() error {
	m.mu.Lock()
	if !m.previewActive {
		m.mu.Unlock()
		return nil
	}
	m.previewActive = false
	needStopStream := m.stream != nil && m.rec == nil
	m.mu.Unlock()

	if needStopStream {
		err := m.stopStreamAndWait()
		m.broadcastSnapshot()
		return err
	}
	m.broadcastSnapshot()
	return nil
}

// StartRecording starts writing an MP4 for cameraID. If preview is already running on the same camera,
// it attaches seamlessly at the next IDR keyframe without disrupting preview!
func (m *Manager) StartRecording(cameraID string) error {
	m.mu.Lock()
	if m.tunnel == nil || m.client == nil {
		m.mu.Unlock()
		return errors.New("请先连接设备")
	}
	if m.rec != nil {
		m.mu.Unlock()
		return errors.New("录制已在进行中")
	}
	if cameraID == "" && len(m.cameras) > 0 {
		cameraID = m.cameras[0].CameraID
	}
	if cameraID == "" {
		m.mu.Unlock()
		return errors.New("请选择摄像头")
	}
	if err := os.MkdirAll(m.saveDir, 0o755); err != nil {
		m.mu.Unlock()
		return fmt.Errorf("无法创建录制目录: %w", err)
	}

	// If preview is running on a different camera, stop old preview stream and restart on new camera
	// preserving previewActive!
	if m.stream != nil && m.stream.cameraID != cameraID {
		keepPreview := m.previewActive
		m.mu.Unlock()
		if err := m.stopStreamAndWait(); err != nil {
			return err
		}
		m.mu.Lock()
		m.previewActive = keepPreview
	}

	fullSess := m.stream == nil
	if m.stream == nil {
		m.lastError = ""
		if err := m.startStreamLocked(cameraID); err != nil {
			m.mu.Unlock()
			m.broadcastSnapshot()
			return err
		}
	}

	now := time.Now()
	recID := generateSessionID("rec")
	fileName := fmt.Sprintf("%s_%s_%s.mp4", now.Format("20060102_150405"), cameraID, recID)
	filePath := filepath.Join(m.saveDir, fileName)
	metaPath := filepath.Join(m.saveDir, fileName+".json")
	m.rec = &activeRec{
		id:         recID,
		sessionID:  m.stream.sessionID,
		cameraID:   cameraID,
		filePath:   filePath,
		fileName:   fileName,
		metaPath:   metaPath,
		startedAt:  now,
		waitingIDR: true,
		fullSess:   fullSess,
	}
	m.mu.Unlock()
	m.broadcastSnapshot()
	return nil
}

// StopRecording finalizes the current MP4 recording.
// If preview is active, the live preview continues uninterrupted; otherwise the Linux stream is stopped and verified.
func (m *Manager) StopRecording() (*RecordingRecord, error) {
	m.mu.Lock()
	if m.rec == nil {
		m.mu.Unlock()
		return nil, errors.New("当前未在录制")
	}
	if !m.previewActive {
		// Recording owns the stream exclusively -> do full protocol stop & end verification.
		m.mu.Unlock()
		err := m.stopStreamAndWait()
		m.mu.Lock()
		var rec *RecordingRecord
		if len(m.history) > 0 {
			r := m.history[0]
			rec = &r
		}
		m.mu.Unlock()
		m.broadcastSnapshot()
		return rec, err
	}

	// Preview is active -> finalize MP4 immediately while keeping Linux stream & preview alive!
	record := m.finalizeRecordingLocked("COMPLETED", 0, "录制完成（预览继续运行）")
	m.mu.Unlock()
	m.broadcastSnapshot()
	return record, nil
}

// StopAll stops both preview and recording and closes the Linux stream.
func (m *Manager) StopAll() error {
	m.mu.Lock()
	m.previewActive = false
	hasStream := m.stream != nil
	m.mu.Unlock()
	if hasStream {
		err := m.stopStreamAndWait()
		m.broadcastSnapshot()
		return err
	}
	m.broadcastSnapshot()
	return nil
}

func (m *Manager) startStreamLocked(cameraID string) error {
	sid := generateSessionID("win")
	fps := 15
	for _, c := range m.cameras {
		if c.CameraID == cameraID && c.FPS > 0 {
			fps = c.FPS
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if _, err := m.client.Start(ctx, cameraID, sid); err != nil {
		return fmt.Errorf("POST /start 失败: %w", err)
	}
	conn, err := bsv.DialAndSubscribe(ctx, m.tunnel.StreamAddr(), sid)
	if err != nil {
		stopCtx, stopCancel := context.WithTimeout(context.Background(), 4*time.Second)
		_, _ = m.client.Stop(stopCtx, sid)
		stopCancel()
		return fmt.Errorf("TCP 订阅失败: %w", err)
	}
	sr := &streamRun{
		sessionID: sid,
		cameraID:  cameraID,
		fps:       fps,
		conn:      conn,
		startedAt: time.Now(),
		done:      make(chan struct{}),
		lastSeq:   -1,
		lastPTS:   -1,
		winStart:  time.Now(),
	}
	m.stream = sr
	go m.streamLoop(sr)
	return nil
}

func (m *Manager) stopStreamAndWait() error {
	m.mu.Lock()
	sr := m.stream
	client := m.client
	if sr == nil {
		m.mu.Unlock()
		return nil
	}
	alreadyStopping := sr.stopRequested
	sr.stopRequested = true
	sr.stopSentAt = time.Now()
	done := sr.done
	sid := sr.sessionID
	m.mu.Unlock()

	if !alreadyStopping && client != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_, err := client.Stop(ctx, sid)
		cancel()
		if err != nil {
			// Still close socket if HTTP stop fails
			_ = sr.conn.Close()
		}
	}

	select {
	case <-done:
		return nil
	case <-time.After(18 * time.Second):
		_ = sr.conn.Close()
		<-done
		return errors.New("等待 Linux 排空结束包超时")
	}
}

func (m *Manager) streamLoop(sr *streamRun) {
	defer func() {
		_ = sr.conn.Close()
		close(sr.done)
	}()

	lastStatsPush := time.Now()

	failStream := func(reason string) {
		m.mu.Lock()
		if m.stream == sr {
			m.lastError = reason
			if m.rec != nil {
				m.finalizeRecordingLocked("INTERRUPTED", 0, reason)
			}
			m.previewActive = false
			m.stream = nil
		}
		m.mu.Unlock()
		m.broadcastEvent("toast", map[string]string{"level": "error", "message": reason})
		m.broadcastSnapshot()
	}

	for {
		pkt, err := sr.conn.ReadPacket(bsv.DefaultReadWait)
		if err != nil {
			failStream("视频流中断: " + err.Error())
			return
		}
		if pkt.Header.SessionID != sr.sessionID {
			failStream(fmt.Sprintf("收到不匹配的 sessionId: %s", pkt.Header.SessionID))
			return
		}

		switch pkt.Header.Type {
		case "config":
			if sr.config != nil {
				failStream("收到重复的 config 包")
				return
			}
			if pkt.Header.Mime != "video/avc" || pkt.Header.Width <= 0 || pkt.Header.Height <= 0 {
				failStream("无效的编码配置")
				return
			}
			sps, err := bsv.DecodeParameterSet(pkt.Header.SPS, 7)
			if err != nil {
				failStream("SPS 解码失败: " + err.Error())
				return
			}
			pps, err := bsv.DecodeParameterSet(pkt.Header.PPS, 8)
			if err != nil {
				failStream("PPS 解码失败: " + err.Error())
				return
			}
			cfg := &ConfigEvent{
				CameraID: sr.cameraID,
				Width:    pkt.Header.Width,
				Height:   pkt.Header.Height,
				FPS:      sr.fps,
				Codec:    avcCodecString(bsv.StripAnnexBPrefix(sps)),
				SPS:      base64.StdEncoding.EncodeToString(sps),
				PPS:      base64.StdEncoding.EncodeToString(pps),
			}
			m.mu.Lock()
			sr.config = cfg
			sr.spsAnnexB = sps
			sr.ppsAnnexB = pps
			sr.width = cfg.Width
			sr.height = cfg.Height
			sendPreview := m.previewActive
			m.mu.Unlock()

			if sendPreview {
				m.broadcast(BroadcastMessage{Binary: true, Data: encodeConfigBinary(cfg)})
			}
			m.broadcastSnapshot()

		case "frame":
			if sr.config == nil {
				failStream("在 config 之前收到 frame 包")
				return
			}
			if pkt.Header.Seq == nil || pkt.Header.PTSUs == nil || pkt.Header.KeyFrame == nil {
				failStream("frame 包缺少必要字段")
				return
			}
			seq := *pkt.Header.Seq
			pts := *pkt.Header.PTSUs
			kf := *pkt.Header.KeyFrame

			if seq != sr.frameCount {
				failStream(fmt.Sprintf("帧序号不连续: got %d want %d", seq, sr.frameCount))
				return
			}
			if sr.frameCount == 0 {
				if !kf || pts != 0 {
					failStream(fmt.Sprintf("首帧必须为关键帧且 ptsUs=0 (got keyFrame=%v ptsUs=%d)", kf, pts))
					return
				}
			} else if pts <= sr.lastPTS {
				failStream(fmt.Sprintf("时间戳非严格递增: %d <= %d", pts, sr.lastPTS))
				return
			}

			m.mu.Lock()
			sr.frameCount++
			sr.lastSeq = seq
			sr.lastPTS = pts
			sr.winFrames++
			sr.bytesWindow += int64(len(pkt.Payload))
			if dt := time.Since(sr.winStart).Seconds(); dt >= 1.0 {
				sr.currentFPS = float64(sr.winFrames) / dt
				sr.bitrateKbps = float64(sr.bytesWindow*8) / (dt * 1000.0)
				sr.winFrames = 0
				sr.bytesWindow = 0
				sr.winStart = time.Now()
			}

			// 1. Handle MP4 recording independently
			var recWriteErr error
			if m.rec != nil {
				if m.rec.waitingIDR {
					if kf {
						w, err := mp4.NewWriter(m.rec.filePath, sr.width, sr.height, sr.fps, sr.spsAnnexB, sr.ppsAnnexB)
						if err != nil {
							recWriteErr = err
						} else {
							m.rec.writer = w
							m.rec.waitingIDR = false
							recWriteErr = w.WriteFrame(pkt.Payload, pts, kf)
						}
					}
				} else if m.rec.writer != nil {
					recWriteErr = m.rec.writer.WriteFrame(pkt.Payload, pts, kf)
				}
				if recWriteErr != nil {
					reason := "写入 MP4 失败: " + recWriteErr.Error()
					m.finalizeRecordingLocked("INTERRUPTED", 0, reason)
					m.lastError = reason
				}
			}
			sendPreview := m.previewActive
			m.mu.Unlock()

			// 2. Push frame to preview subscribers (non-blocking)
			if sendPreview {
				m.broadcast(BroadcastMessage{
					Binary: true,
					Data:   encodeFrameBinary(seq, pts, kf, pkt.Payload),
				})
			}

			if time.Since(lastStatsPush) >= 500*time.Millisecond {
				lastStatsPush = time.Now()
				m.broadcastSnapshot()
			}

		case "end":
			if pkt.Header.FrameCount == nil || pkt.Header.LastSeq == nil || pkt.Header.DroppedFrames == nil {
				failStream("end 包缺少统计字段")
				return
			}
			fc := *pkt.Header.FrameCount
			ls := *pkt.Header.LastSeq
			dropped := *pkt.Header.DroppedFrames
			valid := sr.stopRequested && sr.config != nil && sr.frameCount > 0 && fc == sr.frameCount && ls == sr.lastSeq

			m.mu.Lock()
			if m.stream == sr {
				if m.rec != nil {
					if valid {
						msg := fmt.Sprintf("录制完成（共 %d 帧，采集丢帧 %d）", m.rec.writerFrameCount(), dropped)
						if m.rec.fullSess && m.rec.writerFrameCount() != fc {
							m.finalizeRecordingLocked("INTERRUPTED", dropped,
								fmt.Sprintf("写入帧数(%d)与服务端发送帧数(%d)不一致", m.rec.writerFrameCount(), fc))
						} else {
							m.finalizeRecordingLocked("COMPLETED", dropped, msg)
						}
					} else {
						m.finalizeRecordingLocked("INTERRUPTED", dropped,
							fmt.Sprintf("结束统计校验失败: end=(%d,%d) received=(%d,%d)", fc, ls, sr.frameCount, sr.lastSeq))
					}
				}
				m.previewActive = false
				m.stream = nil
			}
			m.mu.Unlock()
			m.broadcastSnapshot()
			return

		case "error":
			failStream("服务端错误: " + pkt.Header.Message)
			return

		default:
			failStream("收到未知包类型: " + pkt.Header.Type)
			return
		}
	}
}

func (r *activeRec) writerFrameCount() int64 {
	if r == nil || r.writer == nil {
		return 0
	}
	return r.writer.FrameCount()
}

func (m *Manager) finalizeRecordingLocked(state string, dropped int64, msg string) *RecordingRecord {
	r := m.rec
	if r == nil {
		return nil
	}
	m.rec = nil

	var frames int64
	var durSec float64
	var fileSize int64
	finalPath := r.filePath
	finalName := r.fileName

	if r.writer != nil {
		frames = r.writer.FrameCount()
		durSec = float64(r.writer.DurationUs()) / 1e6
		if frames > 0 {
			if err := r.writer.Close(); err != nil {
				state = "INTERRUPTED"
				msg = fmt.Sprintf("%s（MP4 封装失败: %v）", msg, err)
			} else {
				if state == "INTERRUPTED" {
					// Rename interrupted file so user never confuses it with a complete file
					interPath := finalPath[:len(finalPath)-4] + "_INTERRUPTED.mp4"
					if os.Rename(finalPath, interPath) == nil {
						finalPath = interPath
						finalName = filepath.Base(interPath)
					}
				}
				if info, err := os.Stat(finalPath); err == nil {
					fileSize = info.Size()
				}
			}
		} else {
			r.writer.Abort()
			_ = os.Remove(r.filePath)
			state = "INTERRUPTED"
			if msg == "" {
				msg = "未收到可写入的关键帧"
			}
		}
	} else {
		state = "INTERRUPTED"
		if msg == "" {
			msg = "未等到关键帧即结束录制"
		}
	}

	record := RecordingRecord{
		ID:            r.id,
		SessionID:     r.sessionID,
		CameraID:      r.cameraID,
		FileName:      finalName,
		FilePath:      finalPath,
		MetaPath:      r.metaPath,
		State:         state,
		StartedAt:     r.startedAt.Format(time.RFC3339),
		EndedAt:       time.Now().Format(time.RFC3339),
		FrameCount:    frames,
		DroppedFrames: dropped,
		DurationSec:   durSec,
		FileSize:      fileSize,
		Message:       msg,
	}

	if metaBytes, err := json.MarshalIndent(record, "", "  "); err == nil {
		_ = os.WriteFile(r.metaPath, metaBytes, 0o644)
	}
	m.history = append([]RecordingRecord{record}, m.history...)
	if len(m.history) > 50 {
		m.history = m.history[:50]
	}
	return &record
}

func generateSessionID(prefix string) string {
	var b [4]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("%s-%s-%s", prefix, time.Now().Format("20060102-150405"), hex.EncodeToString(b[:]))
}

func avcCodecString(sps []byte) string {
	if len(sps) >= 4 {
		return fmt.Sprintf("avc1.%02x%02x%02x", sps[1], sps[2], sps[3])
	}
	return "avc1.640028"
}

func encodeConfigBinary(cfg *ConfigEvent) []byte {
	j, _ := json.Marshal(cfg)
	out := make([]byte, 1+len(j))
	out[0] = 0x01
	copy(out[1:], j)
	return out
}

func encodeFrameBinary(seq, ptsUs int64, keyFrame bool, payload []byte) []byte {
	out := make([]byte, 18+len(payload))
	out[0] = 0x02
	if keyFrame {
		out[1] = 1
	}
	binary.BigEndian.PutUint64(out[2:10], uint64(seq))
	binary.BigEndian.PutUint64(out[10:18], uint64(ptsUs))
	copy(out[18:], payload)
	return out
}
