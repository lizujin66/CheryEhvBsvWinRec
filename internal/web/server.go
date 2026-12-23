package web

import (
	"embed"
	"encoding/json"
	"io/fs"
	"net/http"
	"os/exec"
	"path/filepath"
	"runtime"

	"chery-bsv-win-client/internal/session"
)

//go:embed static/*
var staticFiles embed.FS

// NewHandler constructs the HTTP + WebSocket handler for the local control UI.
func NewHandler(mgr *session.Manager) http.Handler {
	mux := http.NewServeMux()

	sub, _ := fs.Sub(staticFiles, "static")
	fileServer := http.FileServer(http.FS(sub))
	mux.Handle("/", fileServer)

	mux.HandleFunc("/ws", func(w http.ResponseWriter, r *http.Request) {
		ws, err := upgradeWebSocket(w, r)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		defer ws.Close()

		ch := mgr.Subscribe()
		defer mgr.Unsubscribe(ch)

		// Send initial snapshot
		if b, err := json.Marshal(map[string]any{"type": "snapshot", "data": mgr.Snapshot()}); err == nil {
			_ = ws.WriteFrame(0x1, b)
		}

		done := make(chan struct{})
		go func() {
			defer close(done)
			ws.ReadLoop()
		}()

		for {
			select {
			case <-done:
				return
			case msg := <-ch:
				opcode := byte(0x1)
				if msg.Binary {
					opcode = 0x2
				}
				if err := ws.WriteFrame(opcode, msg.Data); err != nil {
					return
				}
			}
		}
	})

	mux.HandleFunc("/api/devices", func(w http.ResponseWriter, r *http.Request) {
		devices, adbPath, err := mgr.ListDevices()
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{
				"error":   err.Error(),
				"adbPath": adbPath,
			})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"devices": devices,
			"adbPath": adbPath,
		})
	})

	mux.HandleFunc("/api/state", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, mgr.Snapshot())
	})

	mux.HandleFunc("/api/connect", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Serial     string `json:"serial"`
			TargetHost string `json:"targetHost"`
			CtrlPort   int    `json:"ctrlPort"`
			StreamPort int    `json:"streamPort"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "请求参数无效"})
			return
		}
		if req.CtrlPort == 0 {
			req.CtrlPort = 48765
		}
		if req.StreamPort == 0 {
			req.StreamPort = 48766
		}
		report, err := mgr.Connect(req.Serial, req.TargetHost, req.CtrlPort, req.StreamPort)
		if err != nil {
			writeJSON(w, http.StatusOK, report)
			return
		}
		writeJSON(w, http.StatusOK, report)
	})

	mux.HandleFunc("/api/disconnect", func(w http.ResponseWriter, r *http.Request) {
		_ = mgr.Disconnect()
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})

	mux.HandleFunc("/api/health", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, mgr.CheckHealth())
	})

	mux.HandleFunc("/api/test-stream", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			CameraID string `json:"cameraId"`
			Frames   int    `json:"frames"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		writeJSON(w, http.StatusOK, mgr.TestStream(req.CameraID, req.Frames))
	})

	mux.HandleFunc("/api/force-stop", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			SessionID string `json:"sessionId"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.SessionID == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "缺少 sessionId"})
			return
		}
		status, err := mgr.ForceStopRemote(req.SessionID)
		if err != nil {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, status)
	})

	mux.HandleFunc("/api/preview/start", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			CameraID string `json:"cameraId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if err := mgr.StartPreview(req.CameraID); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})

	mux.HandleFunc("/api/preview/stop", func(w http.ResponseWriter, r *http.Request) {
		if err := mgr.StopPreview(); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})

	mux.HandleFunc("/api/record/start", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			CameraID string `json:"cameraId"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		if err := mgr.StartRecording(req.CameraID); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})

	mux.HandleFunc("/api/record/stop", func(w http.ResponseWriter, r *http.Request) {
		rec, err := mgr.StopRecording()
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]any{"error": err.Error(), "record": rec})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true, "record": rec})
	})

	mux.HandleFunc("/api/savedir", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Dir string `json:"dir"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Dir == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "目录不能为空"})
			return
		}
		if err := mgr.SetSaveDir(req.Dir); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})

	mux.HandleFunc("/api/open-dir", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Path string `json:"path"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		target := req.Path
		if target == "" {
			target = mgr.Snapshot().SaveDir
		}
		target = filepath.Clean(target)
		openFolder(target)
		writeJSON(w, http.StatusOK, map[string]bool{"ok": true})
	})

	return mux
}

func openFolder(path string) {
	switch runtime.GOOS {
	case "windows":
		_ = exec.Command("explorer", path).Start()
	case "darwin":
		_ = exec.Command("open", path).Start()
	default:
		_ = exec.Command("xdg-open", path).Start()
	}
}

func writeJSON(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}
