package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"chery-bsv-win-client/internal/adb"
	"chery-bsv-win-client/internal/session"
	"chery-bsv-win-client/internal/web"
)

func main() {
	port := flag.Int("port", 0, "local UI port (0 = auto)")
	noBrowser := flag.Bool("no-browser", false, "do not automatically launch browser window")
	saveDirFlag := flag.String("save-dir", "", "default directory for MP4 recordings")
	flag.Parse()

	saveDir := *saveDirFlag
	if saveDir == "" {
		if exe, err := os.Executable(); err == nil {
			saveDir = filepath.Join(filepath.Dir(exe), "recordings")
		} else {
			saveDir = "recordings"
		}
	}

	adbMgr := adb.NewManager()
	mgr := session.NewManager(adbMgr, saveDir)

	ln, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", *port))
	if err != nil {
		log.Fatalf("listen failed: %v", err)
	}
	actualPort := ln.Addr().(*net.TCPAddr).Port
	url := fmt.Sprintf("http://127.0.0.1:%d", actualPort)

	srv := &http.Server{
		Handler:           web.NewHandler(mgr),
		ReadHeaderTimeout: 10 * time.Second,
	}

	go func() {
		log.Printf("BSV Windows Client UI running at %s", url)
		log.Printf("Recordings directory: %s", saveDir)
		if err := srv.Serve(ln); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	if !*noBrowser {
		go func() {
			time.Sleep(250 * time.Millisecond)
			openAppWindow(url)
		}()
	}

	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, os.Interrupt, syscall.SIGTERM)
	<-sigCh

	log.Println("Shutting down: stopping active sessions and cleaning up ADB forwards...")
	_ = mgr.Disconnect()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = srv.Shutdown(ctx)
}
