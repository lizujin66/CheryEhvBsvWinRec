package mp4_test

import (
	"bytes"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"chery-bsv-win-client/internal/bsv"
	"chery-bsv-win-client/internal/mp4"
)

func TestMuxerWithNormalFixture(t *testing.T) {
	fixture := "/Users/lzj/code/CheryEhvBsvLinuxService-main/docs/normal.bin"
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Skipf("fixture not available: %v", err)
	}

	r := bytes.NewReader(data)
	cfgPkt, err := bsv.ReadPacket(r)
	if err != nil {
		t.Fatalf("read config: %v", err)
	}
	if cfgPkt.Header.Type != "config" || cfgPkt.Header.Width != 1920 || cfgPkt.Header.Height != 1280 {
		t.Fatalf("unexpected config: %+v", cfgPkt.Header)
	}
	sps, err := bsv.DecodeParameterSet(cfgPkt.Header.SPS, 7)
	if err != nil {
		t.Fatalf("decode SPS: %v", err)
	}
	pps, err := bsv.DecodeParameterSet(cfgPkt.Header.PPS, 8)
	if err != nil {
		t.Fatalf("decode PPS: %v", err)
	}

	outPath := filepath.Join(t.TempDir(), "normal.mp4")
	w, err := mp4.NewWriter(outPath, cfgPkt.Header.Width, cfgPkt.Header.Height, 15, sps, pps)
	if err != nil {
		t.Fatalf("NewWriter: %v", err)
	}

	var frames int64
	var gotEnd bool
	for {
		pkt, err := bsv.ReadPacket(r)
		if err != nil {
			t.Fatalf("ReadPacket at frame %d: %v", frames, err)
		}
		if pkt.Header.Type == "end" {
			if *pkt.Header.FrameCount != 30 || *pkt.Header.LastSeq != 29 {
				t.Fatalf("unexpected end: %+v", pkt.Header)
			}
			gotEnd = true
			break
		}
		if pkt.Header.Type != "frame" {
			t.Fatalf("unexpected packet: %s", pkt.Header.Type)
		}
		if err := w.WriteFrame(pkt.Payload, *pkt.Header.PTSUs, *pkt.Header.KeyFrame); err != nil {
			t.Fatalf("WriteFrame %d: %v", frames, err)
		}
		frames++
	}
	if !gotEnd || frames != 30 {
		t.Fatalf("gotEnd=%v frames=%d, want true & 30", gotEnd, frames)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close MP4: %v", err)
	}

	// Verify with ffmpeg if installed
	if ffmpeg, err := exec.LookPath("ffmpeg"); err == nil {
		cmd := exec.Command(ffmpeg, "-v", "error", "-xerror", "-i", outPath, "-f", "framecrc", "-")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("ffmpeg verification failed: %v\n%s", err, string(out))
		}
		decoded := 0
		for _, line := range strings.Split(string(out), "\n") {
			line = strings.TrimSpace(line)
			if line != "" && !strings.HasPrefix(line, "#") {
				decoded++
			}
		}
		if decoded != 30 {
			t.Fatalf("ffmpeg decoded %d frames, want 30", decoded)
		}
	}
}

func TestInterruptedFixtureDetectsEOF(t *testing.T) {
	fixture := "/Users/lzj/code/CheryEhvBsvLinuxService-main/docs/interrupted.bin"
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Skipf("fixture not available: %v", err)
	}
	r := bytes.NewReader(data)
	_, err = bsv.ReadPacket(r) // config
	if err != nil {
		t.Fatalf("read config: %v", err)
	}
	frames := 0
	for {
		pkt, err := bsv.ReadPacket(r)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if pkt.Header.Type != "frame" {
			t.Fatalf("expected only frames before EOF, got %s", pkt.Header.Type)
		}
		frames++
	}
	if frames != 15 {
		t.Fatalf("got %d frames before EOF, want 15", frames)
	}
}
