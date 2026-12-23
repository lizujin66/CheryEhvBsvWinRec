package bsv

import (
	"bufio"
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"time"
)

const (
	MaxHeaderBytes  = 65536
	MaxPayloadBytes = 16 * 1024 * 1024
	DefaultReadWait = 20 * time.Second
)

// Camera describes a camera reported by GET /cameras.
type Camera struct {
	CameraID string `json:"cameraId"`
	Name     string `json:"name"`
	Width    int    `json:"width"`
	Height   int    `json:"height"`
	FPS      int    `json:"fps"`
	Format   string `json:"format"`
}

// StatusView mirrors the JSON returned by /status, /start, /stop.
type StatusView struct {
	SessionID  string `json:"sessionId,omitempty"`
	CameraID   string `json:"cameraId,omitempty"`
	State      string `json:"state"`
	StreamPort int    `json:"streamPort"`
	FrameCount int64  `json:"frameCount,omitempty"`
	LastSeq    *int64 `json:"lastSeq,omitempty"`
	Message    string `json:"message,omitempty"`
}

// APIError represents an HTTP error returned by the Linux control server.
type APIError struct {
	StatusCode int
	Message    string
}

func (e *APIError) Error() string {
	return fmt.Sprintf("HTTP %d: %s", e.StatusCode, e.Message)
}

// Client talks to the Linux BSV HTTP control API.
type Client struct {
	baseURL string
	http    *http.Client
}

// NewClient constructs a control client for host:port.
func NewClient(ctrlAddr string) *Client {
	return &Client{
		baseURL: "http://" + ctrlAddr,
		http: &http.Client{
			Timeout: 8 * time.Second,
		},
	}
}

// GetCameras calls GET /cameras.
func (c *Client) GetCameras(ctx context.Context) ([]Camera, error) {
	var resp struct {
		Cameras []Camera `json:"cameras"`
	}
	if err := c.doJSON(ctx, http.MethodGet, "/cameras", nil, &resp); err != nil {
		return nil, err
	}
	return resp.Cameras, nil
}

// GetStatus calls GET /status.
func (c *Client) GetStatus(ctx context.Context) (*StatusView, error) {
	var view StatusView
	if err := c.doJSON(ctx, http.MethodGet, "/status", nil, &view); err != nil {
		return nil, err
	}
	return &view, nil
}

// Start calls POST /start.
func (c *Client) Start(ctx context.Context, cameraID, sessionID string) (*StatusView, error) {
	body := map[string]string{
		"cameraId":  cameraID,
		"sessionId": sessionID,
	}
	var view StatusView
	if err := c.doJSON(ctx, http.MethodPost, "/start", body, &view); err != nil {
		return nil, err
	}
	return &view, nil
}

// Stop calls POST /stop.
func (c *Client) Stop(ctx context.Context, sessionID string) (*StatusView, error) {
	body := map[string]string{
		"sessionId": sessionID,
	}
	var view StatusView
	if err := c.doJSON(ctx, http.MethodPost, "/stop", body, &view); err != nil {
		return nil, err
	}
	return &view, nil
}

func (c *Client) doJSON(ctx context.Context, method, path string, reqBody any, out any) error {
	var bodyReader io.Reader
	if reqBody != nil {
		b, err := json.Marshal(reqBody)
		if err != nil {
			return err
		}
		bodyReader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
	if err != nil {
		return err
	}
	if reqBody != nil {
		req.Header.Set("Content-Type", "application/json; charset=utf-8")
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, MaxHeaderBytes+1))
	if err != nil {
		return err
	}
	if len(data) > MaxHeaderBytes {
		return errors.New("HTTP response too large")
	}
	if resp.StatusCode != http.StatusOK {
		var errResp struct {
			Error string `json:"error"`
		}
		_ = json.Unmarshal(data, &errResp)
		msg := errResp.Error
		if msg == "" {
			msg = string(bytes.TrimSpace(data))
		}
		return &APIError{StatusCode: resp.StatusCode, Message: msg}
	}
	if err := json.Unmarshal(data, out); err != nil {
		return fmt.Errorf("decode %s response: %w", path, err)
	}
	return nil
}

// PacketHeader represents the JSON header of a framed TCP packet.
type PacketHeader struct {
	Type          string `json:"type"`
	SessionID     string `json:"sessionId"`
	PayloadBytes  int    `json:"payloadBytes"`
	Mime          string `json:"mime,omitempty"`
	Width         int    `json:"width,omitempty"`
	Height        int    `json:"height,omitempty"`
	SPS           string `json:"sps,omitempty"`
	PPS           string `json:"pps,omitempty"`
	Seq           *int64 `json:"seq,omitempty"`
	PTSUs         *int64 `json:"ptsUs,omitempty"`
	KeyFrame      *bool  `json:"keyFrame,omitempty"`
	FrameCount    *int64 `json:"frameCount,omitempty"`
	LastSeq       *int64 `json:"lastSeq,omitempty"`
	DroppedFrames *int64 `json:"droppedFrames,omitempty"`
	Message       string `json:"message,omitempty"`
}

// Packet is a decoded protocol packet.
type Packet struct {
	Header  PacketHeader
	Payload []byte
}

// WriteSubscribe sends the framed subscribe packet on w.
func WriteSubscribe(w io.Writer, sessionID string) error {
	header := struct {
		Type         string `json:"type"`
		SessionID    string `json:"sessionId"`
		PayloadBytes int    `json:"payloadBytes"`
	}{
		Type:         "subscribe",
		SessionID:    sessionID,
		PayloadBytes: 0,
	}
	encoded, err := json.Marshal(header)
	if err != nil {
		return err
	}
	var prefix [4]byte
	binary.BigEndian.PutUint32(prefix[:], uint32(len(encoded)))
	buf := make([]byte, 4+len(encoded))
	copy(buf[:4], prefix[:])
	copy(buf[4:], encoded)
	_, err = w.Write(buf)
	return err
}

// ReadPacket reads a single bounded packet from r.
func ReadPacket(r io.Reader) (*Packet, error) {
	var lenBuf [4]byte
	if _, err := io.ReadFull(r, lenBuf[:]); err != nil {
		return nil, err
	}
	headerLen := binary.BigEndian.Uint32(lenBuf[:])
	if headerLen == 0 || headerLen > MaxHeaderBytes {
		return nil, fmt.Errorf("invalid header length: %d", headerLen)
	}
	headerBytes := make([]byte, headerLen)
	if _, err := io.ReadFull(r, headerBytes); err != nil {
		return nil, err
	}
	var header PacketHeader
	if err := json.Unmarshal(headerBytes, &header); err != nil {
		return nil, fmt.Errorf("invalid JSON header: %w", err)
	}
	if header.PayloadBytes < 0 || header.PayloadBytes > MaxPayloadBytes {
		return nil, fmt.Errorf("invalid payloadBytes: %d", header.PayloadBytes)
	}
	if header.Type == "frame" && header.PayloadBytes == 0 {
		return nil, errors.New("frame packet has empty payload")
	}
	if header.Type != "frame" && header.PayloadBytes != 0 {
		return nil, fmt.Errorf("%s packet has unexpected payload (%d bytes)", header.Type, header.PayloadBytes)
	}
	var payload []byte
	if header.PayloadBytes > 0 {
		payload = make([]byte, header.PayloadBytes)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, err
		}
	}
	return &Packet{Header: header, Payload: payload}, nil
}

// DecodeParameterSet decodes Base64 Annex B SPS or PPS and validates its NAL unit type (7=SPS, 8=PPS).
func DecodeParameterSet(b64 string, expectedNalType byte) ([]byte, error) {
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return nil, fmt.Errorf("base64 decode: %w", err)
	}
	nal := StripAnnexBPrefix(raw)
	if len(nal) == 0 || (nal[0]&0x1F) != expectedNalType {
		return nil, fmt.Errorf("unexpected NAL type (want %d)", expectedNalType)
	}
	return raw, nil
}

// StripAnnexBPrefix removes a leading 3-byte or 4-byte Annex B start code.
func StripAnnexBPrefix(b []byte) []byte {
	if len(b) >= 4 && b[0] == 0 && b[1] == 0 && b[2] == 0 && b[3] == 1 {
		return b[4:]
	}
	if len(b) >= 3 && b[0] == 0 && b[1] == 0 && b[2] == 1 {
		return b[3:]
	}
	return b
}

// StreamConn wraps a subscribed TCP video stream connection.
type StreamConn struct {
	conn   net.Conn
	reader *bufio.Reader
}

// DialAndSubscribe connects to streamAddr and sends the subscribe handshake.
func DialAndSubscribe(ctx context.Context, streamAddr, sessionID string) (*StreamConn, error) {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	conn, err := dialer.DialContext(ctx, "tcp", streamAddr)
	if err != nil {
		return nil, fmt.Errorf("connect stream %s: %w", streamAddr, err)
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	_ = conn.SetWriteDeadline(time.Now().Add(3 * time.Second))
	if err := WriteSubscribe(conn, sessionID); err != nil {
		_ = conn.Close()
		return nil, fmt.Errorf("send subscribe: %w", err)
	}
	_ = conn.SetWriteDeadline(time.Time{})
	return &StreamConn{
		conn:   conn,
		reader: bufio.NewReaderSize(conn, 256*1024),
	}, nil
}

// ReadPacket reads the next packet with a read deadline.
func (s *StreamConn) ReadPacket(timeout time.Duration) (*Packet, error) {
	if timeout <= 0 {
		timeout = DefaultReadWait
	}
	_ = s.conn.SetReadDeadline(time.Now().Add(timeout))
	return ReadPacket(s.reader)
}

// Close closes the underlying TCP connection.
func (s *StreamConn) Close() error {
	return s.conn.Close()
}
