package main

import (
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/lieyan/responses2chat/internal/config"
)

func TestBuildGatewayHandlerDualMode(t *testing.T) {
	cfg := config.Config{
		ListenAddr:       ":8080",
		UpstreamBaseURL:  "https://chat.example/v1",
		UpstreamProxyURL: "socks5h://user:topsecret@127.0.0.1:1080",
		DeepSeek: config.DeepSeek{
			UpstreamProxyURL: "direct",
			SessionCache: config.SessionCache{
				MaxMemoryBytes: 8192,
				MaxHotBytes:    3072,
				MaxDiskBytes:   new(int64(16384)),
				DiskDir:        t.TempDir(),
			},
		},
	}
	handler, startupMsg, err := buildGatewayHandler(cfg, log.New(io.Discard, "", 0))
	if err != nil {
		t.Fatalf("buildGatewayHandler failed: %v", err)
	}
	defer handler.Close()
	if strings.Contains(startupMsg, "topsecret") {
		t.Fatalf("startup log leaked proxy credentials: %q", startupMsg)
	}
	for _, want := range []string{"mode=dual", "deepseek_prefix=/deepseek", "deepseek_upstream=https://api.deepseek.com", "deepseek_proxy=direct"} {
		if !strings.Contains(startupMsg, want) {
			t.Fatalf("startup log %q missing %q", startupMsg, want)
		}
	}

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"mode":"dual"`) {
		t.Fatalf("/healthz = %d %s", rec.Code, rec.Body.String())
	}

	recDS := httptest.NewRecorder()
	handler.ServeHTTP(recDS, httptest.NewRequest(http.MethodGet, "/deepseek/healthz", nil))
	if recDS.Code != http.StatusOK || !strings.Contains(recDS.Body.String(), `"path_prefix":"/deepseek"`) {
		t.Fatalf("/deepseek/healthz = %d %s", recDS.Code, recDS.Body.String())
	}
	for _, rec := range []*httptest.ResponseRecorder{rec, recDS} {
		for _, limit := range []string{`"max_memory_bytes":8192`, `"max_hot_bytes":3072`, `"max_disk_bytes":16384`} {
			if !strings.Contains(rec.Body.String(), limit) {
				t.Fatalf("cache limit %s missing from health: %s", limit, rec.Body.String())
			}
		}
	}
}

func TestWriteDeadlineConnBoundsEachWrite(t *testing.T) {
	underlying := &deadlineRecordingConn{}
	conn := &writeDeadlineConn{
		Conn:         underlying,
		writeTimeout: time.Minute,
	}
	if _, err := conn.Write([]byte("ok")); err != nil {
		t.Fatal(err)
	}
	if len(underlying.writeDeadlines) != 2 || underlying.writeDeadlines[0].IsZero() || !underlying.writeDeadlines[1].IsZero() {
		t.Fatalf("write deadlines = %v, want non-zero then zero", underlying.writeDeadlines)
	}
}

type deadlineRecordingConn struct {
	writeDeadlines []time.Time
}

func (c *deadlineRecordingConn) Read([]byte) (int, error)        { return 0, io.EOF }
func (c *deadlineRecordingConn) Write(p []byte) (int, error)     { return len(p), nil }
func (c *deadlineRecordingConn) Close() error                    { return nil }
func (c *deadlineRecordingConn) LocalAddr() net.Addr             { return testAddr("local") }
func (c *deadlineRecordingConn) RemoteAddr() net.Addr            { return testAddr("remote") }
func (c *deadlineRecordingConn) SetDeadline(time.Time) error     { return nil }
func (c *deadlineRecordingConn) SetReadDeadline(time.Time) error { return nil }
func (c *deadlineRecordingConn) SetWriteDeadline(deadline time.Time) error {
	c.writeDeadlines = append(c.writeDeadlines, deadline)
	return nil
}

type testAddr string

func (a testAddr) Network() string { return string(a) }
func (a testAddr) String() string  { return string(a) }
