package activity

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestActivityDurableAdmissionAndReplay(t *testing.T) {
	t.Setenv("KPROXY_TOKEN", strings.Repeat("t", 32))
	var online atomic.Bool
	var delivered atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !online.Load() {
			w.WriteHeader(503)
			return
		}
		if r.Header.Get("Authorization") != "Bearer "+strings.Repeat("t", 32) || r.Header.Get("X-Edge-Id") != "edge" {
			t.Error("missing source auth")
		}
		delivered.Add(1)
		w.WriteHeader(204)
	}))
	defer backend.Close()
	dir, err := os.MkdirTemp("/tmp", "s3-act-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	cfg := Config{Socket: filepath.Join(dir, "activity.sock"), BackendURL: backend.URL, EdgeID: "edge"}
	service, err := Open(cfg, dir)
	if err != nil {
		t.Fatal(err)
	}
	record := Record{RequestID: strings.Repeat("a", 32), NamespaceID: "ns", VolumeID: "vol", AccessKeyID: "ac-key", Action: "s3.object_written", Key: "object", AcceptedUnixMs: time.Now().UnixMilli()}
	raw, _ := json.Marshal(record)
	request := httptest.NewRequest("POST", "/accepted", bytes.NewReader(raw))
	response := httptest.NewRecorder()
	service.ServeHTTP(response, request)
	if response.Code != 204 {
		t.Fatal(response.Code)
	}
	// Closing and opening the queue proves acknowledgement preceded durable storage.
	service.Close()
	service, err = Open(cfg, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	records, err := service.queue.Replay()
	if err != nil || len(records) != 1 {
		t.Fatal("admission lost on restart", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- service.Run(ctx) }()
	online.Store(true)
	deadline := time.Now().Add(5 * time.Second)
	for delivered.Load() == 0 {
		select {
		case err := <-done:
			t.Fatal("activity stopped", err)
		default:
		}
		if time.Now().After(deadline) {
			t.Fatal("queued activity not delivered")
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
func TestActivityRejectsBodiesAndUnknownFields(t *testing.T) {
	t.Setenv("KPROXY_TOKEN", strings.Repeat("t", 32))
	dir := t.TempDir()
	service, err := Open(Config{Socket: filepath.Join(dir, "a.sock"), BackendURL: "http://127.0.0.1:3000", EdgeID: "edge"}, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	for _, body := range []string{`{"raw_body":"secret"}`, strings.Repeat("x", 9000)} {
		response := httptest.NewRecorder()
		service.ServeHTTP(response, httptest.NewRequest("POST", "/accepted", strings.NewReader(body)))
		if response.Code != 400 {
			t.Fatal(response.Code)
		}
	}
	rows, err := service.queue.Replay()
	if err != nil || len(rows) != 0 {
		t.Fatal("invalid record persisted", err)
	}
}

func TestActivityQueueExhaustionRefusesAdmission(t *testing.T) {
	t.Setenv("KPROXY_TOKEN", strings.Repeat("t", 32))
	dir := t.TempDir()
	service, err := Open(Config{Socket: filepath.Join(dir, "a.sock"), BackendURL: "http://127.0.0.1:3000", EdgeID: "edge", MaxBytes: 8192}, dir)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	record := Record{RequestID: strings.Repeat("a", 32), NamespaceID: "ns", VolumeID: "vol", AccessKeyID: "key", Action: "s3.object_written", Key: strings.Repeat("k", 4096), AcceptedUnixMs: time.Now().UnixMilli()}
	raw, _ := json.Marshal(record)
	for i := 0; i < 10; i++ {
		response := httptest.NewRecorder()
		service.ServeHTTP(response, httptest.NewRequest("POST", "/accepted", bytes.NewReader(raw)))
		if response.Code == 503 {
			if i == 0 {
				t.Fatal("empty queue rejected valid admission")
			}
			return
		}
		if response.Code != 204 {
			t.Fatal(response.Code)
		}
	}
	t.Fatal("full activity queue kept accepting mutations")
}
