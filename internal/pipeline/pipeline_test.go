package pipeline

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"angelcloud/kproxy-logs-ingest/internal/config"
)

func TestEndToEndTenants(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "access.log")
	var mu sync.Mutex
	got := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		account := r.Header.Get("AccountID")
		if r.Header.Get("ProjectID") != "0" {
			t.Errorf("project %s", r.Header.Get("ProjectID"))
		}
		sc := bufio.NewScanner(bytes.NewReader(body))
		mu.Lock()
		defer mu.Unlock()
		for sc.Scan() {
			var obj map[string]any
			if err := json.Unmarshal(sc.Bytes(), &obj); err != nil {
				t.Errorf("json %v", err)
				continue
			}
			id, _ := obj["logs_account_id"].(string)
			if id != account {
				t.Errorf("batch AccountID %s contains logs_account_id %s", account, id)
			}
			if obj["source"] != "http" {
				t.Errorf("source %v", obj["source"])
			}
			if !strings.Contains(r.URL.Query().Get("_stream_fields"), "source") {
				t.Errorf("stream fields %s", r.URL.Query().Get("_stream_fields"))
			}
			got[account]++
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()

	p, err := New(testConfig(dir, logPath, srv.URL), slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- p.Run(ctx) }()

	lines := []string{
		`{"ts":1793772501.9160368,"msg":"handled request","service_name":"angelsteam","service_id":"61ii7f54r7o9boj","namespace_id":"a9fzialanx32akt","logs_account_id":"2"}`,
		`{"ts":1793772502,"msg":"handled request","service_name":"other","service_id":"abc","namespace_id":"ns","logs_account_id":"7"}`,
		`{"ts":1793772503,"msg":"edge","logs_account_id":"0"}`,
		`{"ts":1793772503,"msg":"bad","logs_account_id":1}`,
	}
	if err := os.WriteFile(logPath, []byte(strings.Join(lines, "\n")+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		mu.Lock()
		ok := got["2"] == 1 && got["7"] == 1 && got["0"] == 1
		mu.Unlock()
		if ok {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	mu.Lock()
	if got["2"] != 1 || got["7"] != 1 || got["0"] != 1 {
		mu.Unlock()
		t.Fatalf("delivered %#v", got)
	}
	mu.Unlock()
	q, err := os.ReadFile(filepath.Join(dir, "data", "quarantine.log"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(q), "must be a JSON string") {
		t.Fatalf("quarantine %s", q)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("shutdown timed out")
	}
}

func TestUnavailableIsRetried(t *testing.T) {
	dir := t.TempDir()
	logPath := filepath.Join(dir, "access.log")
	var n int
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		n++
		if n == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	cfg := testConfig(dir, logPath, srv.URL)
	p, err := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go p.Run(ctx)
	if err := os.WriteFile(logPath, []byte(`{"ts":10,"msg":"a","logs_account_id":"3"}`+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) && p.Stats().Delivered.Load() < 1 {
		time.Sleep(20 * time.Millisecond)
	}
	if p.Stats().Delivered.Load() < 1 {
		t.Fatalf("delivered %d failed %d", p.Stats().Delivered.Load(), p.Stats().HTTPFailed.Load())
	}
}

func testConfig(dir, logPath, rawURL string) config.Config {
	path := filepath.Join(dir, "kproxy-logs-ingest.yaml")
	body := "source:\n  path: " + logPath + "\n  start_at: beginning\n  poll_interval: 15ms\nvictorialogs:\n  url: " + rawURL + "\n  compression: none\n  timeout: 1s\nstorage:\n  path: " + filepath.Join(dir, "data") + "\nbatch:\n  flush_interval: 20ms\n  workers: 2\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		panic(err)
	}
	cfg, err := config.Load(path)
	if err != nil {
		panic(err)
	}
	return cfg
}
