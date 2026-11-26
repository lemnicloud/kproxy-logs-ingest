package activity

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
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

// openTest opens an activity server in a short temporary directory (socket paths are short).
func openTest(t *testing.T, backendURL string) *Server {
	t.Helper()
	t.Setenv("KPROXY_TOKEN", strings.Repeat("t", 32))
	dir, err := os.MkdirTemp("/tmp", "s3-act-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	service, err := Open(Config{Socket: filepath.Join(dir, "activity.sock"), BackendURL: backendURL, EdgeID: "edge"}, dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { service.Close() })
	return service
}

func admit(t *testing.T, service *Server, n int) {
	t.Helper()
	var wg sync.WaitGroup
	codes := make([]int, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			record := Record{RequestID: fmt.Sprintf("%032x", i+1), NamespaceID: "ns", VolumeID: "vol", AccessKeyID: "ac-key", Action: "s3.object_written", Key: "object", AcceptedUnixMs: time.Now().UnixMilli()}
			raw, _ := json.Marshal(record)
			response := httptest.NewRecorder()
			service.ServeHTTP(response, httptest.NewRequest("POST", "/accepted", bytes.NewReader(raw)))
			codes[i] = response.Code
		}(i)
	}
	wg.Wait()
	for i, code := range codes {
		if code != 204 {
			t.Fatalf("admission %d: %d", i, code)
		}
	}
}

func drained(t *testing.T, service *Server, check func() bool) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- service.deliver(ctx) }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		records, err := service.queue.Replay()
		if err == nil && len(records) == 0 && check() {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("queue not drained: %d left", len(records))
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

// Concurrent admissions all become durable, and delivery sends batches of up to 100,
// acknowledging records the backend stored or refused for good.
func TestActivityBatchDelivery(t *testing.T) {
	var batches, records atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/storage/activity/batch" {
			w.WriteHeader(500)
			return
		}
		var in struct {
			Records []json.RawMessage `json:"records"`
		}
		if json.NewDecoder(r.Body).Decode(&in) != nil || len(in.Records) == 0 || len(in.Records) > deliverBatch {
			w.WriteHeader(400)
			return
		}
		batches.Add(1)
		records.Add(int32(len(in.Records)))
		statuses := make([]int, len(in.Records))
		for i := range statuses {
			statuses[i] = 204
		}
		statuses[0] = 403 // refused for good: acknowledged, not retried
		json.NewEncoder(w).Encode(map[string]any{"statuses": statuses})
	}))
	defer backend.Close()
	service := openTest(t, backend.URL)
	admit(t, service, 250)
	drained(t, service, func() bool { return records.Load() == 250 })
	if batches.Load() < 3 || batches.Load() > 10 {
		t.Fatalf("%d batches for 250 records", batches.Load())
	}
}

// A backend without the batch endpoint gets one record per request.
func TestActivityFallsBackToSingleRecords(t *testing.T) {
	var single atomic.Int32
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/storage/activity" {
			single.Add(1)
			w.WriteHeader(204)
			return
		}
		w.WriteHeader(404)
	}))
	defer backend.Close()
	service := openTest(t, backend.URL)
	admit(t, service, 5)
	drained(t, service, func() bool { return single.Load() == 5 })
}
