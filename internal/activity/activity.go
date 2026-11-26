// Package activity durably admits direct S3 mutation requests and asynchronously
// delivers their allowlisted metadata to the backend. It never stores file data.
package activity

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"angelcloud/kproxy-logs-ingest/internal/wal"
)

type Config struct {
	Enabled    bool   `yaml:"enabled"`
	Socket     string `yaml:"socket"`
	BackendURL string `yaml:"backend_url"`
	EdgeID     string `yaml:"edge_id"`
	TokenEnv   string `yaml:"token_env"`
	MaxBytes   int64  `yaml:"max_bytes"`
}
type Record struct {
	RequestID      string `json:"request_id"`
	NamespaceID    string `json:"namespace_id"`
	VolumeID       string `json:"volume_id"`
	AccessKeyID    string `json:"access_key_id"`
	Action         string `json:"action"`
	Key            string `json:"key"`
	AcceptedUnixMs int64  `json:"accepted_unix_ms"`
}

var actions = map[string]bool{"s3.object_written": true, "s3.object_copied": true, "s3.object_deleted": true, "s3.objects_deleted": true, "s3.upload_completed": true, "s3.upload_aborted": true}

type Server struct {
	cfg    Config
	queue  *wal.Log
	client *http.Client
	token  string

	// Group commit: appended counts records written, synced how many are durable.
	// One admission at a time syncs, and its sync covers every record appended before it
	// started, so a burst of admissions shares a few fsyncs instead of one each.
	mu       sync.Mutex
	appended uint64
	syncMu   sync.Mutex
	synced   uint64

	// wake tells delivery a record arrived, so it doesn't wait for its next poll.
	wake chan struct{}
}

func Open(cfg Config, dir string) (*Server, error) {
	if cfg.Socket == "" {
		cfg.Socket = "/var/run/kproxy-activity.sock"
	}
	if cfg.MaxBytes == 0 {
		cfg.MaxBytes = 64 << 20
	}
	if cfg.TokenEnv == "" {
		cfg.TokenEnv = "KPROXY_TOKEN"
	}
	if cfg.EdgeID == "" {
		cfg.EdgeID = os.Getenv("KPROXY_EDGE_ID")
	}
	token := os.Getenv(cfg.TokenEnv)
	if len(token) < 32 || cfg.EdgeID == "" {
		return nil, errors.New("activity requires protected edge credentials")
	}
	u, err := url.Parse(cfg.BackendURL)
	if err != nil || u.Host == "" || u.User != nil || (u.Scheme != "http" && u.Scheme != "https") || u.RawQuery != "" || u.Fragment != "" || u.Path != "" || !filepath.IsAbs(cfg.Socket) || cfg.MaxBytes < 8192 {
		return nil, errors.New("invalid activity configuration")
	}
	queue, err := wal.Open(filepath.Join(dir, "activity-v1"), cfg.MaxBytes)
	if err != nil {
		return nil, err
	}
	return &Server{cfg: cfg, queue: queue, token: token, wake: make(chan struct{}, 1), client: &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}
func (s *Server) Close() error { return s.queue.Close() }
func valid(r Record) bool {
	return len(r.RequestID) == 32 && strings.Trim(r.RequestID, "0123456789abcdef") == "" && r.NamespaceID != "" && len(r.NamespaceID) <= 64 && r.VolumeID != "" && len(r.VolumeID) <= 64 && r.AccessKeyID != "" && len(r.AccessKeyID) <= 128 && actions[r.Action] && len(r.Key) <= 4096 && r.AcceptedUnixMs > 0 && r.AcceptedUnixMs <= time.Now().Add(5*time.Minute).UnixMilli()
}
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" || r.URL.Path != "/accepted" {
		w.WriteHeader(404)
		return
	}
	var record Record
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192))
	dec.DisallowUnknownFields()
	if dec.Decode(&record) != nil || dec.Decode(&struct{}{}) != io.EOF || !valid(record) {
		w.WriteHeader(400)
		return
	}
	raw, err := json.Marshal(record)
	if err != nil {
		w.WriteHeader(400)
		return
	}
	s.mu.Lock()
	_, err = s.queue.Append(0, raw)
	if err == nil {
		s.appended++
	}
	mine := s.appended
	s.mu.Unlock()
	if err == nil {
		err = s.syncThrough(mine)
	}
	if err != nil {
		w.WriteHeader(503)
		return
	}
	select {
	case s.wake <- struct{}{}:
	default:
	}
	w.WriteHeader(204)
}

// syncThrough returns once record number n is durable. If another admission's sync
// already covered it, it returns without syncing again.
func (s *Server) syncThrough(n uint64) error {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()
	if s.synced >= n {
		return nil
	}
	s.mu.Lock()
	target := s.appended
	s.mu.Unlock()
	if err := s.queue.Sync(); err != nil {
		return err
	}
	s.synced = target
	return nil
}
func (s *Server) Run(ctx context.Context) error {
	// Refuse to remove a live or non-socket path. Only stale sockets are reusable.
	if info, err := os.Lstat(s.cfg.Socket); err == nil {
		if info.Mode()&os.ModeSocket == 0 {
			return errors.New("activity socket path is occupied")
		}
		conn, err := net.DialTimeout("unix", s.cfg.Socket, time.Second)
		if err == nil {
			conn.Close()
			return errors.New("activity listener already running")
		}
		if err = os.Remove(s.cfg.Socket); err != nil {
			return err
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	listener, err := net.Listen("unix", s.cfg.Socket)
	if err != nil {
		return err
	}
	defer listener.Close()
	defer os.Remove(s.cfg.Socket)
	if err = os.Chmod(s.cfg.Socket, 0600); err != nil {
		return err
	}
	server := &http.Server{Handler: s, ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second, WriteTimeout: 5 * time.Second, MaxHeaderBytes: 4096}
	work, stop := context.WithCancel(ctx)
	defer stop()
	errorsCh := make(chan error, 2)
	go func() {
		err := server.Serve(listener)
		if err == http.ErrServerClosed {
			err = nil
		}
		errorsCh <- err
	}()
	go func() { errorsCh <- s.deliver(work) }()
	var result error
	consumed := 0
	select {
	case result = <-errorsCh:
		consumed = 1
	case <-ctx.Done():
	}
	stop()
	server.Close()
	for consumed < 2 {
		<-errorsCh
		consumed++
	}
	return result
}

// deliverBatch is how many records go to the backend in one request.
const deliverBatch = 100

func (s *Server) deliver(ctx context.Context) error {
	delay := 200 * time.Millisecond
	// cursor is how far records have been read. pending were read but not yet delivered.
	var cursor wal.Pos
	var pending []wal.Record
	for ctx.Err() == nil {
		failed := false
		if len(pending) == 0 {
			records, err := s.queue.ReplayFrom(cursor)
			if err != nil {
				return err
			}
			pending = records
			if n := len(records); n > 0 {
				last := records[n-1]
				cursor = wal.Pos{Seg: last.Pos.Seg, Off: last.Pos.Off + int64(last.Frame)}
			}
		}
		for len(pending) > 0 && ctx.Err() == nil {
			batch := pending[:min(deliverBatch, len(pending))]
			done, err := s.send(ctx, batch)
			if err != nil {
				return err
			}
			if done == 0 {
				failed = true
				break
			}
			positions := make([]wal.Pos, done)
			frames := make([]int, done)
			for i, record := range batch[:done] {
				positions[i], frames[i] = record.Pos, record.Frame
			}
			if err := s.queue.MarkDeliveredBatch(positions, frames); err != nil {
				return fmt.Errorf("activity acknowledgement: %w", err)
			}
			pending = pending[done:]
		}
		if failed {
			delay = min(max(delay*2, time.Second), 30*time.Second)
		} else {
			delay = 200 * time.Millisecond
		}
		wait := delay
		if !failed && len(pending) == 0 {
			wait = time.Second
		}
		select {
		case <-ctx.Done():
			return nil
		case <-s.wake:
			if failed {
				// A failing backend still waits out its backoff.
				select {
				case <-ctx.Done():
					return nil
				case <-time.After(delay):
				}
			}
		case <-time.After(wait):
		}
	}
	return nil
}

// send delivers records in order and returns how many are done: stored, or refused
// for good (400 or 403), which won't change on a retry. Zero means try again later.
// It uses the batch endpoint, and the single one when the backend doesn't have it yet.
func (s *Server) send(ctx context.Context, records []wal.Record) (int, error) {
	bodies := make([]json.RawMessage, len(records))
	for i, r := range records {
		bodies[i] = r.Body
	}
	payload, err := json.Marshal(map[string]any{"records": bodies})
	if err != nil {
		return 0, err
	}
	status, body, err := s.post(ctx, "/internal/storage/activity/batch", payload)
	if err != nil {
		return 0, nil
	}
	switch status {
	case 200:
		var out struct {
			Statuses []int `json:"statuses"`
		}
		if json.Unmarshal(body, &out) != nil || len(out.Statuses) != len(records) {
			return 0, nil
		}
		for i, code := range out.Statuses {
			if code != 204 && code != 400 && code != 403 {
				return i, nil
			}
		}
		return len(records), nil
	case 404, 405:
		// An older backend: one record per request.
		for i, r := range records {
			status, _, err := s.post(ctx, "/internal/storage/activity", r.Body)
			if err != nil || status != 204 {
				return i, nil
			}
		}
		return len(records), nil
	}
	return 0, nil
}

func (s *Server) post(ctx context.Context, path string, payload []byte) (int, []byte, error) {
	request, err := http.NewRequestWithContext(ctx, "POST", s.cfg.BackendURL+path, bytes.NewReader(payload))
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Authorization", "Bearer "+s.token)
	request.Header.Set("X-Edge-Id", s.cfg.EdgeID)
	response, err := s.client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(io.LimitReader(response.Body, 64<<10))
	return response.StatusCode, body, nil
}
