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
	mu     sync.Mutex
	client *http.Client
	token  string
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
	return &Server{cfg: cfg, queue: queue, token: token, client: &http.Client{Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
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
		err = s.queue.Sync()
	}
	s.mu.Unlock()
	if err != nil {
		w.WriteHeader(503)
		return
	}
	w.WriteHeader(204)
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
func (s *Server) deliver(ctx context.Context) error {
	delay := 200 * time.Millisecond
	for ctx.Err() == nil {
		s.mu.Lock()
		records, err := s.queue.Replay()
		s.mu.Unlock()
		if err != nil {
			return err
		}
		failed := false
		for _, record := range records {
			request, err := http.NewRequestWithContext(ctx, "POST", s.cfg.BackendURL+"/internal/storage/activity", bytes.NewReader(record.Body))
			if err != nil {
				return err
			}
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Authorization", "Bearer "+s.token)
			request.Header.Set("X-Edge-Id", s.cfg.EdgeID)
			response, err := s.client.Do(request)
			if err != nil {
				failed = true
				break
			}
			io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
			response.Body.Close()
			if response.StatusCode != 204 {
				failed = true
				break
			}
			if err = s.queue.MarkDelivered(record.Pos, record.Frame); err != nil {
				return fmt.Errorf("activity acknowledgement: %w", err)
			}
		}
		if failed {
			delay = min(max(delay*2, time.Second), 30*time.Second)
		} else {
			delay = 200 * time.Millisecond
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
	}
	return nil
}
